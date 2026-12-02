using System.Globalization;
using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- Script / Function ----------------------------------------------------------------
    // EVALSHA 的 NOSCRIPT 自动重载需要脚本原文：只给 sha1 的重载无法重载（服务器脚本缓存被
    // SCRIPT FLUSH 或节点重启清空后就会失败），故另给带 script 的重载，失败时 LOAD 一次再重试。
    // FUNCTION 族与 SCRIPT LOAD 一样是节点本地状态：集群下需自行对每个主节点执行。

    /// <summary>
    /// 对**每个主节点**执行 SCRIPT LOAD，返回 sha1（sha1 只由脚本内容决定，各节点必然相同）。
    /// 脚本缓存是节点本地状态：集群下只 LOAD 一处，其它节点执行 EVALSHA 就会报 NOSCRIPT，
    /// 而带脚本原文的重载只会补上"回 NOSCRIPT 的那一台"。预加载请用它。
    /// 单机 / 主从 / 哨兵拓扑等价于一次 SCRIPT LOAD。
    /// </summary>
    public ValueTask<string> ScriptLoadAllMastersAsync(string script, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(script);
        return LoadOnAllMastersAsync(["SCRIPT", "LOAD", script], StringComparison.OrdinalIgnoreCase, "SCRIPT LOAD", cancellationToken);
    }

    /// <summary>
    /// 对**每个主节点**执行 FUNCTION LOAD，返回库名。函数库同样是节点本地状态，
    /// 集群下 FCALL 会按第一个 key 的槽落到别的节点，只 LOAD 一处即会随机报 Unknown function。
    /// </summary>
    public ValueTask<string> FunctionLoadAllMastersAsync(string libraryCode, bool replace = false, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(libraryCode);
        string[] command = replace
            ? ["FUNCTION", "LOAD", "REPLACE", libraryCode]
            : ["FUNCTION", "LOAD", libraryCode];
        return LoadOnAllMastersAsync(command, StringComparison.Ordinal, "FUNCTION LOAD", cancellationToken);
    }

    /// <summary>
    /// 逐主节点下发并比对返回值：sha1 由脚本内容决定、库名由代码决定，
    /// 各节点不一致只可能是途中被改，故直接抛而不是静默取第一个。
    /// </summary>
    private async ValueTask<string> LoadOnAllMastersAsync(
        string[] command,
        StringComparison comparison,
        string label,
        CancellationToken cancellationToken
    )
    {
        ThrowIfDisposed();
        byte[] encoded = RespWriter.Encode(command);
        string? result = null;
        foreach (RedisConnectionPool pool in await _router.ResolveAllMastersAsync(cancellationToken))
        {
            string current = (await pool.SendAsync(encoded, cancellationToken)).AsValue().ToString();
            if (result is null)
            {
                result = current;
            }
            else if (!string.Equals(result, current, comparison))
            {
                throw new RedisException($"节点间 {label} 返回值不一致：{result} vs {current}");
            }
        }

        return result ?? throw new RedisException("拓扑未发现任何主节点");
    }

    /// <summary>
    /// EVALSHA + NOSCRIPT 自动重载：服务器回 NOSCRIPT 时用 <paramref name="script"/> 重新 SCRIPT LOAD 并重试一次。
    /// 只重试一次，仍失败则把服务器错误原样抛出。
    /// </summary>
    public async ValueTask<RedisValue> EvalShaAsync(
        string sha1,
        string script,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrEmpty(script);
        string routeKey = keys.Count > 0 ? keys[0] : string.Empty;
        string[] cmd = BuildEvalSha(sha1, keys, arguments);
        try
        {
            return (await ExecuteResultAsync(cmd, routeKey, true, false, cancellationToken)).AsValue();
        }
        catch (RedisServerException ex) when (IsNoScript(ex.RedisMessage))
        {
            // 直接发 EVAL：它在**回 NOSCRIPT 的那台节点**上执行，并顺带把脚本写进它的缓存，
            // 一次往返且与拓扑无关。不用 SCRIPT LOAD + 重试 EVALSHA——SCRIPT LOAD 是节点本地状态，
            // 按空键路由会 LOAD 到槽 0 的节点，而 NOSCRIPT 来自持有该键槽的节点，
            // 重载会恰好在其最有价值的集群场景里失效（集群用例做过反向验证：改回旧写法必报 NOSCRIPT）。
            return await EvalAsync(script, keys, arguments, cancellationToken);
        }
    }

    /// <summary>FCALL（Redis 7.0+ FUNCTION）：按第一个 key 定槽；返回完整回复结构，表用 AsArray。</summary>
    public ValueTask<RedisResult> FcallAsync(
        string function,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    ) => ExecuteResultAsync(BuildFcall("FCALL", function, keys, arguments), RouteKey(keys), true, false, cancellationToken);

    /// <summary>FCALL_RO：只读函数副本，集群下可路由到副本。</summary>
    public ValueTask<RedisResult> FcallRoAsync(
        string function,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    ) => ExecuteResultAsync(BuildFcall("FCALL_RO", function, keys, arguments), RouteKey(keys), false, false, cancellationToken);

    /// <summary>FUNCTION LOAD：载入函数库，返回库名；replace=true 覆盖同名库。</summary>
    public async ValueTask<RedisValue> FunctionLoadAsync(string libraryCode, bool replace = false, CancellationToken cancellationToken = default)
    {
        string[] cmd = replace ? ["FUNCTION", "LOAD", "REPLACE", libraryCode] : ["FUNCTION", "LOAD", libraryCode];
        return (await ExecuteResultAsync(cmd, string.Empty, true, false, cancellationToken)).AsValue();
    }

    /// <summary>FUNCTION DELETE：删除函数库。</summary>
    public async ValueTask<bool> FunctionDeleteAsync(string libraryName, CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["FUNCTION", "DELETE", libraryName], string.Empty, true, false, cancellationToken)).AsValue().ToBoolean();

    /// <summary>FUNCTION LIST：列出函数库（嵌套数组，用 AsArray 逐层取）；withCode=true 附带源码。</summary>
    public ValueTask<RedisResult> FunctionListAsync(string? libraryName = null, bool withCode = false, CancellationToken cancellationToken = default)
    {
        var cmd = new List<string> { "FUNCTION", "LIST" };
        if (!string.IsNullOrEmpty(libraryName))
        {
            cmd.Add("LIBRARYNAME");
            cmd.Add(libraryName);
        }

        if (withCode)
        {
            cmd.Add("WITHCODE");
        }

        return ExecuteResultAsync([.. cmd], string.Empty, false, false, cancellationToken);
    }

    /// <summary>FUNCTION DUMP：导出全部函数库的二进制载荷（用于 RESTORE）。</summary>
    public async ValueTask<RedisValue> FunctionDumpAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["FUNCTION", "DUMP"], string.Empty, false, false, cancellationToken)).AsValue();

    /// <summary>FUNCTION RESTORE：从 DUMP 载荷恢复；policy 取 FLUSH / APPEND / REPLACE。</summary>
    public async ValueTask<bool> FunctionRestoreAsync(RedisValueInput payload, string? policy = null, CancellationToken cancellationToken = default)
    {
        var cmd = new List<RedisValueInput> { "FUNCTION", "RESTORE", payload };
        if (!string.IsNullOrEmpty(policy))
        {
            cmd.Add(policy);
        }

        return (await ExecuteInputsAsync(string.Empty, true, cancellationToken, [.. cmd])).AsValue().ToBoolean();
    }

    /// <summary>FUNCTION FLUSH：清空全部函数库；async=true 不阻塞服务器。</summary>
    public async ValueTask<bool> FunctionFlushAsync(bool async = false, CancellationToken cancellationToken = default)
    {
        string[] cmd = async ? ["FUNCTION", "FLUSH", "ASYNC"] : ["FUNCTION", "FLUSH"];
        return (await ExecuteResultAsync(cmd, string.Empty, true, false, cancellationToken)).AsValue().ToBoolean();
    }

    /// <summary>FUNCTION STATS：运行中函数与引擎统计（嵌套数组）。</summary>
    public ValueTask<RedisResult> FunctionStatsAsync(CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["FUNCTION", "STATS"], string.Empty, false, false, cancellationToken);

    /// <summary>SCRIPT KILL：终止当前正在执行的只读脚本（写脚本已开始写入后不可杀）。</summary>
    public async ValueTask<bool> ScriptKillAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["SCRIPT", "KILL"], string.Empty, true, false, cancellationToken)).AsValue().ToBoolean();

    /// <summary>带取消令牌的 SCRIPT EXISTS（params 必须是尾参，故 ct 位于其前）。</summary>
    public async ValueTask<bool[]> ScriptExistsAsync(CancellationToken cancellationToken, params string[] sha1s)
    {
        RedisResult result = await ExecuteResultAsync(["SCRIPT", "EXISTS", .. sha1s], string.Empty, false, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue().ToBoolean()).ToArray() : [];
    }

    private static bool IsNoScript(string message) =>
        message.StartsWith("NOSCRIPT", StringComparison.OrdinalIgnoreCase);

    private static string RouteKey(IReadOnlyList<string> keys) => keys.Count > 0 ? keys[0] : string.Empty;

    private static string[] BuildEvalSha(string sha1, IReadOnlyList<string> keys, IReadOnlyList<string> arguments)
    {
        var cmd = new List<string> { "EVALSHA", sha1, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        return [.. cmd];
    }

    private static string[] BuildFcall(string verb, string function, IReadOnlyList<string> keys, IReadOnlyList<string> arguments)
    {
        var cmd = new List<string> { verb, function, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        return [.. cmd];
    }
}
