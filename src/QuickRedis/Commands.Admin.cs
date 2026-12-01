using System.Globalization;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- SLOWLOG ----------------------------------------------------------------------------

    /// <summary>SLOWLOG GET：取最近 count 条慢日志（嵌套数组）。</summary>
    public ValueTask<RedisResult> SlowLogGetAsync(long? count = null, CancellationToken cancellationToken = default)
    {
        string[] args = count.HasValue
            ? ["SLOWLOG", "GET", count.Value.ToString(CultureInfo.InvariantCulture)]
            : ["SLOWLOG", "GET"];
        return ExecuteResultAsync(args, string.Empty, false, false, cancellationToken);
    }

    /// <summary>SLOWLOG LEN：慢日志条数。</summary>
    public async ValueTask<long> SlowLogLenAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SLOWLOG", "LEN"], string.Empty, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>SLOWLOG RESET：清空慢日志。</summary>
    public async ValueTask<bool> SlowLogResetAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SLOWLOG", "RESET"], string.Empty, true, cancellationToken)).ToBoolean();

    // ---- ACL（Redis 6.0+）-------------------------------------------------------------------

    /// <summary>ACL WHOAMI：当前连接的用户名。</summary>
    public async ValueTask<RedisValue> AclWhoAmIAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["ACL", "WHOAMI"], string.Empty, false, true, cancellationToken)).AsValue();

    /// <summary>ACL LIST：全部用户规则（每行一条）。</summary>
    public async ValueTask<RedisValue[]> AclListAsync(CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["ACL", "LIST"], string.Empty, false, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>ACL GETUSER：某用户的规则（扁平 map 数组）。</summary>
    public ValueTask<RedisResult> AclGetUserAsync(string username, CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["ACL", "GETUSER", username], string.Empty, false, false, cancellationToken);

    /// <summary>ACL CAT：命令分类（category 为空时列出全部分类）。</summary>
    public async ValueTask<RedisValue[]> AclCatAsync(string? category = null, CancellationToken cancellationToken = default)
    {
        string[] args = category is null ? ["ACL", "CAT"] : ["ACL", "CAT", category];
        RedisResult result = await ExecuteResultAsync(args, string.Empty, false, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    // ---- CLIENT -----------------------------------------------------------------------------

    /// <summary>CLIENT LIST：连接列表（文本，每行一个连接）。</summary>
    public async ValueTask<RedisValue> ClientListAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["CLIENT", "LIST"], string.Empty, cancellationToken: cancellationToken);

    /// <summary>
    /// CLIENT ID：本连接 ID。走独占连接——在共享连接池上它只会随机命中某条池化连接，"本连接"无从谈起。
    /// </summary>
    public async ValueTask<long> ClientIdAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["CLIENT", "ID"], string.Empty, false, true, cancellationToken)).AsValue().ToInt64();

    /// <summary>CLIENT INFO：本连接信息（独占连接）。</summary>
    public async ValueTask<RedisValue> ClientInfoAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["CLIENT", "INFO"], string.Empty, false, true, cancellationToken)).AsValue();

    /// <summary>CLIENT GETREDIR：当前连接的重定向目标 ID（-1 表示未开启跟踪）。独占连接。</summary>
    public async ValueTask<long> ClientGetRedirAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["CLIENT", "GETREDIR"], string.Empty, false, true, cancellationToken)).AsValue().ToInt64();

    /// <summary>CLIENT UNBLOCK：解除某连接的阻塞（timeout=true 按超时处理，否则按错误处理）。</summary>
    public async ValueTask<bool> ClientUnblockAsync(long clientId, bool timeout = false, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(
            ["CLIENT", "UNBLOCK", clientId.ToString(CultureInfo.InvariantCulture), timeout ? "TIMEOUT" : "ERROR"],
            string.Empty,
            true,
            cancellationToken)).ToBoolean();

    // ---- COMMAND / LATENCY ------------------------------------------------------------------

    /// <summary>COMMAND COUNT：服务器支持的命令数。</summary>
    public async ValueTask<long> CommandCountAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["COMMAND", "COUNT"], string.Empty, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>COMMAND INFO：命令元信息（嵌套数组）。</summary>
    public async ValueTask<RedisResult> CommandInfoAsync(IEnumerable<string> commands, CancellationToken cancellationToken = default)
    {
        string[] names = commands.ToArray();
        return await ExecuteResultAsync(["COMMAND", "INFO", .. names], string.Empty, false, false, cancellationToken);
    }

    /// <summary>LATENCY LATEST：最新延迟事件（嵌套数组）。</summary>
    public ValueTask<RedisResult> LatencyLatestAsync(CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["LATENCY", "LATEST"], string.Empty, false, false, cancellationToken);

    /// <summary>LATENCY HISTORY：某事件的延迟时间序列。</summary>
    public ValueTask<RedisResult> LatencyHistoryAsync(string eventName, CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["LATENCY", "HISTORY", eventName], string.Empty, false, false, cancellationToken);

    /// <summary>LATENCY RESET：重置延迟统计，返回被重置的事件数。</summary>
    public async ValueTask<long> LatencyResetAsync(IEnumerable<string>? eventNames = null, CancellationToken cancellationToken = default)
    {
        string[] args = eventNames is null ? ["LATENCY", "RESET"] : ["LATENCY", "RESET", .. eventNames];
        return (await ExecuteAsync(args, string.Empty, true, cancellationToken)).ToInt64();
    }
}
