using System.Security.Cryptography;
using System.Text;
using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 原始命令直通（异步逃生口）与脚本/函数族。
/// FUNCTION 需 Redis 7.0+，按服务器版本动态跳过；NOSCRIPT 用"从未加载过的 sha"触发，
/// 不做 SCRIPT FLUSH，免得影响并行用例。
/// </summary>
public class ScriptingTests
{
    private static readonly string Prefix = $"qr:script:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static string Sha1Of(string script) =>
        Convert.ToHexString(SHA1.HashData(Encoding.UTF8.GetBytes(script))).ToLowerInvariant();

    [Fact]
    public async Task raw_execute_async_preserves_structure_and_matches_sync()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("raw");
        try
        {
            // 标量
            RedisResult ping = await client.ExecuteAsync(string.Empty, false, "PING");
            Assert.Equal("PONG", ping.AsValue().ToString());
            Assert.Equal("PONG", client.Sync.Execute(string.Empty, false, "PING").AsValue().ToString());

            // 表：保留嵌套结构
            Assert.True(await client.SetAsync(key, "abc"));
            await client.ExecuteAsync(K("rawlist"), true, "RPUSH", K("rawlist"), "a", "b");
            RedisResult list = await client.ExecuteAsync(K("rawlist"), false, "LRANGE", K("rawlist"), "0", "-1");
            Assert.True(list.IsArray);
            Assert.Equal(new[] { "a", "b" }, list.AsArray().Select(x => x.AsValue().ToString()).ToArray());

            // 服务端错误：异步与同步都抛 RedisServerException（错误节点只在编解码层可见）。
            RedisServerException wrongType = await Assert.ThrowsAsync<RedisServerException>(
                async () => await client.ExecuteAsync(key, true, "INCR", key));
            Assert.Contains("not an integer", wrongType.RedisMessage, StringComparison.OrdinalIgnoreCase);
            Assert.Throws<RedisServerException>(() => client.Sync.Execute(key, true, "INCR", key));

            // 二进制直通：byte[] 值不经字符串中转
            byte[] payload = [0, 1, 2, 250, 255];
            await client.ExecuteInputsAsync(K("rawbin"), true, "SET", K("rawbin"), payload);
            RedisValue back = await client.GetAsync(K("rawbin"));
            Assert.Equal(payload, back.ToArray());

            // 带 ct 的重载
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            RedisResult withCt = await client.ExecuteAsync(string.Empty, false, cts.Token, "PING");
            Assert.Equal("PONG", withCt.AsValue().ToString());
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(K("rawlist"));
            await client.DelAsync(K("rawbin"));
        }
    }

    [Fact]
    public async Task evalsha_reloads_script_on_noscript()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        // 每次运行用唯一脚本（注释里带 GUID），保证 sha 从未在该服务器加载过——
        // 否则上一轮跑完脚本已进缓存，NOSCRIPT 分支就测不到了。
        string script = $"return 'reloaded' -- {Guid.NewGuid():N}";
        string sha = Sha1Of(script);

        // 从未加载过该 sha：只给 sha1 的重载必须把 NOSCRIPT 原样抛出（无法重载）。
        RedisServerException noScript = await Assert.ThrowsAsync<RedisServerException>(
            async () => await client.EvalShaAsync(sha, [], []));
        Assert.StartsWith("NOSCRIPT", noScript.RedisMessage, StringComparison.OrdinalIgnoreCase);

        // 带脚本原文的重载：自动 SCRIPT LOAD 后重试成功（异步 + 同步）。
        Assert.Equal("reloaded", (await client.EvalShaAsync(sha, script, [], [])).ToString());
        Assert.Equal("reloaded", client.Sync.EvalSha(sha, script, [], []).ToString());

        // 重载后 sha 已在服务器缓存里，只给 sha1 的重载也能跑。
        Assert.Equal("reloaded", (await client.EvalShaAsync(sha, [], [])).ToString());
        Assert.True((await client.ScriptExistsAsync(CancellationToken.None, sha))[0]);
    }

    [Fact]
    public async Task sync_acquire_is_reachable_through_the_interface()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("lock");

        ISyncRedisClient sync = client.Sync;
        using QuickRedisLock? handle = sync.Acquire(key, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(2));
        Assert.NotNull(handle);
        Assert.Equal(key, handle!.Key);

        // 持锁期间第二个获取者应超时拿不到。
        using QuickRedisLock? second = sync.Acquire(key, TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(200));
        Assert.Null(second);
    }

    [Fact]
    public async Task function_load_fcall_dump_restore_roundtrip()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        string library = $"qrtest{Environment.ProcessId}";
        string code = $"#!lua name={library}\nredis.register_function('{library}_echo', function(keys, args) return args[1] end)";
        try
        {
            Assert.Equal(library, (await client.FunctionLoadAsync(code)).ToString());

            RedisResult called = await client.FcallAsync($"{library}_echo", [], ["hello"]);
            Assert.Equal("hello", called.AsValue().ToString());
            Assert.Equal("hello", client.Sync.Fcall($"{library}_echo", [], ["hello"]).AsValue().ToString());

            RedisResult listed = await client.FunctionListAsync(library, withCode: true);
            Assert.True(listed.IsArray);
            Assert.Contains(library, listed.AsArray()[0].AsArray()[1].AsValue().ToString(), StringComparison.Ordinal);

            // DUMP 是只读的，可以安全验证；RESTORE 不在共享靶上跑：
            // FUNCTION DUMP 导出的是**整台服务器所有库**的载荷，RESTORE APPEND 会因为别人的库已存在而报错，
            // RESTORE REPLACE 又会把别人的函数库一起覆盖掉。要真验 RESTORE 得用自管的空服务器。
            RedisValue dump = await client.FunctionDumpAsync();
            Assert.False(dump.IsNull);
            Assert.True(dump.ToArray()!.Length > 0);
            Assert.True(client.Sync.FunctionDump().ToArray()!.Length > 0);

            // 删掉后按源码重载：这是等价且无副作用的恢复路径
            Assert.True(await client.FunctionDeleteAsync(library));
            Assert.Equal(library, (await client.FunctionLoadAsync(code)).ToString());
            Assert.Equal("hello", (await client.FcallAsync($"{library}_echo", [], ["hello"])).AsValue().ToString());

            RedisResult stats = await client.FunctionStatsAsync();
            Assert.True(stats.IsArray);
        }
        finally
        {
            await client.FunctionDeleteAsync(library);
        }
    }

    /// <summary>
    /// 逐主节点预加载：SCRIPT LOAD 是节点本地状态，helper 必须在每个主节点都下发（集群证据见 ClusterTests）。
    /// 单机靶上它退化为一次 LOAD，这里钉住两条契约：返回的 sha1 等于脚本内容的 SHA1，
    /// 且之后**不带脚本原文**的 EVALSHA 直接可用（不触发 NOSCRIPT 回退）。
    /// </summary>
    [Fact]
    public async Task script_load_all_masters_primes_cache_for_bare_evalsha()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string script = $"return redis.call('SET', KEYS[1], '{Guid.NewGuid():N}')";
        string key = K("preload");
        try
        {
            string sha = await client.ScriptLoadAllMastersAsync(script);
            Assert.Equal(Sha1Of(script), sha);
            Assert.True((await client.ScriptExistsAsync(CancellationToken.None, sha))[0]);
            Assert.Equal("OK", (await client.EvalShaAsync(sha, [key], [])).ToString());

            string syncSha = client.Sync.ScriptLoadAllMasters(script);
            Assert.Equal(sha, syncSha);
            Assert.Equal("OK", client.Sync.EvalSha(syncSha, [key], []).ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    /// <summary>FUNCTION LOAD 同样是节点本地状态（7.0+）；helper 返回库名，之后 FCALL 直接可用。</summary>
    [Fact]
    public async Task function_load_all_masters_returns_library_name()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        // 纯字母数字：ProcessId 的 "N" 格式会带千分位逗号，别把那种字符塞进库名
        string library = $"qrprime{Guid.NewGuid():N}"[..24];
        string code = $"#!lua name={library}\nredis.register_function('{library}_echo', function(keys, args) return args[1] end)";
        bool loaded = false;
        try
        {
            Assert.Equal(library, await client.FunctionLoadAllMastersAsync(code));
            loaded = true;
            Assert.Equal("ping", (await client.FcallAsync($"{library}_echo", [], ["ping"])).AsValue().ToString());

            Assert.Equal(library, client.Sync.FunctionLoadAllMasters(code, replace: true));
            Assert.Equal("pong", (await client.FcallAsync($"{library}_echo", [], ["pong"])).AsValue().ToString());
        }
        finally
        {
            // 清理不能在 finally 里抛：否则它会盖掉 try 里真正的失败原因
            if (loaded)
            {
                await client.FunctionDeleteAsync(library);
            }
        }
    }
}
