using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 服务器管理面：SLOWLOG / CLIENT / COMMAND / LATENCY / ACL。
/// CLIENT INFO 需 6.2+、CLIENT GETREDIR 需 6.0+、ACL 需 6.0+，本机 5.0.14 下按版本跳过。
/// 只做读取与自身连接相关操作，不碰 CONFIG SET / DEBUG / FAILOVER 这类会影响共享靶的写。
/// </summary>
public class AdminTests
{
    [Fact]
    public async Task slowlog_len_get_and_reset()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        Assert.True(await client.SlowLogLenAsync() >= 0);
        Assert.True(client.Sync.SlowLogLen() >= 0);
        Assert.True((await client.SlowLogGetAsync(10)).IsArray);
        Assert.True(client.Sync.SlowLogGet(10).IsArray);

        // 不断言 RESET 之后长度为 0：并行跑的 1MB 大 value / KEYS 用例随时会写进新的慢查询条目，
        // 那条断言只在"本进程独占服务器"时成立。这里只钉住 RESET 返回 OK。
        Assert.True(await client.SlowLogResetAsync());
        Assert.True(client.Sync.SlowLogReset());
    }

    [Fact]
    public async Task client_identity_and_list_are_readable()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        long id = await client.ClientIdAsync();
        Assert.True(id > 0);
        Assert.True(client.Sync.ClientId() > 0);

        string list = (await client.ClientListAsync()).ToString();
        Assert.Contains("addr=", list, StringComparison.Ordinal);
        Assert.Contains("cmd=", client.Sync.ClientList().ToString(), StringComparison.Ordinal);

        // 未开启键空间通知重定向时为 -1（GETREDIR 需 6.0+）
        await RedisTestServer.SkipUnlessVersionAsync("6.0");
        Assert.Equal(-1, await client.ClientGetRedirAsync());
        Assert.Equal(-1, client.Sync.ClientGetRedir());
    }

    [Fact]
    public async Task client_info_requires_6_2()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        Assert.Contains("id=", (await client.ClientInfoAsync()).ToString(), StringComparison.Ordinal);
        Assert.Contains("addr=", client.Sync.ClientInfo().ToString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// 连接作用域命令的语义修复：连接串 name= 让每条新连接在握手阶段自带名字；
    /// ClientSetName 改成池级（当前连接 + 之后新建的连接）；CLIENT ID/GETNAME 走独占连接，
    /// "本连接"才真的成立。CLIENT LIST 里能看到我们的名字，是这套语义唯一的外部证据。
    /// </summary>
    [Fact]
    public async Task client_naming_is_pool_level_and_visible_in_client_list()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        string name = $"qr-probe-{Environment.ProcessId}";

        // 1) 连接串 name=：新连接自带名字
        await using (var named = QuickRedisClient.Standalone(RedisTestServer.With($"name={name}")))
        {
            Assert.Equal(name, (await named.ClientGetNameAsync()).ToString());
            Assert.Equal(name, named.Sync.ClientGetName().ToString());
            Assert.True(await named.ClientIdAsync() > 0);
        }

        // 2) 运行期 ClientSetName 提升为池级：此后新建的连接也带名字
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        Assert.True(await client.ClientSetNameAsync($"{name}-runtime"));
        Assert.Equal($"{name}-runtime", (await client.ClientGetNameAsync()).ToString());
        Assert.Equal($"{name}-runtime", client.Sync.ClientGetName().ToString());

        // 3) 服务端视角：CLIENT LIST（节点级命令）能看到带名字的连接
        string list = (await client.ClientListAsync()).ToString();
        Assert.Contains($"{name}-runtime", list, StringComparison.Ordinal);

        await using (var unnamed = QuickRedisClient.Standalone(RedisTestServer.Connection))
        {
            Assert.True(string.IsNullOrEmpty((await unnamed.ClientGetNameAsync()).ToString()));
        }
    }

    [Fact]
    public async Task connection_scoped_id_is_stable_on_its_own_connection()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        // 独占连接上取 id：同一次调用返回的是那条连接自己的 id，且为正
        long id = await client.ClientIdAsync();
        Assert.True(id > 0);
        Assert.Contains($"id={id}", (await client.ClientListAsync()).ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task command_count_and_info_describe_server()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        Assert.True(await client.CommandCountAsync() > 100);
        Assert.True(client.Sync.CommandCount() > 100);

        RedisResult info = await client.CommandInfoAsync(["GET", "SET"]);
        Assert.True(info.IsArray);
        Assert.Equal(2, info.AsArray().Length);
        Assert.True(client.Sync.CommandInfo(["PING"]).IsArray);
    }

    [Fact]
    public async Task latency_reports_and_resets()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        Assert.True((await client.LatencyLatestAsync()).IsArray);
        Assert.True(client.Sync.LatencyLatest().IsArray);
        Assert.True((await client.LatencyHistoryAsync("command")).IsArray);
        Assert.True(client.Sync.LatencyHistory("command").IsArray);
        // RESET 返回的是"被重置的事件数"，取决于靶上此前有没有记录，不能断言为 0
        Assert.True(await client.LatencyResetAsync() >= 0);
        Assert.True(client.Sync.LatencyReset(["command"]) >= 0);
    }

    [Fact]
    public async Task acl_surface_requires_6_0()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        Assert.False(string.IsNullOrWhiteSpace((await client.AclWhoAmIAsync()).ToString()));
        Assert.Equal("default", client.Sync.AclWhoAmI().ToString());
        Assert.NotEmpty(await client.AclListAsync());
        Assert.NotEmpty(client.Sync.AclList());

        RedisResult user = await client.AclGetUserAsync("default");
        Assert.True(user.IsArray);
        Assert.Contains("flags", user.AsArray().Select(x => x.AsValue().ToString()).ToArray());
        Assert.Contains("commands", client.Sync.AclGetUser("default").AsArray().Select(x => x.AsValue().ToString()).ToArray());
        Assert.NotEmpty(await client.AclCatAsync());
        Assert.NotEmpty(client.Sync.AclCat("read"));
    }
}
