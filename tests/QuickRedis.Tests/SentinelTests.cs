using QuickRedis;
using QuickRedis.Internal;

namespace QuickRedis.Tests;

/// <summary>
/// 哨兵拓扑：主节点发现、写入落到真正的主、副本被发现、同步面可用。
/// 不做真实故障切换演练（要关主节点，会影响同一靶上的其它用例）。
/// </summary>
public class SentinelTests
{
    private static readonly string Prefix = $"qr:sent:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static QuickRedisClient CreateSentinelClient() => QuickRedisClient.Create(new RedisOptions
    {
        Topology = RedisTopology.Sentinel,
        SentinelMasterName = RedisSentinelServer.MasterName,
        Sentinels = RedisSentinelServer.Sentinels,
        Primary = RedisEndPoint.Parse(RedisSentinelServer.MasterTemplate),
    });

    [Fact]
    public async Task sentinel_discovers_master_and_replicas()
    {
        // 需要副本在场：ReplicaPools.Count 断言依赖它，只门控哨兵会让"有哨兵无副本"变成硬失败
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = CreateSentinelClient();
        Assert.Equal(RedisTopology.Sentinel, client.Topology);

        string key = K("route");
        try
        {
            Assert.True(await client.PingAsync());
            Assert.True(await client.SetAsync(key, "from-sentinel"));

            // 主库直连必须立刻可见（这是"写真的落到哨兵指定的主"的严格证据）；
            // 而客户端自己的读会被轮询到副本——Redis 复制是异步的，只能断言最终一致。
            // 地址取自 MasterTemplate，脚本换 -MasterPort 时不会失效。
            await using var direct = QuickRedisClient.Standalone(RedisSentinelServer.MasterTemplate);
            Assert.Equal("from-sentinel", (await direct.GetAsync(key)).ToString());
            Assert.Equal("from-sentinel", await RedisTestServer.EventuallyReadAsync(client, key, "from-sentinel"));

            var router = (SentinelRouter)client.RouterForDiagnostics;
            Assert.NotNull(router.PrimaryPool);
            Assert.True(router.ReplicaPools.Count >= 1, $"应至少发现一个副本，实际 {router.ReplicaPools.Count}");

            // 同步面（缓存就绪后走真同步 I/O）
            Assert.True(client.Sync.Set(key, "from-sync"));
            Assert.Equal("from-sync", (await direct.GetAsync(key)).ToString());
            Assert.Equal("from-sync", RedisTestServer.EventuallyReadSync(client.Sync, key, "from-sync"));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    /// <summary>
    /// 回归：哨兵拓扑下同步命令**第一次一定走异步回退**（新客户端还没发现主节点，TryResolveSync 返回 false）。
    /// 回退路径此前把 blocking 位写死成 false，于是 BLPOP 被塞进共享多路复用连接，
    /// 整条连接的读循环会被阻塞命令扣住整个超时时长。现在必须走独占连接：共享连接数保持 0。
    /// </summary>
    [Fact]
    public async Task sentinel_sync_blocking_command_does_not_occupy_shared_connection()
    {
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = CreateSentinelClient();
        string key = K("wedge");

        Task<string?> pop = Task.Run(() =>
        {
            (string Key, RedisValue Value)? got = client.Sync.BLPop([key], 6);
            return got is null ? null : got.Value.Value.ToString();
        });

        // 等它把连接落定，再查共享池：修复前这里是 1（BLPOP 占了共享连接）
        await Task.Delay(1200);
        var router = (SentinelRouter)client.RouterForDiagnostics;
        Assert.Equal(0, router.PrimaryPool?.SharedConnectionCount ?? 0);

        // 收尾：喂一个值让阻塞立即返回，别把测试线程吊在 6 秒上
        Assert.True(await client.SetAsync($"{key}:fill", "x"));
        await client.DelAsync($"{key}:fill");
        Assert.Null(await pop);
    }

    [Fact]
    public void sentinel_requires_master_name_and_sentinel_nodes()
    {
        // 构造期即报错，不需要真连哨兵
        var noMaster = new RedisOptions
        {
            Topology = RedisTopology.Sentinel,
            Sentinels = ["127.0.0.1:26379"], // 靶无关：构造期校验，不连哨兵
        };
        ArgumentException error = Assert.Throws<ArgumentException>(() => QuickRedisClient.Create(noMaster));
        Assert.Contains("SentinelMasterName", error.Message, StringComparison.Ordinal);

        var noSentinels = new RedisOptions
        {
            Topology = RedisTopology.Sentinel,
            SentinelMasterName = "mymaster",
        };
        Assert.Throws<ArgumentException>(() => QuickRedisClient.Create(noSentinels));
    }

    /// <summary>
    /// 回归：哨兵每 10s 刷新一次，此前每轮都为副本 new 一个新池、又只释放"端点变了"的旧池，
    /// 于是端点没变的池（连接 + 清扫定时器）整批泄漏。现在按端点复用，刷新必须返回同一批池对象。
    /// </summary>
    [Fact]
    public async Task sentinel_refresh_reuses_pools_instead_of_leaking_them()
    {
        // 断言依赖"至少发现一个副本"，故必须连副本一起门控
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = CreateSentinelClient();
        Assert.True(await client.PingAsync());

        var router = (SentinelRouter)client.RouterForDiagnostics;
        RedisConnectionPool? primaryBefore = router.PrimaryPool;
        RedisConnectionPool[] replicasBefore = [.. router.ReplicaPools];
        Assert.NotNull(primaryBefore);
        Assert.True(replicasBefore.Length >= 1, $"应发现至少一个副本，实际 {replicasBefore.Length}");

        for (int round = 0; round < 3; round++)
        {
            await router.RefreshAsync();
        }

        Assert.Equal(
            replicasBefore.Length,
            router.ReplicaPools.Count); // 池数量不随刷新增长 = 没有留下无人引用的旧池
        Assert.Contains(router.ReplicaPools, pool => ReferenceEquals(pool, replicasBefore[0]));
        Assert.True(ReferenceEquals(router.PrimaryPool, primaryBefore));
    }

    /// <summary>
    /// 回归（自查 F2）：单飞刷新共享的是任务，不是某个调用方的取消令牌。
    /// 一半调用方带着已取消的令牌并发触发刷新时，另一半必须照样拿到拓扑——
    /// 否则一个取消就会让整批命令一起失败，还会白烧退避窗口。
    /// </summary>
    [Fact]
    public async Task cancelled_refresh_callers_do_not_doom_the_shared_refresh()
    {
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = CreateSentinelClient();
        var router = (SentinelRouter)client.RouterForDiagnostics;

        var tasks = new List<Task>();
        for (int i = 0; i < 16; i++)
        {
            // 裸的已取消令牌（不借 CancellationTokenSource）：省得 CTS 被提前 Dispose 之后
            // 后台任务注册取消回调时抛 ObjectDisposedException，那是测试自己的问题而不是被测代码的。
            var doomed = new CancellationToken(true);
            // 已取消的调用方：允许它以 OperationCanceledException 退出
            tasks.Add(Task.Run(async () =>
            {
                try
                {
                    await client.PingAsync(doomed);
                }
                catch (OperationCanceledException)
                {
                }
            }));
        }

        for (int i = 0; i < 16; i++)
        {
            tasks.Add(Task.Run(async () => Assert.True(await client.PingAsync())));
        }

        await Task.WhenAll(tasks);

        // 拓扑必须仍然可用（刷新结果没被取消的调用方污染）
        string key = K("refresh-token");
        try
        {
            Assert.True(await client.SetAsync(key, "ok"));
            Assert.NotNull(router.PrimaryPool);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}
