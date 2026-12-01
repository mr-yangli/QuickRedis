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
        await RedisSentinelServer.SkipUnlessAvailableAsync();
        await using var client = CreateSentinelClient();
        Assert.Equal(RedisTopology.Sentinel, client.Topology);

        string key = K("route");
        try
        {
            Assert.True(await client.PingAsync());
            Assert.True(await client.SetAsync(key, "from-sentinel"));
            Assert.Equal("from-sentinel", (await client.GetAsync(key)).ToString());

            // 哨兵发现的主必须就是 6379 这台真主：直连同一 db 应看到同一个键
            await using var direct = QuickRedisClient.Standalone("127.0.0.1:6379,defaultDatabase=12");
            Assert.Equal("from-sentinel", (await direct.GetAsync(key)).ToString());

            var router = (SentinelRouter)client.RouterForDiagnostics;
            Assert.NotNull(router.PrimaryPool);
            Assert.True(router.ReplicaPools.Count >= 1, $"应至少发现一个副本，实际 {router.ReplicaPools.Count}");

            // 同步面（缓存就绪后走真同步 I/O）
            Assert.True(client.Sync.Set(key, "from-sync"));
            Assert.Equal("from-sync", client.Sync.Get(key).ToString());
            Assert.Equal("from-sync", (await direct.GetAsync(key)).ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public void sentinel_requires_master_name_and_sentinel_nodes()
    {
        // 构造期即报错，不需要真连哨兵
        var noMaster = new RedisOptions
        {
            Topology = RedisTopology.Sentinel,
            Sentinels = ["127.0.0.1:26379"],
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
}
