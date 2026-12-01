using QuickRedis;
using QuickRedis.Internal;

namespace QuickRedis.Tests;

/// <summary>
/// 主从拓扑（写主读从）：写落主池、读会用到副本池、副本上能看到复制后的数据、同步面同样工作。
/// 读路由证据取自池诊断计数，不新增热路径埋点。
/// </summary>
public class MasterReplicaTests
{
    private static readonly string Prefix = $"qr:mr:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static string MasterCs => RedisSentinelServer.MasterTemplate;

    private static string[] ReplicaCs =>
        RedisSentinelServer.Replicas.Select(r => $"{r},defaultDatabase=12,maxPoolSize=8,idleseconds=0").ToArray();

    [Fact]
    public async Task writes_go_to_primary_and_reads_reach_replicas()
    {
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = QuickRedisClient.MasterReplica(MasterCs, ReplicaCs);
        Assert.Equal(RedisTopology.MasterReplica, client.Topology);

        var router = (MasterReplicaRouter)client.RouterForDiagnostics;
        Assert.True(router.ReplicaPools.Count >= 1);

        string key = K("route");
        try
        {
            Assert.True(await client.SetAsync(key, "written-on-master"));
            // 读会轮询到副本，复制是异步的 → 只能断言最终一致
            Assert.Equal("written-on-master", await RedisTestServer.EventuallyReadAsync(client, key, "written-on-master"));

            // 副本上应能读到复制后的值（本机复制，毫秒级；轮询到出现为止）
            await using var replica = QuickRedisClient.Standalone(ReplicaCs[0]);
            var deadline = DateTime.UtcNow.AddSeconds(10);
            RedisValue seen = default;
            while (DateTime.UtcNow < deadline)
            {
                seen = await replica.GetAsync(key);
                if (!seen.IsNull)
                {
                    break;
                }

                await Task.Delay(100);
            }

            Assert.Equal("written-on-master", seen.ToString());

            // 连续读之后，副本池必须真的被用过（共享连接已建立）
            for (int i = 0; i < 40; i++)
            {
                await client.GetAsync(key);
            }

            Assert.True(
                router.ReplicaPools.All(p => p.SharedConnectionCount >= 1),
                $"读应轮询到副本池，实际连接数 {string.Join(",", router.ReplicaPools.Select(p => p.SharedConnectionCount))}");
            Assert.True(router.PrimaryPool.SharedConnectionCount >= 1, "写应落在主池");

            // 同步面同样可用
            Assert.True(client.Sync.Set(key, "sync-written"));
            Assert.Equal("sync-written", RedisTestServer.EventuallyReadSync(client.Sync, key, "sync-written"));
            Assert.True(await client.ExistsAsync(key));

            // 多键命令按第一个键路由，不应抛 CROSSSLOT（非集群拓扑本就没有槽概念）
            string other = K("route2");
            await client.MSetAsync([
                new KeyValuePair<string, RedisValueInput>(key, "1"),
                new KeyValuePair<string, RedisValueInput>(other, "2"),
            ]);
            Assert.Equal(2, await client.DelAsync(key, other));
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(K("route2"));
        }
    }

    [Fact]
    public async Task master_replica_without_replicas_reads_from_primary()
    {
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = QuickRedisClient.MasterReplica(MasterCs);
        var router = (MasterReplicaRouter)client.RouterForDiagnostics;
        Assert.Empty(router.ReplicaPools);

        string key = K("solo");
        try
        {
            Assert.True(await client.SetAsync(key, "v"));
            Assert.Equal("v", (await client.GetAsync(key)).ToString());
            Assert.True(router.PrimaryPool.SharedConnectionCount >= 1);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}
