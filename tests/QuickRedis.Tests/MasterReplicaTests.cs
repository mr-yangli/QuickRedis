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

    /// <summary>
    /// 回归（审查 #10）：SORT / GEORADIUS / GEORADIUSBYMEMBER 因为有 STORE 变体，在服务器侧是 write 命令，
    /// 标成读会在主从拓扑下恒报 -READONLY（实测 8/8）；而只读版（SORT_RO / GEOSEARCH / GEORADIUS_RO）
    /// 才能落到副本。副本靶在场时执行。
    /// </summary>
    [Fact]
    public async Task server_write_flagged_commands_route_to_primary_while_ro_variants_scale()
    {
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = QuickRedisClient.MasterReplica(MasterCs, ReplicaCs);
        string list = K("sort"), geo = K("geo");
        try
        {
            await client.RPushAsync(list, "3", "1", "2");
            await client.GeoAddAsync(geo, new[] { (13.361389, 38.115556, "AC") }, false, false);

            // 先等副本真的拿到数据（只读版会落到副本），再一次性断言，避免把复制延迟算成路由问题
            await using (QuickRedisClient replica = QuickRedisClient.Standalone(ReplicaCs[0]))
            {
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while ((await replica.LLenAsync(list)) < 3 && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(100);
                }
            }

            // 回归点：这两条在服务器侧是 write 命令，此前被标成读 → 每次都栽在 -READONLY
            Assert.Equal(new[] { "1", "2", "3" }, (await client.SortAsync(list)).Select(v => v.ToString()).ToArray());
            Assert.Equal(3, client.Sync.Sort(list).Length);
            Assert.Equal(3, await client.SortStoreAsync(list, K("sortstore")));
            Assert.Single(await client.GeoRadiusAsync(geo, 13.361389, 38.115556, 5));
            Assert.Single(await client.GeoRadiusByMemberAsync(geo, "AC", 5));
            Assert.Single(client.Sync.GeoRadius(geo, 13.361389, 38.115556, 5));

            // 只读版必须可用（GEORADIUS_RO 自 3.4 起；GEOSEARCH 要 6.2，本靶不覆盖）
            Assert.Single(await client.GeoRadiusRoAsync(geo, 13.361389, 38.115556, 5));
            Assert.Single(client.Sync.GeoRadiusRo(geo, 13.361389, 38.115556, 5));
            await client.DelAsync(K("sortstore"));
        }
        finally
        {
            await client.DelAsync(list, geo);
        }
    }

    /// <summary>
    /// 回归（审查 #12）：路由键为空的服务/管理命令是节点本地的，交给副本应答只会得到局部答案。
    /// 此前 InfoAsync 在本靶上连续 8 次都由副本回答（role:slave），集群下 DbSize 只反映槽 0 节点。
    /// </summary>
    [Fact]
    public async Task service_commands_are_always_answered_by_the_primary()
    {
        await RedisSentinelServer.SkipUnlessReplicaAsync();
        await using var client = QuickRedisClient.MasterReplica(MasterCs, ReplicaCs);
        Assert.True(await client.PingAsync());

        for (int i = 0; i < 8; i++)
        {
            Assert.Contains("role:master", (await client.InfoAsync("replication")).ToString(), StringComparison.Ordinal);
            Assert.Contains("role:master", client.Sync.Info("replication").ToString(), StringComparison.Ordinal);
            Dictionary<string, string> config = await client.ConfigGetAsync("maxmemory");
            Assert.True(config.ContainsKey("maxmemory"));
        }

        // 数据读仍然可以落到副本（这才是主从拓扑存在的理由）
        string key = K("read-scaling");
        try
        {
            Assert.True(await client.SetAsync(key, "on-primary"));
            Assert.Equal("on-primary", await RedisTestServer.EventuallyReadAsync(client, key, "on-primary"));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}
