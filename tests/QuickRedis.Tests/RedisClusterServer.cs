namespace QuickRedis.Tests;

/// <summary>
/// 本机/远端 Redis 集群探测：节点列表可用环境变量 QUICKREDIS_CLUSTER_NODES 覆盖
/// （默认本机 127.0.0.1:7001-7003 三主，scripts/run-cluster-tests.ps1 可一键拉起）。
/// 集群只有 db0，连接串不得带 defaultDatabase（入口会直接报错）。
/// </summary>
internal static class RedisClusterServer
{
    public static string[] Nodes { get; } =
        (Environment.GetEnvironmentVariable("QUICKREDIS_CLUSTER_NODES")
            ?? "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003")
        .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    /// <summary>只给第一个种子节点：用来验证 MOVED 重定向真的被跟随，而不是靠多节点碰运气。</summary>
    public static string SingleSeed => Nodes[0];

    private static readonly Lazy<Task<bool>> Probe = new(async () =>
    {
        try
        {
            await using var client = QuickRedisClient.Cluster(Nodes);
            return await client.PingAsync();
        }
        catch
        {
            return false;
        }
    });

    public static async Task<bool> IsAvailableAsync() => await Probe.Value;

    public static async Task SkipUnlessAvailableAsync() =>
        Assert.SkipWhen(!await IsAvailableAsync(), "Redis 集群不可用（QUICKREDIS_CLUSTER_NODES）");
}
