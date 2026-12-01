namespace QuickRedis.Tests;

/// <summary>
/// 本机哨兵/主从靶探测：哨兵节点可用 QUICKREDIS_SENTINEL_NODES 覆盖（默认 127.0.0.1:26379 监控 mymaster），
/// 主 6379 + 副本 6380 由 scripts/run-sentinel-tests.ps1 一键拉起。
/// </summary>
internal static class RedisSentinelServer
{
    public const string MasterName = "mymaster";

    public static string[] Sentinels { get; } =
        (Environment.GetEnvironmentVariable("QUICKREDIS_SENTINEL_NODES") ?? "127.0.0.1:26379")
        .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    /// <summary>哨兵发现出的主节点连接串模板（带测试库与池上限）。</summary>
    public static string MasterTemplate =>
        Environment.GetEnvironmentVariable("QUICKREDIS_SENTINEL_MASTER_TEMPLATE")
        ?? "127.0.0.1:6379,defaultDatabase=12,maxPoolSize=8,idleseconds=0";

    public static string[] Replicas { get; } =
        (Environment.GetEnvironmentVariable("QUICKREDIS_REPLICA_NODES") ?? "127.0.0.1:6380")
        .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    private static readonly Lazy<Task<bool>> SentinelProbe = new(async () =>
    {
        try
        {
            await using var client = QuickRedisClient.Sentinel(MasterName, Sentinels);
            return await client.PingAsync();
        }
        catch
        {
            return false;
        }
    });

    private static readonly Lazy<Task<bool>> ReplicaProbe = new(async () =>
    {
        try
        {
            await using var client = QuickRedisClient.Standalone($"{Replicas[0]},defaultDatabase=12");
            string info = (await client.InfoAsync("replication")).ToString();
            return info.Contains("role:slave", StringComparison.Ordinal);
        }
        catch
        {
            return false;
        }
    });

    public static async Task SkipUnlessAvailableAsync()
    {
        if (!await SentinelProbe.Value)
        {
            Assert.Skip("Redis 哨兵不可用（QUICKREDIS_SENTINEL_NODES）");
        }
    }

    public static async Task SkipUnlessReplicaAsync()
    {
        await SkipUnlessAvailableAsync();
        Assert.SkipWhen(!await ReplicaProbe.Value, "Redis 副本不可用（QUICKREDIS_REPLICA_NODES）");
    }
}
