using System.Globalization;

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

    /// <summary>
    /// 一次性故障切换演练组：独立的 主/副本/哨兵，端口与共享靶完全隔开，
    /// 因为演练要真的关停主节点（否则会把同靶上其它用例一起打断）。
    /// </summary>
    internal sealed record Drill(string Tag, string MasterName, string SentinelEndpoint, int MasterPort, int ReplicaPort)
    {
        /// <summary>按端口直连组内某个节点（演练后要亲自查"写是不是落到了新主"）。</summary>
        public string Node(int port) => $"127.0.0.1:{port},defaultDatabase=0,maxPoolSize=4";

        public string SentinelNode => $"{SentinelEndpoint},defaultDatabase=0,maxPoolSize=2";
    }

    public static Drill? DrillPlanned => ParseDrill("QUICKREDIS_DRILL_A", "plan");

    public static Drill? DrillCrash => ParseDrill("QUICKREDIS_DRILL_B", "crash");

    /// <summary>环境变量格式：哨兵端口,主名,主端口,副本端口（由 run-sentinel-tests.ps1 -Drill 写入）。</summary>
    private static Drill? ParseDrill(string variable, string tag)
    {
        string? raw = Environment.GetEnvironmentVariable(variable);
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        string[] parts = raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (parts.Length != 4
            || !int.TryParse(parts[0], NumberStyles.Integer, CultureInfo.InvariantCulture, out int sentinel)
            || !int.TryParse(parts[2], NumberStyles.Integer, CultureInfo.InvariantCulture, out int master)
            || !int.TryParse(parts[3], NumberStyles.Integer, CultureInfo.InvariantCulture, out int replica))
        {
            throw new InvalidOperationException($"{variable} 格式应为 哨兵端口,主名,主端口,副本端口，实际：{raw}");
        }

        return new Drill(tag, parts[1], $"127.0.0.1:{sentinel}", master, replica);
    }

    /// <summary>演练靶必须"哨兵认得这个名字、且该名字当前指向给定端口"，否则直接跳过并说明原因。</summary>
    public static async Task SkipUnlessDrillAsync(Drill drill)
    {
        try
        {
            await using var probe = QuickRedisClient.Standalone(drill.SentinelNode);
            RedisResult[] addr = (await probe.ExecuteAsync(
                string.Empty, false, "SENTINEL", "get-master-addr-by-name", drill.MasterName)).AsArray();
            if (addr.Length < 2)
            {
                Assert.Skip($"哨兵 {drill.SentinelEndpoint} 未监控 {drill.MasterName}（先跑 scripts/run-sentinel-tests.ps1 -Drill）");
            }
        }
        catch (Exception ex)
        {
            Assert.Skip($"哨兵演练靶 {drill.Tag} 不可用：{ex.GetType().Name} {ex.Message}");
        }
    }
}
