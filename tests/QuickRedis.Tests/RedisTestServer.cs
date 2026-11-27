namespace QuickRedis.Tests;

/// <summary>
/// 本机/远端 Redis 探测：可用性 + 版本门槛。
/// 连接串可用环境变量 QUICKREDIS_TEST_CONNECTION 覆盖（默认本机 127.0.0.1:6379 db12）；
/// 版本不够的命令按服务器版本动态跳过，而不是误报失败。
/// </summary>
internal static class RedisTestServer
{
    public static string Connection { get; } =
        Environment.GetEnvironmentVariable("QUICKREDIS_TEST_CONNECTION")
        ?? "127.0.0.1:6379,defaultDatabase=12,maxPoolSize=16";

    /// <summary>
    /// 与 <see cref="Connection"/> 同服务器/同库，但连接池上限 1（验证连接复用相关行为）。
    /// </summary>
    public static string SingleConnection { get; } = BuildSingleConnection();

    private static string BuildSingleConnection()
    {
        string[] segments = Connection
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(segment => !segment.StartsWith("maxPoolSize=", StringComparison.OrdinalIgnoreCase))
            .ToArray();
        return string.Join(',', segments) + ",maxPoolSize=1";
    }

    private static readonly Lazy<Task<(bool Available, Version Version)>> Probe = new(async () =>
    {
        try
        {
            await using var client = QuickRedisClient.Standalone(Connection);
            if (!await client.PingAsync())
            {
                return (false, new Version(0, 0));
            }

            string info = (await client.InfoAsync("server")).ToString();
            foreach (string line in info.Split('\n'))
            {
                if (line.StartsWith("redis_version:", StringComparison.Ordinal))
                {
                    string text = line["redis_version:".Length..].Trim();
                    int dash = text.IndexOf('-');
                    if (dash > 0)
                    {
                        text = text[..dash];
                    }

                    return (true, Version.Parse(text));
                }
            }

            return (true, new Version(0, 0));
        }
        catch
        {
            return (false, new Version(0, 0));
        }
    });

    public static async Task<bool> IsAvailableAsync() => (await Probe.Value).Available;

    public static async Task SkipUnlessAvailableAsync() =>
        Assert.SkipWhen(!await IsAvailableAsync(), "Redis 不可用");

    public static async Task SkipUnlessVersionAsync(string minVersion)
    {
        (bool available, Version version) = await Probe.Value;
        Assert.SkipWhen(!available, "Redis 不可用");
        Assert.SkipWhen(version < Version.Parse(minVersion), $"需要 Redis {minVersion}+（当前 {version}）");
    }
}