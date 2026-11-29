using System.Globalization;

namespace QuickRedis;

/// <summary>
/// 拓扑类型。
/// </summary>
public enum RedisTopology
{
    Standalone,
    Sentinel,
    Cluster,
    MasterReplica
}

/// <summary>
/// 单个 Redis 节点配置。
/// </summary>
public sealed record RedisEndPoint(
    string Host,
    int Port = 6379,
    string? Password = null,
    int Database = 0,
    string? User = null,
    bool Ssl = false,
    int ConnectTimeoutMs = 5000,
    int ReceiveTimeoutMs = 5000,
    int MinPoolSize = 1,
    int MaxPoolSize = 32,
    int IdleSeconds = 300)
{
    public string HostAndPort => $"{Host}:{Port}";

    public static RedisEndPoint Parse(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        string[] segments = connectionString.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        string[] hostPort = segments[0].Split(':', 2);
        string host = hostPort[0];
        int port = hostPort.Length == 2 ? int.Parse(hostPort[1], CultureInfo.InvariantCulture) : 6379;

        string? password = null, user = null;
        int database = 0, connectTimeout = 5000, receiveTimeout = 5000, minPool = 1, maxPool = 32, idleSeconds = 300;
        bool ssl = false;

        foreach (string segment in segments.Skip(1))
        {
            int eq = segment.IndexOf('=');
            if (eq <= 0)
            {
                continue;
            }

            string key = segment[..eq].Trim();
            string value = segment[(eq + 1)..].Trim();
            switch (key.ToLowerInvariant())
            {
                case "password":
                    password = value;
                    break;
                case "user":
                    user = value;
                    break;
                case "defaultdatabase":
                case "database":
                    database = int.Parse(value, CultureInfo.InvariantCulture);
                    break;
                case "connecttimeout":
                    connectTimeout = int.Parse(value, CultureInfo.InvariantCulture);
                    break;
                case "receivetimeout":
                case "synctimeout":
                    receiveTimeout = int.Parse(value, CultureInfo.InvariantCulture);
                    break;
                case "minpoolsize":
                    minPool = int.Parse(value, CultureInfo.InvariantCulture);
                    break;
                case "maxpoolsize":
                    maxPool = int.Parse(value, CultureInfo.InvariantCulture);
                    break;
                case "idleseconds":
                case "idle":
                    idleSeconds = int.Parse(value, CultureInfo.InvariantCulture);
                    break;
                case "ssl":
                    ssl = bool.Parse(value);
                    break;
            }
        }

        return new RedisEndPoint(host, port, password, database, user, ssl, connectTimeout, receiveTimeout, minPool, maxPool, idleSeconds);
    }
}

/// <summary>
/// 连接选项：主节点 + 可选副本/哨兵；拓扑由提供的节点组合自动判定。
/// </summary>
public sealed class RedisOptions
{
    public RedisEndPoint Primary { get; set; } = new("127.0.0.1");

    public IReadOnlyList<RedisEndPoint> Replicas { get; set; } = [];

    public IReadOnlyList<string> Sentinels { get; set; } = [];

    public string? SentinelMasterName { get; set; }

    public RedisTopology Topology { get; set; } = RedisTopology.Standalone;

    /// <summary>
    /// 对象 → 字节的序列化委托。默认只支持无反射的基本类型；复杂对象请显式配置
    /// （如 <c>Serialize = (value, type) => JsonSerializer.SerializeToUtf8Bytes(value, type, options)</c>）。
    /// </summary>
    public RedisSerializeDelegate Serialize { get; set; } = DefaultRedisSerializer.Serialize;

    /// <summary>
    /// 字节 → 对象的反序列化委托。默认只支持无反射的基本类型；复杂对象请显式配置
    /// （如 <c>Deserialize = (bytes, type) => JsonSerializer.Deserialize(bytes.Span, type, options)</c>）。
    /// </summary>
    public RedisDeserializeDelegate Deserialize { get; set; } = DefaultRedisSerializer.Deserialize;

    public static RedisOptions Standalone(string connectionString) =>
        new() { Primary = RedisEndPoint.Parse(connectionString), Topology = RedisTopology.Standalone };

    public static RedisOptions MasterReplica(string master, params string[] replicas) =>
        new()
        {
            Primary = RedisEndPoint.Parse(master),
            Replicas = replicas.Select(RedisEndPoint.Parse).ToArray(),
            Topology = RedisTopology.MasterReplica
        };

    public static RedisOptions Sentinel(string masterName, params string[] sentinels) =>
        new()
        {
            SentinelMasterName = masterName,
            Sentinels = sentinels,
            Topology = RedisTopology.Sentinel
        };

    public static RedisOptions Cluster(params string[] nodes)
    {
        if (nodes is null || nodes.Length == 0)
        {
            throw new ArgumentException("至少需要给出一个集群节点", nameof(nodes));
        }
        return new RedisOptions
        {
            Replicas = nodes.Select(RedisEndPoint.Parse).ToArray(),
            Primary = RedisEndPoint.Parse(nodes[0]),
            Topology = RedisTopology.Cluster
        };
    }
}
