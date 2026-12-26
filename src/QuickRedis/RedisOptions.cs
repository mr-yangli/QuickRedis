using System.Globalization;
using System.Text;

namespace QuickRedis;

/// <summary>
/// 拓扑类型。
/// </summary>
public enum RedisTopology
{
    /// <summary>单机拓扑构造入口</summary>
    Standalone,
    /// <summary>哨兵：自动发现主从并在故障切换后刷新</summary>
    Sentinel,
    /// <summary>集群：按 CRC16 槽位路由并跟随 MOVED/ASK</summary>
    Cluster,
    /// <summary>主从：写主读从，副本轮询</summary>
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
    int IdleSeconds = 300,
    string? ClientName = null)
{
    /// <summary>
    /// 记录类型合成的 ToString 会把 Password 原样打出来，而端点对象常被写进日志与异常消息；
    /// 这里保持记录类型的字段罗列格式，只把密码换成打码（sealed record 的 PrintMembers 是私有的，只能换 ToString）。
    /// </summary>
    public override string ToString()
    {
        var builder = new StringBuilder(192);
        builder.Append("RedisEndPoint { ");
        AppendMembers(builder);
        builder.Append(" }");
        return builder.ToString();
    }

    private void AppendMembers(StringBuilder builder)
    {
        builder.Append("Host = ").Append(Host);
        builder.Append(", Port = ").Append(Port.ToString(CultureInfo.InvariantCulture));
        builder.Append(", Password = ");
        if (Password is not null)
        {
            builder.Append("***");
        }
        else
        {
            builder.Append("null");
        }

        builder.Append(", Database = ").Append(Database.ToString(CultureInfo.InvariantCulture));
        builder.Append(", User = ");
        if (User is not null)
        {
            builder.Append('"').Append(User).Append('"');
        }
        else
        {
            builder.Append("null");
        }

        builder.Append(", Ssl = ").Append(Ssl);
        builder.Append(", ConnectTimeoutMs = ").Append(ConnectTimeoutMs.ToString(CultureInfo.InvariantCulture));
        builder.Append(", ReceiveTimeoutMs = ").Append(ReceiveTimeoutMs.ToString(CultureInfo.InvariantCulture));
        builder.Append(", MinPoolSize = ").Append(MinPoolSize.ToString(CultureInfo.InvariantCulture));
        builder.Append(", MaxPoolSize = ").Append(MaxPoolSize.ToString(CultureInfo.InvariantCulture));
        builder.Append(", IdleSeconds = ").Append(IdleSeconds.ToString(CultureInfo.InvariantCulture));
        builder.Append(", ClientName = ");
        if (ClientName is not null)
        {
            builder.Append('"').Append(ClientName).Append('"');
        }
        else
        {
            builder.Append("null");
        }

    }

    /// <summary>
    /// 取值校验：连接串解析与 <see cref="QuickRedisClient.Create"/> 两个真实入口都会调用，
    /// 避免非法值拖到建连或 SemaphoreSlim 构造时才炸出看不懂的异常。
    /// 记录类的 `with` 复制不经过构造函数，所以只能显式调用而不能放进构造函数体。
    /// </summary>
    internal void Validate(string? source = null)
    {
        string at = source is null ? string.Empty : $"（{source}）";
        if (string.IsNullOrWhiteSpace(Host))
        {
            throw new ArgumentException($"主机名不能为空{at}", nameof(Host));
        }

        if (Host.Contains('=', StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"主机段 \"{Host}\" 含 '='，看起来是漏写主机名的配置项：连接串形如 host:port,password=...,defaultDatabase=0{at}",
                nameof(Host));
        }

        if (Host.Contains(' ', StringComparison.Ordinal) || Host.Contains(',', StringComparison.Ordinal))
        {
            throw new ArgumentException($"主机名 \"{Host}\" 含空格或逗号，不合法{at}", nameof(Host));
        }

        // 直接构造端点时容易把 HostAndPort 的 IPv6 形式原样塞进来（"Host = \"[::1]\""），
        // 那样 HostAndPort 会再包一层变成 "[[::1]]:6379"，回连必然失败。Parse 会剥掉方括号，
        // 构造函数不会，所以在这一层拦住。
        if (Host.Contains('[', StringComparison.Ordinal) || Host.Contains(']', StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"主机名 \"{Host}\" 不应带 IPv6 方括号：写 \"::1\"，或用 RedisEndPoint.Parse(\"[{Host}]:port\") 让它自动剥离{at}",
                nameof(Host));
        }

        if (Port is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(Port), Port, $"端口需在 1-65535{at}");
        }

        if (Database < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(Database), Database, $"数据库序号不能为负（集群模式必须为 0）{at}");
        }

        if (MinPoolSize < 0)
        {
            // 0 是合法取值（= 不预热，首次用时再建连），旧版本也接受；这里只拦负数
            throw new ArgumentOutOfRangeException(nameof(MinPoolSize), MinPoolSize, $"minPoolSize 不能为负{at}");
        }

        if (MaxPoolSize < 1)
        {
            // 交给 SemaphoreSlim 抛 ArgumentOutOfRangeException 的话，用户看到的是看不懂的构造异常，
            // 而不是"maxPoolSize 至少为 1"这种能直接照着改的提示。
            throw new ArgumentOutOfRangeException(nameof(MaxPoolSize), MaxPoolSize, $"maxPoolSize 至少为 1{at}");
        }

        if (MaxPoolSize < MinPoolSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxPoolSize), MaxPoolSize, $"maxPoolSize 不能小于 minPoolSize（当前 minPoolSize={MinPoolSize}）{at}");
        }

        // 服务端会直接拒含空格/换行/超长的客户端名（ERR Client names cannot contain spaces...），
        // 而握手失败会让**每条新建连接**都起不来——必须在解析期拦住，否则报错点离配置项极远。
        if (ClientName is { Length: > 0 })
        {
            if (ClientName.Length > 128)
            {
                throw new ArgumentException($"name= 长度需 ≤128（当前 {ClientName.Length}）{at}", nameof(ClientName));
            }

            if (ClientName.Any(char.IsWhiteSpace) || ClientName.Any(c => c < 0x20))
            {
                throw new ArgumentException($"name= 不能含空格或控制字符（服务端会拒绝）：\"{ClientName}\"{at}", nameof(ClientName));
            }
        }

        if (ConnectTimeoutMs < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(ConnectTimeoutMs), ConnectTimeoutMs, $"connectTimeout 不能为负（0 表示不限）{at}");
        }

        if (ReceiveTimeoutMs < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(ReceiveTimeoutMs), ReceiveTimeoutMs, $"receiveTimeout 不能为负（0 表示不限）{at}");
        }

        if (IdleSeconds < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(IdleSeconds), IdleSeconds, $"idleSeconds 不能为负（0 表示关闭逐出）{at}");
        }
    }

    /// <summary>IPv6 主机自动加方括号，保证 HostAndPort 可直接对比与回连。</summary>
    public string HostAndPort => Host.Contains(':') ? $"[{Host}]:{Port}" : $"{Host}:{Port}";

    /// <summary>解析连接串为端点配置</summary>
    public static RedisEndPoint Parse(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        string[] segments = connectionString.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (segments.Length == 0)
        {
            // 例如 ",,,"：全是分隔符，Split 后没有任何片段，直接索引会得到 IndexOutOfRangeException。
            throw new FormatException($"连接串 \"{connectionString}\" 缺少主机段");
        }

        (string host, int port) = ParseHostPort(segments[0]);

        string? password = null, user = null, clientName = null;
        int database = 0, connectTimeout = 5000, receiveTimeout = 5000, minPool = 1, maxPool = 32, idleSeconds = 300;
        bool ssl = false;

        foreach (string segment in segments.Skip(1))
        {
            int eq = segment.IndexOf('=');
            if (eq <= 0)
            {
                // 旧版会静默跳过这种片段，于是多主机串（SE.Redis 风格）只连第一台还看不出来
                throw new FormatException(
                    segment.Contains(':', StringComparison.Ordinal)
                        ? $"连接片段 \"{segment}\" 看起来是另一个节点：本工程一个连接串只描述一个端点，"
                            + "多节点请用 QuickRedisClient.Cluster(nodes…) / MasterReplica(master, replicas…)"
                        : $"连接串片段 \"{segment}\" 不是 key=value 形式");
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
                    database = ParseInt(key, value);
                    break;
                case "connecttimeout":
                    connectTimeout = ParseInt(key, value);
                    break;
                case "receivetimeout":
                case "synctimeout":
                    receiveTimeout = ParseInt(key, value);
                    break;
                case "minpoolsize":
                    minPool = ParseInt(key, value);
                    break;
                case "maxpoolsize":
                    maxPool = ParseInt(key, value);
                    break;
                case "idleseconds":
                case "idle":
                    idleSeconds = ParseInt(key, value);
                    break;
                case "ssl":
                    if (!bool.TryParse(value, out ssl))
                    {
                        throw new FormatException($"ssl 只接受 true/false，实际为 \"{value}\"");
                    }

                    break;
                case "name":
                case "clientname":
                    // 池级连接名：每条新连接在握手阶段发 CLIENT SETNAME，
                    // 这才是"让自己的连接在 CLIENT LIST 里认得出来"的正确做法
                    clientName = value;
                    break;
                default:
                    // 静默跳过会让 recivetimeout=3000 这类拼写错误无声失效
                    throw new FormatException($"未知的连接串选项 \"{key}\"");
            }
        }

        RedisEndPoint endpoint = new(host, port, password, database, user, ssl, connectTimeout, receiveTimeout, minPool, maxPool, idleSeconds, clientName);
        // 只标注来源、不回显整串：连接串里可能带口令
        endpoint.Validate("来自连接串");
        return endpoint;
    }

    private static int ParseInt(string key, string value) =>
        int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsed)
            ? parsed
            : throw new FormatException($"{key} 需要整数，实际为 \"{value}\"");

    /// <summary>支持 <c>host</c>、<c>host:port</c>、<c>[::1]:port</c>；缺省端口 6379。</summary>
    private static (string Host, int Port) ParseHostPort(string segment)
    {
        if (segment.StartsWith('['))
        {
            int close = segment.IndexOf(']');
            if (close < 0)
            {
                throw new FormatException($"IPv6 主机需要方括号，实际为 \"{segment}\"");
            }

            string host = segment[1..close];
            if (close == segment.Length - 1)
            {
                return (host, 6379);
            }

            if (segment[close + 1] != ':')
            {
                throw new FormatException($"方括号后应接 \":端口\"，实际为 \"{segment}\"");
            }

            return (host, ParseInt("端口", segment[(close + 2)..]));
        }

        string[] hostPort = segment.Split(':', 2);
        int port = hostPort.Length == 2 ? ParseInt("端口", hostPort[1]) : 6379;
        return (hostPort[0].Trim(), port);
    }
}

/// <summary>
/// 连接选项：主节点 + 可选副本/哨兵；拓扑由提供的节点组合自动判定。
/// </summary>
public sealed class RedisOptions
{
    /// <summary>主节点（或哨兵发现前的模板）端点配置</summary>
    public RedisEndPoint Primary { get; set; } = new("127.0.0.1");

    /// <summary>只读副本端点列表（主从拓扑）</summary>
    public IReadOnlyList<RedisEndPoint> Replicas { get; set; } = [];

    /// <summary>哨兵节点连接串列表（哨兵拓扑）</summary>
    public IReadOnlyList<string> Sentinels { get; set; } = [];

    /// <summary>要发现的哨兵主服务名</summary>
    public string? SentinelMasterName { get; set; }

    /// <summary>拓扑类型；由所选工厂设定</summary>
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

    /// <summary>
    /// 连接断开（响应丢失）时是否重发**写**命令。默认 <c>true</c>：韧性优先，代价是写变成"至少一次"——
    /// 命令可能已在服务器生效而响应没读到，重发会二次生效（<c>INCR</c>/<c>LPUSH</c>/整批管道尤其明显）。
    /// 设为 <c>false</c> 时写命令不再自动重发，改为抛 <see cref="RedisException"/> 由调用方决定是否重试；
    /// 读命令始终重试（重发无副作用）。
    /// </summary>
    public bool RetryWritesOnDisconnect { get; set; } = true;

    /// <summary>
    /// 分布式锁（<c>Acquire</c> / <c>AcquireAsync</c>）争用时的退避起点：第一次重试前等这么久，之后按 2 的幂
    /// 退避到 <see cref="LockRetryMax"/>，带 ±25% 抖动。默认 2 毫秒。同一客户端里持有者一释放，等待方会立即
    /// 被唤醒重试；退避只决定感知不到释放方（别的进程持有）时的轮询节奏。
    /// </summary>
    public TimeSpan LockRetryBase { get; set; } = TimeSpan.FromMilliseconds(2);

    /// <summary>分布式锁争用退避的上限，默认 50 毫秒；不能小于 <see cref="LockRetryBase"/>。</summary>
    public TimeSpan LockRetryMax { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>单机拓扑选项</summary>
    public static RedisOptions Standalone(string connectionString) =>
        new() { Primary = RedisEndPoint.Parse(connectionString), Topology = RedisTopology.Standalone };

    /// <summary>主从拓扑选项</summary>
    public static RedisOptions MasterReplica(string master, params string[] replicas) =>
        new()
        {
            Primary = RedisEndPoint.Parse(master),
            Replicas = replicas.Select(RedisEndPoint.Parse).ToArray(),
            Topology = RedisTopology.MasterReplica
        };

    /// <summary>哨兵拓扑选项</summary>
    public static RedisOptions Sentinel(string masterName, params string[] sentinels) =>
        new()
        {
            SentinelMasterName = masterName,
            Sentinels = sentinels,
            Topology = RedisTopology.Sentinel
        };

    /// <summary>集群拓扑选项</summary>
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
