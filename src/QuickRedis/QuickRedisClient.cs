using System.Globalization;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

/// <summary>
/// QuickRedis 客户端：支持单机、哨兵、集群、主从四种拓扑，完整命令集，AOT 友好。
/// </summary>
public sealed partial class QuickRedisClient : IAsyncDisposable
{
    private readonly ITopologyRouter _router;
    private readonly bool _ownsRouter;
    private int _disposed;

    private QuickRedisClient(ITopologyRouter router, bool ownsRouter = true)
    {
        _router = router;
        _ownsRouter = ownsRouter;
    }

    public RedisTopology Topology { get; private init; }

    public static QuickRedisClient Create(RedisOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        ITopologyRouter router = options.Topology switch
        {
            RedisTopology.Standalone => new StandaloneRouter(new RedisConnectionPool(options.Primary)),
            RedisTopology.MasterReplica => new MasterReplicaRouter(
                new RedisConnectionPool(options.Primary),
                options.Replicas.Select(r => new RedisConnectionPool(r)).ToArray()
            ),
            RedisTopology.Sentinel => CreateSentinelRouter(options),
            RedisTopology.Cluster => new ClusterRouter(
                options.Primary,
                options.Replicas.Count > 0 ? options.Replicas : [options.Primary]
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(options))
        };

        return new QuickRedisClient(router) { Topology = options.Topology };
    }

    public static QuickRedisClient Standalone(string connectionString) =>
        Create(RedisOptions.Standalone(connectionString));

    public static QuickRedisClient MasterReplica(string master, params string[] replicas) =>
        Create(RedisOptions.MasterReplica(master, replicas));

    public static QuickRedisClient Sentinel(string masterName, params string[] sentinels) =>
        Create(RedisOptions.Sentinel(masterName, sentinels));

    public static QuickRedisClient Cluster(params string[] nodes) =>
        Create(RedisOptions.Cluster(nodes));

    private static SentinelRouter CreateSentinelRouter(RedisOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.SentinelMasterName) || options.Sentinels.Count == 0)
        {
            throw new ArgumentException("哨兵拓扑需要 SentinelMasterName 与至少一个哨兵端点", nameof(options));
        }

        RedisEndPoint[] sentinels = options.Sentinels.Select(RedisEndPoint.Parse).ToArray();
        return new SentinelRouter(options.SentinelMasterName, sentinels, options.Primary);
    }

    // ---- 执行管线 ----------------------------------------------------------------------

    private ValueTask<RedisResult> ExecuteResultAsync(
        string[] arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    ) => ExecuteEncodedAsync(RespWriter.Encode(arguments), key, write, cancellationToken);

    private ValueTask<RedisResult> ExecuteInputsAsync(
        string key,
        bool write,
        CancellationToken cancellationToken,
        params RedisValueInput[] arguments
    ) => ExecuteEncodedAsync(RespWriter.EncodeInputs(arguments), key, write, cancellationToken);

    /// <summary>
    /// 执行已编码的命令（泛型值路径使用，支持二进制 bulk 参数）。
    /// </summary>
    private async ValueTask<RedisResult> ExecuteEncodedAsync(
        byte[] command,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    )
    {
        // 短 key 走栈上编码，避免每次命令都分配 byte[] 算槽位。
        int slot;
        if (key.Length <= 128)
        {
            Span<byte> stackKey = stackalloc byte[Encoding.UTF8.GetMaxByteCount(key.Length)];
            int written = Encoding.UTF8.GetBytes(key, stackKey);
            slot = RedisSlot.GetSlot(stackKey[..written]);
        }
        else
        {
            slot = RedisSlot.GetSlot(Encoding.UTF8.GetBytes(key));
        }

        for (int attempt = 0; attempt < 4; attempt++)
        {
            RedisConnectionPool pool = await _router.ResolveAsync(write, slot, cancellationToken);
            RedisConnection connection = await pool.RentAsync(cancellationToken);
            try
            {
                return await connection.SendResultAsync(command, cancellationToken);
            }
            catch (RedisServerException ex) when (TryParseRedirect(ex.RedisMessage, out char kind, out int redirectedSlot, out string endpoint))
            {
                await _router.HandleRedirectAsync(
                    new RedisRedirectException(kind, redirectedSlot, endpoint),
                    cancellationToken
                );
                slot = redirectedSlot;
                if (kind == 'A')
                {
                    // ASK 是迁移中的临时重定向：仅本次请求带 ASKING 发往目标节点，不改槽位映射。
                    return await SendAskingAsync(endpoint, command, cancellationToken);
                }
            }
            catch (RedisServerException)
            {
                // 普通服务端错误（WRONGTYPE 等）：回复已完整读取，连接健康，直接抛给调用方。
                throw;
            }
            catch (EndOfStreamException)
            {
                // 连接失效，丢弃后重试
                await connection.DisposeAsync();
                continue;
            }
            catch (Exception)
            {
                // 取消/解析异常可能留下半条未读回复：必须丢弃连接，不能带回连接池。
                await connection.DisposeAsync();
                throw;
            }
            finally
            {
                await pool.ReturnAsync(connection);
            }
        }

        throw new RedisException("Redis 请求重试次数已用尽");
    }

    private async ValueTask<RedisResult> SendAskingAsync(
        string endpoint,
        byte[] command,
        CancellationToken cancellationToken
    )
    {
        RedisConnectionPool pool = await _router.ResolveEndpointAsync(endpoint, cancellationToken);
        RedisConnection connection = await pool.RentAsync(cancellationToken);
        try
        {
            return await connection.SendAskingAsync(command, cancellationToken);
        }
        catch (EndOfStreamException)
        {
            await connection.DisposeAsync();
            throw new RedisException("ASK 重定向后连接中断");
        }
        catch (Exception)
        {
            // 同上：半条回复不能留在复用连接里。
            await connection.DisposeAsync();
            throw;
        }
        finally
        {
            await pool.ReturnAsync(connection);
        }
    }

    private async ValueTask<RedisValue> ExecuteAsync(
        string[] arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(arguments, key, write, cancellationToken);
        return result.AsValue();
    }

    private static bool TryParseRedirect(string message, out char kind, out int slot, out string endpoint)
    {
        kind = default;
        slot = 0;
        endpoint = string.Empty;
        if (!message.StartsWith("MOVED ", StringComparison.Ordinal)
            && !message.StartsWith("ASK ", StringComparison.Ordinal))
        {
            return false;
        }

        string[] parts = message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length != 3)
        {
            return false;
        }

        kind = parts[0][0];
        return int.TryParse(parts[1], NumberStyles.Integer, CultureInfo.InvariantCulture, out slot)
            && (endpoint = parts[2]).Length > 0;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0 || !_ownsRouter)
        {
            return;
        }

        await _router.DisposeAsync();
    }
}

/// <summary>
/// 客户端级异常（非 Redis 服务端错误）。
/// </summary>
public sealed class RedisException(string message) : Exception(message);
