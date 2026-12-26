using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    /// <summary>
    /// 开启事务（独占一条连接，MULTI → 命令入队 → EXEC）。
    /// </summary>
    public ValueTask<QuickRedisTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
        BeginTransactionAsync([], cancellationToken);

    /// <summary>
    /// 开启事务并先 WATCH 指定 key：EXEC 前被监视 key 被改动时事务中止（ExecAsync 返回 null）。
    /// </summary>
    public async ValueTask<QuickRedisTransaction> BeginTransactionAsync(IEnumerable<string> watchKeys, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        string[] keys = watchKeys.ToArray();
        // 只有集群按 WATCH 键定槽；其余拓扑不看槽位，省掉一次 UTF-8 编码 + CRC16。
        int slot = Topology == RedisTopology.Cluster && keys.Length > 0 ? ComputeSlot(keys[0]) : 0;
        RedisConnectionPool pool = await _router.ResolveAsync(true, slot, cancellationToken);
        RedisConnection connection = await pool.RentAsync(cancellationToken);
        try
        {
            if (keys.Length > 0)
            {
                // WATCH 与 MULTI 同一次写出、一次读回：省一个往返。
                RedisResult[] replies = await connection.SendPipelineResultsAsync(
                    [RespWriter.Encode(["WATCH", .. keys]), RespWriter.Encode("MULTI")],
                    cancellationToken
                );
                if (!replies[0].AsValue().ToBoolean())
                {
                    throw new RedisException("WATCH 失败");
                }
            }
            else
            {
                await connection.SendResultAsync(RespWriter.Encode("MULTI"), cancellationToken);
            }

            return new QuickRedisTransaction(connection, pool);
        }
        catch
        {
            await connection.DisposeAsync();
            await pool.ReturnAsync(connection);
            throw;
        }
    }
}

/// <summary>
/// Redis 事务：命令入队后一次性执行。未 Exec/Discard 就 Dispose 会自动 DISCARD，避免 MULTI 状态泄漏回连接池。
/// </summary>
public sealed class QuickRedisTransaction : IAsyncDisposable
{
    private readonly RedisConnection _connection;
    private readonly RedisConnectionPool _pool;
    private readonly List<byte[]> _commands = [];
    private int _disposed;
    private int _finished;
    private int _execAttempted;

    internal QuickRedisTransaction(RedisConnection connection, RedisConnectionPool pool)
    {
        _connection = connection;
        _pool = pool;
    }

    /// <summary>事务已 Exec/Discard 后禁止继续入队或重试执行。</summary>
    private void ThrowIfFinished()
    {
        if (Volatile.Read(ref _finished) != 0)
        {
            throw new InvalidOperationException("事务已结束，不能再入队或执行；请重新开启事务。");
        }

        if (Volatile.Read(ref _execAttempted) != 0)
        {
            throw new InvalidOperationException("事务已执行过，请重新开启事务。");
        }
    }

    /// <summary>把命令入队到已开启的事务</summary>
    public QuickRedisTransaction Queue(string[] arguments)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ThrowIfFinished();
        _commands.Add(RespWriter.Encode(arguments));
        return this;
    }

    /// <summary>入队 SET</summary>
    public QuickRedisTransaction QueueSet(string key, string value) =>
        Queue(["SET", key, value]);

    /// <summary>入队 INCR</summary>
    public QuickRedisTransaction QueueIncr(string key) =>
        Queue(["INCR", key]);

    /// <summary>入队 HSET</summary>
    public QuickRedisTransaction QueueHSet(string key, string field, string value) =>
        Queue(["HSET", key, field, value]);

    /// <summary>入队 DEL</summary>
    public QuickRedisTransaction QueueDel(params string[] keys) =>
        Queue(["DEL", .. keys]);

    /// <summary>
    /// 执行事务，返回每个入队命令的结果；被 WATCH 中止时返回 null。
    /// </summary>
    public async ValueTask<RedisValue[]?> ExecAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ThrowIfFinished();
        if (_commands.Count == 0)
        {
            await DiscardAsync(cancellationToken);
            return [];
        }

        // 原子抢占"已尝试执行"闩锁（判读与置位一步完成，并发双 Exec 只有一个能进）：
        // Exec 失败后 MULTI 状态可能仍在，允许 Dispose/Discard 清场，但禁止再次 Exec——
        // 重发同一批命令会在没有 MULTI 的情况下逐条真实执行，造成重复副作用。
        if (Interlocked.CompareExchange(ref _execAttempted, 1, 0) != 0)
        {
            throw new InvalidOperationException("事务已执行过，请重新开启事务。");
        }

        // EXEC 接在入队命令后面同一次写出：入队回复与执行结果一次读回，再省一个往返。
        _commands.Add(RespWriter.Encode("EXEC"));
        RedisResult[] replies;
        try
        {
            replies = await _connection.SendPipelineResultsAsync(_commands, cancellationToken);
        }
        catch (RedisServerException ex)
        {
            // 入队阶段就出错时，服务器对那条命令回错误、对 EXEC 回 EXECABORT，事务到此已不在 MULTI 状态；
            // 回复都已读干净，标记结束即可把连接安全归还（不必也不能再 DISCARD）。
            Volatile.Write(ref _finished, 1);
            throw new RedisException($"事务命令入队失败：{ex.RedisMessage}");
        }

        Volatile.Write(ref _finished, 1);
        RedisResult result = replies[^1];
        return result.IsArray ? QuickRedisClient.ToValues(result) : null;
    }

    /// <summary>DISCARD：放弃事务并归还连接</summary>
    public async ValueTask DiscardAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _finished) != 0)
        {
            throw new InvalidOperationException("事务已结束，不能重复 DISCARD。");
        }

        await _connection.SendResultAsync(RespWriter.Encode("DISCARD"), cancellationToken);
        Volatile.Write(ref _finished, 1);
    }

    private async ValueTask TryDiscardAsync(CancellationToken cancellationToken)
    {
        try
        {
            await DiscardAsync(cancellationToken);
        }
        catch
        {
            await _connection.DisposeAsync();
        }
    }

    /// <summary>未提交则 DISCARD，随后归还独占连接</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (Volatile.Read(ref _finished) == 0)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await TryDiscardAsync(cts.Token);
        }

        await _pool.ReturnAsync(_connection);
    }
}