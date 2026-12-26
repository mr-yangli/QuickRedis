using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    /// <summary>
    /// 发布消息，返回收到消息的订阅者数量。
    /// </summary>
    public async ValueTask<long> PublishAsync(string channel, string message, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["PUBLISH", channel, message], channel, true, cancellationToken)).ToInt64();

    /// <summary>
    /// 创建专用订阅者（独立连接，不与命令池混用）。所有回复由单一接收循环读取，订阅/退订只写不读。
    /// </summary>
    public async ValueTask<QuickRedisSubscriber> SubscribeAsync(
        Action<string, RedisValue> onMessage,
        Action<string, string, RedisValue>? onPatternMessage = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(onMessage);
        ThrowIfDisposed();
        RedisConnectionPool pool = await _router.ResolveAsync(false, 0, cancellationToken);
        RedisConnection connection = await pool.RentAsync(cancellationToken);
        return new QuickRedisSubscriber(connection, pool, onMessage, onPatternMessage);
    }

    /// <summary>
    /// SSUBSCRIBE（Redis 7.0+ 分片频道）：直接返回已订阅该频道的订阅者。
    /// 分片频道的消息只由持有其槽的节点投递，所以订阅连接按频道名（含 hashtag 规则）定槽解析，
    /// 且**一个订阅连接只服务一个分片**——跨分片订阅请为每个分片各建一个订阅者，
    /// 否则这条连接收不到属于其它分片的消息（这是 Redis 自身的分片语义）。
    /// 走主节点：SPUBLISH 的消息一定落在槽所属的主上。
    /// </summary>
    public async ValueTask<QuickRedisSubscriber> ShardSubscribeAsync(
        string channel,
        Action<string, RedisValue> onMessage,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfDisposed();
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ArgumentNullException.ThrowIfNull(onMessage);
        // 只有集群按频道名定槽；其余拓扑不看槽位，省掉一次 UTF-8 编码 + CRC16。
        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(channel) : 0;
        RedisConnectionPool pool = await _router.ResolveAsync(true, slot, cancellationToken);
        RedisConnection connection = await pool.RentAsync(cancellationToken);
        var subscriber = new QuickRedisSubscriber(connection, pool, onMessage, null);
        try
        {
            await subscriber.SSubscribeAsync([channel], cancellationToken);
            // 等到确认再返回：Redis 低于 7.0 或不认这条命令时会回 -ERR，
            // 不等的调用方只会拿到一个看起来活着、永远收不到消息的订阅者。
            await subscriber.WaitForFirstReplyAsync(TimeSpan.FromSeconds(5), cancellationToken);
            return subscriber;
        }
        catch
        {
            await subscriber.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// 普通订阅的等价入口：建立订阅者并订阅给定频道，等到服务器确认后才返回。
    /// 与 <see cref="SubscribeAsync(Action{string,RedisValue},Action{string,string,RedisValue}?,CancellationToken)"/>
    /// 的区别只在于这里会把服务端的拒绝（ACL、订阅数上限、非法参数）当场抛出。
    /// </summary>
    public async ValueTask<QuickRedisSubscriber> SubscribeAndWaitAsync(
        IReadOnlyList<string> channels,
        Action<string, RedisValue> onMessage,
        Action<string, string, RedisValue>? onPatternMessage = null,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(onMessage);
        if (channels is null || channels.Count == 0)
        {
            throw new ArgumentException("至少要订阅一个频道", nameof(channels));
        }

        RedisConnectionPool pool = await _router.ResolveAsync(false, 0, cancellationToken);
        RedisConnection connection = await pool.RentAsync(cancellationToken);
        var subscriber = new QuickRedisSubscriber(connection, pool, onMessage, onPatternMessage);
        try
        {
            await subscriber.SubscribeAsync(channels, cancellationToken);
            await subscriber.WaitForFirstReplyAsync(TimeSpan.FromSeconds(5), cancellationToken);
            return subscriber;
        }
        catch
        {
            await subscriber.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// 列出当前活跃频道（PUBSUB CHANNELS）。
    /// </summary>
    public async ValueTask<RedisValue[]> PubSubChannelsAsync(string? pattern = null, CancellationToken cancellationToken = default)
    {
        string[] args = pattern is null ? ["PUBSUB", "CHANNELS"] : ["PUBSUB", "CHANNELS", pattern];
        RedisResult result = await ExecuteResultAsync(args, string.Empty, cancellationToken: cancellationToken);
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>
    /// 查询频道订阅者数量（PUBSUB NUMSUB），返回 频道/数量 交替的扁平数组。
    /// </summary>
    public async ValueTask<RedisValue[]> PubSubNumSubAsync(IEnumerable<string> channels, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["PUBSUB", "NUMSUB", .. channels], string.Empty, cancellationToken: cancellationToken);
        return QuickRedisClient.ToValues(result);
    }
}

/// <summary>
/// Redis 订阅者：独占一条连接，收到消息时回调。回调在接收循环线程上执行，不应抛出异常或长时间阻塞。
/// </summary>
public sealed class QuickRedisSubscriber : IAsyncDisposable
{
    private readonly RedisConnection _connection;
    private readonly RedisConnectionPool _pool;
    private readonly Action<string, RedisValue> _onMessage;
    private readonly Action<string, string, RedisValue>? _onPatternMessage;
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _receiveLoop;

    /// <summary>第一条订阅相关回复（确认或错误）的落地信号，供建立订阅者的一方等结果。</summary>
    private readonly TaskCompletionSource<bool> _firstReply = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private volatile string? _lastError;
    private int _disposed;
    private volatile bool _faulted;

    internal QuickRedisSubscriber(
        RedisConnection connection,
        RedisConnectionPool pool,
        Action<string, RedisValue> onMessage,
        Action<string, string, RedisValue>? onPatternMessage
    )
    {
        _connection = connection;
        _pool = pool;
        _onMessage = onMessage;
        _onPatternMessage = onPatternMessage;
        _receiveLoop = Task.Run(ReceiveLoopAsync);
    }

    /// <summary>创建专用订阅者（独占连接）</summary>
    public ValueTask SubscribeAsync(IReadOnlyList<string> channels, CancellationToken cancellationToken = default) =>
        SendSubscriptionAsync("SUBSCRIBE", channels, cancellationToken);

    /// <summary>UNSUBSCRIBE：退订频道</summary>
    public ValueTask UnsubscribeAsync(IReadOnlyList<string> channels, CancellationToken cancellationToken = default) =>
        SendSubscriptionAsync("UNSUBSCRIBE", channels, cancellationToken);

    /// <summary>PSUBSCRIBE：按模式订阅</summary>
    public ValueTask PSubscribeAsync(IReadOnlyList<string> patterns, CancellationToken cancellationToken = default) =>
        SendSubscriptionAsync("PSUBSCRIBE", patterns, cancellationToken);

    /// <summary>PUNSUBSCRIBE：退订模式</summary>
    public ValueTask PUnsubscribeAsync(IReadOnlyList<string> patterns, CancellationToken cancellationToken = default) =>
        SendSubscriptionAsync("PUNSUBSCRIBE", patterns, cancellationToken);

    /// <summary>
    /// SSUBSCRIBE：追加订阅分片频道（Redis 7.0+）。
    /// 订阅连接只服务一个节点，故这些频道必须落在同一分片（同槽），否则服务器不会把消息送到这条连接。
    /// </summary>
    public ValueTask SSubscribeAsync(IReadOnlyList<string> channels, CancellationToken cancellationToken = default) =>
        SendSubscriptionAsync("SSUBSCRIBE", channels, cancellationToken);

    /// <summary>SUNSUBSCRIBE：退订分片频道</summary>
    public ValueTask SUnsubscribeAsync(IReadOnlyList<string> channels, CancellationToken cancellationToken = default) =>
        SendSubscriptionAsync("SUNSUBSCRIBE", channels, cancellationToken);

    /// <summary>订阅类确认包的名字（含分片），用来判定"服务器已经接受这次订阅"。</summary>
    private static readonly HashSet<string> SubscriptionKinds = new(StringComparer.OrdinalIgnoreCase)
    {
        "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ssubscribe", "sunsubscribe",
    };

    /// <summary>
    /// 最近一次服务器在订阅流里回的错误消息（如 <c>ERR unknown command 'SSUBSCRIBE'</c>、<c>NOPERM ...</c>）。
    /// 一旦有值，<see cref="IsAlive"/> 即为 false：订阅没生效，不会再有消息投递。
    /// </summary>
    public string? LastError => _lastError;

    /// <summary>
    /// 等到服务器对第一条订阅命令给出确认或拒绝。建立订阅者的一方用它把"服务端根本不认识这条命令"
    /// 变成当场可见的异常，而不是一个静默空转的订阅者。
    /// </summary>
    internal async ValueTask WaitForFirstReplyAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        try
        {
            await _firstReply.Task.WaitAsync(timeout, cancellationToken);
        }
        catch (TimeoutException)
        {
            throw new RedisException($"订阅命令在 {timeout.TotalMilliseconds:F0} ms 内没有得到服务器确认（最后错误：{_lastError ?? "无"}）");
        }

        if (!_firstReply.Task.Result)
        {
            throw new RedisServerException(_lastError ?? "订阅被服务器拒绝");
        }
    }

    private async ValueTask SendSubscriptionAsync(string command, IReadOnlyList<string> targets, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _stop.Token);
        foreach (string target in targets)
        {
            await _connection.WriteCommandAsync(RespWriter.Encode(command, target), linked.Token);
        }
    }

    private async Task ReceiveLoopAsync()
    {
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                RedisResult result = await _connection.ReadPushAsync(_stop.Token);
                if (!result.IsArray)
                {
                    // 订阅被服务器拒绝时（低版本没有 SSUBSCRIBE、ACL 不给 -NOPERM、订阅数超限）回的是一条
                    // -ERR，不是数组。这里以前直接 continue，调用方于是拿到一个 IsAlive=True
                    // 却永远收不到消息的订阅者——最难查的那类故障，必须当场可见。
                    if (result.IsError)
                    {
                        _lastError = result.ErrorMessage;
                        _faulted = true;
                        _firstReply.TrySetResult(false);
                    }

                    continue;
                }

                RedisResult[] parts = result.AsArray();
                if (parts.Length == 0)
                {
                    continue;
                }

                string kind = parts[0].AsValue().ToString();
                // smessage 与 message 同形（频道, 载荷）：分片频道走 SSUBSCRIBE，投递格式一致，交给同一个回调。
                if ((kind.Equals("message", StringComparison.OrdinalIgnoreCase)
                        || kind.Equals("smessage", StringComparison.OrdinalIgnoreCase)) && parts.Length >= 3)
                {
                    _onMessage(parts[1].AsValue().ToString(), parts[2].AsValue());
                    _firstReply.TrySetResult(true);
                }
                else if (kind.Equals("pmessage", StringComparison.OrdinalIgnoreCase) && parts.Length >= 4 && _onPatternMessage is not null)
                {
                    _onPatternMessage(parts[1].AsValue().ToString(), parts[2].AsValue().ToString(), parts[3].AsValue());
                    _firstReply.TrySetResult(true);
                }
                else if (SubscriptionKinds.Contains(kind))
                {
                    // subscribe/unsubscribe/psubscribe/punsubscribe/ssubscribe/sunsubscribe 确认包本身无需处理，
                    // 但它是"订阅已在服务器上生效"的唯一凭据，要建立方等得到。
                    _firstReply.TrySetResult(true);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // 正常停止
        }
        catch
        {
            _faulted = true;
        }
    }

    /// <summary>
    /// 连接存活且接收循环未因异常退出。
    /// </summary>
    public bool IsAlive => !_faulted && !_stop.IsCancellationRequested && !_receiveLoop.IsCompleted;

    /// <summary>退订并归还独占订阅连接</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _stop.Cancel();
        try
        {
            // 回调可能长时间阻塞或底层流取消不生效：等待设上限，不能让释放永久挂起。
            await _receiveLoop.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch
        {
            // 循环内部已消化异常；超时也继续走连接关闭
        }

        await _connection.DisposeAsync();
        await _pool.ReturnAsync(_connection);
        if (_receiveLoop.IsCompleted)
        {
            _stop.Dispose();
        }
        else
        {
            _ = _receiveLoop.ContinueWith(
                static (_, state) => ((CancellationTokenSource)state!).Dispose(),
                _stop,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
        }
    }
}
