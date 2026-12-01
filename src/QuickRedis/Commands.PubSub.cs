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
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ArgumentNullException.ThrowIfNull(onMessage);
        RedisConnectionPool pool = await _router.ResolveAsync(true, SlotOf(channel), cancellationToken);
        RedisConnection connection = await pool.RentAsync(cancellationToken);
        var subscriber = new QuickRedisSubscriber(connection, pool, onMessage, null);
        try
        {
            await subscriber.SSubscribeAsync([channel], cancellationToken);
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
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>
    /// 查询频道订阅者数量（PUBSUB NUMSUB），返回 频道/数量 交替的扁平数组。
    /// </summary>
    public async ValueTask<RedisValue[]> PubSubNumSubAsync(IEnumerable<string> channels, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["PUBSUB", "NUMSUB", .. channels], string.Empty, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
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
                }
                else if (kind.Equals("pmessage", StringComparison.OrdinalIgnoreCase) && parts.Length >= 4 && _onPatternMessage is not null)
                {
                    _onPatternMessage(parts[1].AsValue().ToString(), parts[2].AsValue().ToString(), parts[3].AsValue());
                }

                // subscribe/unsubscribe/psubscribe/punsubscribe/ssubscribe/sunsubscribe 确认包无需处理。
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
            await _receiveLoop;
        }
        catch
        {
            // 循环内部已消化异常
        }

        await _connection.DisposeAsync();
        await _pool.ReturnAsync(_connection);
        _stop.Dispose();
    }
}