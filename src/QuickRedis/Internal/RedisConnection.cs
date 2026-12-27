using System.Buffers;
using System.Collections.Concurrent;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace QuickRedis.Internal;

/// <summary>
/// 单条 TCP 连接，两种模式：
/// 1) 多路复用（池内普通命令）：命令入 FIFO 队列 → 合并成一次写 → 单一读循环按序把回复交给等待者。
///    并发请求共享同一批连接，天然批处理，避免"每请求一次 round-trip"的吞吐上限；
/// 2) 独占（事务 / 订阅 / 阻塞命令）：信号量串行化，一问一答（阻塞读不能占住共享连接的应答队列）。
/// 取消不会破坏连接：被取消命令的回复仍由读循环按序消费。
/// </summary>
internal sealed class RedisConnection : IAsyncDisposable
{
    private readonly RedisEndPoint _endPoint;
    private readonly bool _multiplexed;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly object _enqueueLock = new();
    private readonly ConcurrentQueue<PendingCommand> _pending = [];
    private readonly Queue<WriteSegment> _unsent = new();
    // DrainAndWrite 的段落快照复用缓冲：写门保证同一时刻只有一个写者，数组天然独占；
    // 槽位在写完后统一清掉，不能让 scratch 攥着已归还 ArrayPool 的缓冲引用。
    private WriteSegment[] _drainScratch = [];
    // 共享写缓冲：多路复用路径的命令在入队锁内直接编码进这块缓冲（同 SE.Redis 模型），
    // 缓冲段落化后一次写出——消除每命令 byte[] 与写循环合并拷贝。
    private byte[]? _accumBuffer;
    private int _accumLength;
    private const int AccumBufferMinBytes = 16 * 1024;
    private const int LargeCommandBytes = 32 * 1024;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly SemaphoreSlim _wake = new(0);
    private readonly CancellationTokenSource _loopCts = new();
    private TcpClient? _client;
    private Stream? _stream;
    private RespReader? _reader;
    private Task? _readerLoop;
    private Task? _writerLoop;
    private Task? _watchdogLoop;
    private int _watchdogParked;
    // 每次长睡最多 Release 一次（由 _watchdogWakeRequested 闩住），等待超时/取消时在 _enqueueLock 内排空残留许可，
    // 避免空闲突发积累出多余计数、让下一次长睡被旧信号反复提前叫醒。
    private readonly SemaphoreSlim _watchdogWake = new(0, 1);
    private int _watchdogWakeRequested;
    private int _flushRequested;
    private int _burstScore;
    private Exception? _fault;
    private int _disposed;
    private long _lastUsedTicks = Environment.TickCount64;

    public RedisConnection(RedisEndPoint endPoint, bool multiplexed = false)
    {
        _endPoint = endPoint;
        _multiplexed = multiplexed;
    }

    // TcpClient.Connected 只反映最近一次 IO 的缓存状态；必须叠加 disposed/故障标记，
    // 否则已释放的连接会被归还池并再次租出。
    public bool IsConnected => Volatile.Read(ref _disposed) == 0 && _fault is null && _client?.Connected == true;

    public bool IsFaulted => Volatile.Read(ref _disposed) != 0 || _fault is not null;

    /// <summary>
    /// 在途命令数（多路复用调度用）。
    /// </summary>
    private int _pendingCount;

    public int PendingCount => Volatile.Read(ref _pendingCount);

    /// <summary>最近一次使用时刻（TickCount64），空闲连接逐出用。</summary>
    internal long LastUsedTicks => Volatile.Read(ref _lastUsedTicks);

    /// <summary>标记最近使用（Pick 预留/实际收发时调用，封堵"刚被选中即被清扫"的竞态）。</summary>
    internal void Touch() => Volatile.Write(ref _lastUsedTicks, Environment.TickCount64);

    public async ValueTask ConnectAsync(CancellationToken cancellationToken = default)
    {
        var client = new TcpClient();
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (_endPoint.ConnectTimeoutMs > 0)
        {
            timeoutCts.CancelAfter(_endPoint.ConnectTimeoutMs);
        }

        try
        {
            await client.ConnectAsync(_endPoint.Host, _endPoint.Port, timeoutCts.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            client.Dispose();
            throw new TimeoutException($"连接 {_endPoint.HostAndPort} 超时（{_endPoint.ConnectTimeoutMs}ms）");
        }
        catch
        {
            client.Dispose();
            throw;
        }

        client.NoDelay = true;
        EnableKeepAlive(client);
        if (_endPoint.ReceiveTimeoutMs > 0)
        {
            client.ReceiveTimeout = _endPoint.ReceiveTimeoutMs;
            client.SendTimeout = _endPoint.ReceiveTimeoutMs;
        }

        Stream? stream = null;
        try
        {
            stream = client.GetStream();
            if (_endPoint.Ssl)
            {
                var ssl = new SslStream(stream, leaveInnerStreamOpen: false);
                await ssl.AuthenticateAsClientAsync(
                    new SslClientAuthenticationOptions { TargetHost = _endPoint.Host },
                    timeoutCts.Token
                );
                stream = ssl;
            }

            _client = client;
            _stream = stream;
            _reader = new RespReader(stream);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            await DisposeFailedConnectAsync(stream, client);
            throw new TimeoutException($"连接 {_endPoint.HostAndPort} 超时（{_endPoint.ConnectTimeoutMs}ms）");
        }
        catch
        {
            await DisposeFailedConnectAsync(stream, client);
            throw;
        }

        // 握手命令的应答读走异步流，socket 的 ReceiveTimeout 对它无效：服务端接受 TCP
        // 却不回包时必须自己封顶，否则建连永远挂起并一直占住池的创建权（_createGate）。
        int handshakeTimeoutMs = _endPoint.ReceiveTimeoutMs > 0
            ? _endPoint.ReceiveTimeoutMs
            : _endPoint.ConnectTimeoutMs;
        using var handshakeCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (handshakeTimeoutMs > 0)
        {
            handshakeCts.CancelAfter(handshakeTimeoutMs);
        }

        try
        {
            if (!string.IsNullOrEmpty(_endPoint.Password))
            {
                string[] authArgs = string.IsNullOrEmpty(_endPoint.User)
                    ? ["AUTH", _endPoint.Password]
                    : ["AUTH", _endPoint.User, _endPoint.Password];
                await SendCoreAsync(RespWriter.Encode(authArgs), handshakeCts.Token);
            }

            if (_endPoint.Database != 0)
            {
                await SendCoreAsync(RespWriter.Encode("SELECT", _endPoint.Database.ToString()), handshakeCts.Token);
            }

            // 池级连接名：每条新连接自己命名，调用方无需（也无法）靠 CLIENT SETNAME 去追某一条池化连接
            if (!string.IsNullOrEmpty(_endPoint.ClientName))
            {
                await SendCoreAsync(RespWriter.Encode("CLIENT", "SETNAME", _endPoint.ClientName), handshakeCts.Token);
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            await DisposeFailedConnectAsync(stream, client);
            throw new TimeoutException($"连接 {_endPoint.HostAndPort} 握手超时（{handshakeTimeoutMs}ms）");
        }
        catch
        {
            await DisposeFailedConnectAsync(stream, client);
            throw;
        }

        if (_multiplexed)
        {
            _writerLoop = Task.Run(WriteLoopAsync);
            _readerLoop = Task.Run(ReadLoopAsync);
            if (_endPoint.ReceiveTimeoutMs > 0)
            {
                _watchdogLoop = Task.Run(WatchdogLoopAsync);
            }
        }
    }

    private async ValueTask DisposeFailedConnectAsync(Stream? stream, TcpClient client)
    {
        _client = null;
        _stream = null;
        _reader = null;
        if (stream is not null)
        {
            try
            {
                await stream.DisposeAsync();
            }
            catch
            {
                // 已失联的传输释放失败不影响原始错误上抛
            }
        }

        client.Dispose();
    }

    private static void EnableKeepAlive(TcpClient client)
    {
        try
        {
            client.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
            client.Client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 30);
            client.Client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 10);
            client.Client.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, 3);
        }
        catch (Exception ex) when (ex is SocketException or PlatformNotSupportedException or NotSupportedException)
        {
            // 平台不支持细粒度保活参数时保留基础设置结果
        }
    }

    public void ConnectSync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var client = new TcpClient();
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (_endPoint.ConnectTimeoutMs > 0)
        {
            timeoutCts.CancelAfter(_endPoint.ConnectTimeoutMs);
        }

        SslStream? ssl = null;
        try
        {
            client.ConnectAsync(_endPoint.Host, _endPoint.Port, timeoutCts.Token)
                .AsTask()
                .GetAwaiter()
                .GetResult();

            client.NoDelay = true;
            EnableKeepAlive(client);
            if (_endPoint.ReceiveTimeoutMs > 0)
            {
                client.ReceiveTimeout = _endPoint.ReceiveTimeoutMs;
                client.SendTimeout = _endPoint.ReceiveTimeoutMs;
            }

            Stream stream = client.GetStream();
            if (_endPoint.Ssl)
            {
                ssl = new SslStream(stream, leaveInnerStreamOpen: false);
                ssl.AuthenticateAsClientAsync(
                    new SslClientAuthenticationOptions { TargetHost = _endPoint.Host },
                    timeoutCts.Token
                ).GetAwaiter().GetResult();
                stream = ssl;
            }

            _client = client;
            _stream = stream;
            _reader = new RespReader(stream);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            ssl?.Dispose();
            client.Dispose();
            throw new TimeoutException($"连接 {_endPoint.HostAndPort} 超时（{_endPoint.ConnectTimeoutMs}ms）");
        }
        catch
        {
            ssl?.Dispose();
            client.Dispose();
            throw;
        }

        if (!string.IsNullOrEmpty(_endPoint.Password))
        {
            string[] authArgs = string.IsNullOrEmpty(_endPoint.User)
                ? ["AUTH", _endPoint.Password]
                : ["AUTH", _endPoint.User, _endPoint.Password];
            SendCoreSync(RespWriter.Encode(authArgs), cancellationToken);
        }

        if (_endPoint.Database != 0)
        {
            SendCoreSync(RespWriter.Encode("SELECT", _endPoint.Database.ToString()), cancellationToken);
        }

        if (!string.IsNullOrEmpty(_endPoint.ClientName))
        {
            SendCoreSync(RespWriter.Encode("CLIENT", "SETNAME", _endPoint.ClientName), cancellationToken);
        }
    }

    // ---- 多路复用路径 ----------------------------------------------------------------

    /// <summary>
    /// 待写出的缓冲段。Pooled 段来自连接的共享写缓冲（写完归还池），非 Pooled 段是一次性精确缓冲；
    /// 每块缓冲同一时刻至多对应一个段，归还无需引用计数。
    /// </summary>
    private readonly struct WriteSegment(byte[] buffer, int length, bool pooled)
    {
        public readonly byte[] Buffer = buffer;
        public readonly int Length = length;
        public readonly bool Pooled = pooled;
    }

    public ValueTask<RedisResult> SendMultiplexedAsync(string[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitAsync(pending, inline, cancellationToken);
    }

    public ValueTask<RedisResult> SendMultiplexedAsync(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitAsync(pending, inline, cancellationToken);
    }

    public ValueTask<RedisResult> SendMultiplexedAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = Enqueue(command);
        return SendAndAwaitAsync(pending, inline, cancellationToken);
    }

    private ValueTask<RedisResult> SendAndAwaitAsync(
        PendingCommand pending,
        bool inline,
        CancellationToken cancellationToken
    )
    {
        // 不让调用方等 socket 写完：它要的是回复（由读循环交付），等写完只会多挂两层会挂起的异步状态机。
        // 线上顺序的保证不是 _writeGate（门只保证"同一时刻一个写者"，不保证两个写者的先后），
        // 而是 FlushAccumulatedLocked/取段都在 _enqueueLock 内完成，因此段落顺序恒等于 _pending 顺序；
        // 门只是防止两个写者同时进 socket。写失败仍由 FailAll 归到所有在途命令，本条命令拿到同一个错误。
        // 实测（同机 BDN，40 迭代，未被触碰的同步行作对照）：GetAsync 50.59 µs/1116 B → 45.42 µs/1016 B，
        // PingAsync −10%/−9%，32 并发 −2.3%/−10%；对照组 SyncGet/SyncSet 只漂 1–3%。
        TryDrainInline(inline);
        return pending.WaitAsync(cancellationToken);
    }

    public ValueTask<RedisValue> SendMultiplexedValueAsync(string[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitValueAsync(pending, inline, cancellationToken);
    }

    public ValueTask<RedisValue> SendMultiplexedValueAsync(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitValueAsync(pending, inline, cancellationToken);
    }

    public ValueTask<long> SendMultiplexedInt64Async(string[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitInt64Async(pending, inline, cancellationToken);
    }

    public ValueTask<long> SendMultiplexedInt64Async(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitInt64Async(pending, inline, cancellationToken);
    }

    public ValueTask<bool> SendMultiplexedBooleanAsync(string[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitBooleanAsync(pending, inline, cancellationToken);
    }

    public ValueTask<bool> SendMultiplexedBooleanAsync(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = EnqueueEncoded(arguments);
        return SendAndAwaitBooleanAsync(pending, inline, cancellationToken);
    }

    private ValueTask<long> SendAndAwaitInt64Async(PendingCommand pending, bool inline, CancellationToken cancellationToken)
    {
        TryDrainInline(inline);
        return pending.WaitInt64Async(cancellationToken);
    }

    private ValueTask<bool> SendAndAwaitBooleanAsync(PendingCommand pending, bool inline, CancellationToken cancellationToken)
    {
        TryDrainInline(inline);
        return pending.WaitBooleanAsync(cancellationToken);
    }

    private ValueTask<RedisValue> SendAndAwaitValueAsync(
        PendingCommand pending,
        bool inline,
        CancellationToken cancellationToken
    )
    {
        TryDrainInline(inline);
        return pending.WaitValueAsync(cancellationToken);
    }

    /// <summary>空闲时由调用方抢到写门直接刷出，不 await 写完成（回复由读循环按序交付）。</summary>
    private bool TryDrainInline(bool inline)
    {
        if (!inline || !_writeGate.Wait(0))
        {
            SignalFlush();
            return false;
        }

        _ = DrainInlineFireAndForgetAsync();
        return true;
    }

    private async ValueTask DrainInlineFireAndForgetAsync()
    {
        try
        {
            await DrainAndWriteAsync();
        }
        catch (Exception ex)
        {
            FailAll(ex);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    public async ValueTask<RedisResult[]> SendBatchMultiplexedAsync(
        IReadOnlyList<byte[]> commands,
        CancellationToken cancellationToken = default
    )
    {
        if (commands.Count == 0)
        {
            return [];
        }

        Touch();
        var pendings = new PendingCommand[commands.Count];
        bool inline;
        lock (_enqueueLock)
        {
            ThrowIfFaulted();
            bool idle = PendingCount == 0;
            UpdateBurstScore(idle);
            inline = idle;
            // 批量段直写 _unsent：先冲刷 accum，保住与 _pending 一致的线上序。
            FlushAccumulatedLocked();
            for (int i = 0; i < commands.Count; i++)
            {
                var pending = PendingCommand.Lease();
                pendings[i] = pending;
                _pending.Enqueue(pending);
                Interlocked.Increment(ref _pendingCount);
                _unsent.Enqueue(new WriteSegment(commands[i], commands[i].Length, pooled: false));
            }

            NudgeWatchdog();
        }

        await TryInlineFlushAsync(inline);
        return await AwaitBatchAsync(pendings, cancellationToken);
    }

    private static async ValueTask<RedisResult[]> AwaitBatchAsync(PendingCommand[] pendings, CancellationToken cancellationToken)
    {
        var results = new RedisResult[pendings.Length];
        for (int i = 0; i < pendings.Length; i++)
        {
            results[i] = await pendings[i].WaitAsync(cancellationToken);
        }

        return results;
    }

    private (PendingCommand Pending, bool Inline) Enqueue(byte[] command)
    {
        PendingCommand pending;
        bool inline;
        lock (_enqueueLock)
        {
            ThrowIfFaulted();
            Touch();
            bool idle = PendingCount == 0;
            UpdateBurstScore(idle);
            // 空闲且近期无积压：调用方直写（单发延迟关键路径，无写循环唤醒）；
            // 并发在途或突发余温未退：交给写循环合并，避免每批首条命令单独写一次。
            inline = idle && _burstScore == 0;
            pending = PendingCommand.Lease();
            _pending.Enqueue(pending);
            Interlocked.Increment(ref _pendingCount);
            NudgeWatchdog();
            try
            {
                // byte[] 路径（同步回退）绕过 accum：先冲刷，保住与 _pending 一致的线上序。
                FlushAccumulatedLocked();
                _unsent.Enqueue(new WriteSegment(command, command.Length, pooled: false));
            }
            catch (Exception ex)
            {
                // 同 EnqueueEncoded：入队后失败会留下永不上网的孤儿命令，只能判死整条连接。
                FailAll(ex);
                throw;
            }
        }

        return (pending, inline);
    }

    // string / RedisValueInput 参数：在入队锁内直接编码进共享写缓冲，段满或换段时才段落化。
    private (PendingCommand Pending, bool Inline) EnqueueEncoded(string[] arguments)
    {
        // Measure 必须在入队之前算：它对 null 元素抛 ArgumentNullException，
        // 而 _pending 里只要留下一条没有字节上网的孤儿，之后每条回复都会整体错位一格配给它
        // （调用方拿到别人的结果，最后一条永远等）。参数错误属于调用方，不该顺带打死连接。
        int needed = RespWriter.Measure(arguments);
        PendingCommand pending;
        bool inline;
        lock (_enqueueLock)
        {
            ThrowIfFaulted();
            Touch();
            bool idle = PendingCount == 0;
            UpdateBurstScore(idle);
            inline = idle && _burstScore == 0;
            pending = PendingCommand.Lease();
            _pending.Enqueue(pending);
            Interlocked.Increment(ref _pendingCount);
            NudgeWatchdog();
            try
            {
                if (needed > LargeCommandBytes)
                {
                    // 大命令（如大 value 写入）：一次性精确缓冲单独成段，避免在锁内做长拷贝。
                    // 必须先冲刷 accum：one-off 段直写 _unsent，若 accum 尚有先入队命令未段落化，
                    // 线上字节序会乱于 _pending 序（回复错位配对）。
                    FlushAccumulatedLocked();
                    byte[] oneOff = RespWriter.Encode(arguments);
                    _unsent.Enqueue(new WriteSegment(oneOff, oneOff.Length, pooled: false));
                    return (pending, inline);
                }

                EnsureAccumCapacityLocked(needed);
                _accumLength += RespWriter.EncodeInto(_accumBuffer.AsSpan(_accumLength), arguments);
            }
            catch (Exception ex)
            {
                FailAll(ex);
                throw;
            }
        }

        return (pending, inline);
    }

    private (PendingCommand Pending, bool Inline) EnqueueEncoded(RedisValueInput[] arguments)
    {
        int needed = RespWriter.MeasureInputs(arguments);
        PendingCommand pending;
        bool inline;
        lock (_enqueueLock)
        {
            ThrowIfFaulted();
            Touch();
            bool idle = PendingCount == 0;
            UpdateBurstScore(idle);
            inline = idle && _burstScore == 0;
            pending = PendingCommand.Lease();
            _pending.Enqueue(pending);
            Interlocked.Increment(ref _pendingCount);
            NudgeWatchdog();
            try
            {
                // 同上：入队之后只剩分配可能失败（OOM），一旦失败同样必须判死连接而不是留下孤儿。
                if (needed > LargeCommandBytes)
                {
                    // 同上：直写 _unsent 前先冲刷 accum，保住线上字节序与 _pending 序一致。
                    FlushAccumulatedLocked();
                    byte[] oneOff = RespWriter.EncodeInputs(arguments);
                    _unsent.Enqueue(new WriteSegment(oneOff, oneOff.Length, pooled: false));
                    return (pending, inline);
                }

                EnsureAccumCapacityLocked(needed);
                _accumLength += RespWriter.EncodeInputsInto(_accumBuffer.AsSpan(_accumLength), arguments);
            }
            catch (Exception ex)
            {
                FailAll(ex);
                throw;
            }
        }

        return (pending, inline);
    }

    /// <summary>确保累积缓冲能容纳 needed 字节；装不下则先段落化当前缓冲并换取（或扩容）新缓冲。</summary>
    private void EnsureAccumCapacityLocked(int needed)
    {
        if (_accumBuffer is not null && _accumBuffer.Length - _accumLength >= needed)
        {
            return;
        }

        FlushAccumulatedLocked();
        _accumBuffer = ArrayPool<byte>.Shared.Rent(Math.Max(AccumBufferMinBytes, needed));
        _accumLength = 0;
    }

    /// <summary>把累积缓冲整体段落化入队（缓冲随段移交，写出后归还池）。</summary>
    private void FlushAccumulatedLocked()
    {
        if (_accumLength > 0 && _accumBuffer is not null)
        {
            _unsent.Enqueue(new WriteSegment(_accumBuffer, _accumLength, pooled: true));
            _accumBuffer = null;
            _accumLength = 0;
        }
    }

    /// <summary>故障清退：未发送段与累积缓冲全部归还（段中的在途命令已由 FailAll 统一置错）。</summary>
    private void ReturnUnsentBuffersLocked()
    {
        while (_unsent.TryDequeue(out WriteSegment segment))
        {
            if (segment.Pooled)
            {
                ArrayPool<byte>.Shared.Return(segment.Buffer);
            }
        }

        if (_accumBuffer is not null)
        {
            ArrayPool<byte>.Shared.Return(_accumBuffer);
            _accumBuffer = null;
        }

        _accumLength = 0;
    }

    // 突发感知：有并发在途则累积，连续空闲则衰减；衰减到 0 后恢复"空闲直写"。
    private void UpdateBurstScore(bool idle)
    {
        _burstScore = idle
            ? Math.Max(0, _burstScore - 1)
            : Math.Min(16, _burstScore + 4);
    }

    /// <summary>
    /// 在途为空且无突发余温时由调用方直接写（单发/空闲管道省一次唤醒调度）；
    /// 否则交给写循环合并处理，避免逐个调用方各写一次。
    /// </summary>
    private async ValueTask TryInlineFlushAsync(bool inline)
    {
        if (!inline || !_writeGate.Wait(0))
        {
            SignalFlush();
            return;
        }

        try
        {
            await DrainAndWriteAsync();
        }
        catch (Exception ex)
        {
            FailAll(ex);
            throw;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    private async ValueTask DrainAndWriteAsync()
    {
        WriteSegment[] segments;
        int count;
        lock (_enqueueLock)
        {
            FlushAccumulatedLocked();
            count = _unsent.Count;
            if (count == 0)
            {
                return;
            }

            segments = _drainScratch;
            if (segments.Length < count)
            {
                segments = new WriteSegment[Math.Max(count, segments.Length == 0 ? 16 : segments.Length * 2)];
                _drainScratch = segments;
            }

            int index = 0;
            while (_unsent.TryDequeue(out WriteSegment segment))
            {
                segments[index++] = segment;
            }
        }

        // next = 下一个"缓冲区归还责任仍在外层"的段号：进入内层 try 即交给内层 finally 负责，
        // 中途抛异常时外层只归还尚未触及的段——已出队的段不在 _unsent 里，FailAll 收不到它们。
        int next = 0;
        try
        {
            while (next < count)
            {
                int index = next;
                WriteSegment segment = segments[index];
                next++;
                try
                {
                    if (_stream is null)
                    {
                        throw new InvalidOperationException("连接尚未建立");
                    }

                    await _stream.WriteAsync(segment.Buffer.AsMemory(0, segment.Length), _loopCts.Token);
                }
                finally
                {
                    // 写完成（或失败——故障连接的缓冲本就不可复用）即归还。
                    if (segment.Pooled)
                    {
                        ArrayPool<byte>.Shared.Return(segment.Buffer);
                    }
                }
            }
        }
        finally
        {
            for (int i = next; i < count; i++)
            {
                if (segments[i].Pooled)
                {
                    ArrayPool<byte>.Shared.Return(segments[i].Buffer);
                }
            }

            Array.Clear(segments, 0, count);
        }
    }

    private void SignalFlush()
    {
        // 0→1 才唤醒写循环：写循环会在一次唤醒里把当时积压的全部命令合并写出。
        if (Interlocked.Exchange(ref _flushRequested, 1) == 0)
        {
            _wake.Release();
        }
    }

    /// <summary>
    /// 多路复用连接的命令超时看门狗：最早入队的命令等待超过 receiveTimeout 就判死整条连接，
    /// 避免半开连接（无 FIN/RST）或服务端不回包时读循环永久阻塞、连接仍被判为健康继续分发。
    /// </summary>
    private async Task WatchdogLoopAsync()
    {
        int timeoutMs = _endPoint.ReceiveTimeoutMs;
        int intervalMs = Math.Clamp(timeoutMs / 4, 10, 1000);
        try
        {
            while (!_loopCts.IsCancellationRequested)
            {
                if (!_pending.TryPeek(out _))
                {
                    // 空闲：长睡，而不是每个巡检间隔都醒一次（原来到点就空转，连接一多就是成片的无谓唤醒）。
                    // 与入队方共用 _enqueueLock 发布 parked 状态：入队方看到 parked 会叫醒它，超时判定不会被拖到长睡结束。
                    lock (_enqueueLock)
                    {
                        if (_pending.TryPeek(out _))
                        {
                            continue;
                        }

                        Volatile.Write(ref _watchdogWakeRequested, 0);
                        Volatile.Write(ref _watchdogParked, 1);
                    }

                    try
                    {
                        await _watchdogWake.WaitAsync(IdleParkMs, _loopCts.Token).ConfigureAwait(false);
                    }
                    finally
                    {
                        lock (_enqueueLock)
                        {
                            Volatile.Write(ref _watchdogParked, 0);
                            Volatile.Write(ref _watchdogWakeRequested, 0);
                            try
                            {
                                // 入队方恰好在 WaitAsync 超时后 Release 时，许可会 residual 下来：趁持锁排空，
                                // 否则下一次长睡会被这枚旧许可立刻叫醒（下一轮还会空转）。
                                while (_watchdogWake.Wait(0))
                                {
                                }
                            }
                            catch (ObjectDisposedException)
                            {
                                // 同步释放路径已 Dispose 信号量，看门狗随之退出。
                            }
                        }
                    }

                    continue;
                }

                await Task.Delay(intervalMs, _loopCts.Token).ConfigureAwait(false);

                // 队头必须醒来之后再看：睡前的那条可能已在睡眠期间正常完成，拿它算"已等多久"会误判超时。
                if (!_pending.TryPeek(out PendingCommand? oldest))
                {
                    continue;
                }

                long waited = Environment.TickCount64 - oldest.EnqueuedAtTicks;
                if (waited < timeoutMs)
                {
                    continue;
                }

                FailAll(new TimeoutException($"Redis 命令响应超时（{timeoutMs}ms）：{_endPoint.HostAndPort}"));
                _loopCts.Cancel();
                return;
            }
        }
        catch (OperationCanceledException) when (_loopCts.IsCancellationRequested)
        {
            // 正常停止
        }
        catch (ObjectDisposedException)
        {
            // 同步释放路径已 Dispose CTS
        }
        finally
        {
            Volatile.Write(ref _watchdogParked, 0);
        }
    }

    // 空闲时看门狗的长睡时长；有命令在等时仍按上面的巡检间隔醒。
    private const int IdleParkMs = 30_000;

    /// <summary>
    /// 看门狗长睡期间来了新命令：叫醒它回到正常巡检。
    /// 调用方必须持有 <see cref="_enqueueLock"/>（与看门狗发布 parked 状态互斥）。
    /// </summary>
    private void NudgeWatchdog()
    {
        if (Volatile.Read(ref _watchdogParked) == 0 || Volatile.Read(ref _watchdogWakeRequested) != 0)
        {
            return;
        }

        Volatile.Write(ref _watchdogWakeRequested, 1);
        try
        {
            _watchdogWake.Release();
        }
        catch (ObjectDisposedException)
        {
            // 释放路径已把信号量 Dispose 掉：看门狗也已随取消退出，不需要再叫醒。
            // 这里必须吞掉而不能让异常穿透 Enqueue*：调用发生在 _pending 入队之后，
            // 抛出去会留下一条永不上网的孤儿命令并跳过 FailAll。
            Volatile.Write(ref _watchdogWakeRequested, 0);
        }
    }

    private void ThrowIfFaulted()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new ObjectDisposedException(nameof(RedisConnection));
        }

        if (_fault is not null)
        {
            throw new EndOfStreamException("Redis 连接已失效", _fault);
        }
    }

    /// <summary>
    /// 写循环：唤醒一次，把当时积压的所有未发送命令合并成一次写。
    /// 并发调用方只入队不刷写，命令自然批量化（这是多路复用吞吐的关键）。
    /// </summary>
    private async Task WriteLoopAsync()
    {
        try
        {
            while (!_loopCts.IsCancellationRequested)
            {
                if (!SpinWaitForSignal())
                {
                    await _wake.WaitAsync(_loopCts.Token);
                }

                Interlocked.Exchange(ref _flushRequested, 0);
                if (!_writeGate.Wait(0, _loopCts.Token))
                {
                    await _writeGate.WaitAsync(_loopCts.Token);
                }
                try
                {
                    while (true)
                    {
                        bool any;
                        lock (_enqueueLock)
                        {
                            // 必须先冲刷累积缓冲再判空：入队编码进 accum 时 _unsent 仍为空，
                            // 若先判空会漏掉刚入队的命令，且其 flush 信号已被本轮消费（永久 stall）。
                            FlushAccumulatedLocked();
                            any = _unsent.Count > 0;
                        }

                        if (!any)
                        {
                            break;
                        }

                        await DrainAndWriteAsync();
                    }
                }
                finally
                {
                    _writeGate.Release();
                }
            }
        }
        catch (OperationCanceledException) when (_loopCts.IsCancellationRequested)
        {
            // 正常停止
        }
        catch (Exception ex)
        {
            FailAll(ex);
        }
    }

    private bool SpinWaitForSignal()
    {
        // 持续负载下短暂自旋探测新命令，避免每批一次线程池唤醒；很快让出，空闲时不烧 CPU。
        for (int i = 0; i < 48 && !_loopCts.IsCancellationRequested; i++)
        {
            if (Volatile.Read(ref _flushRequested) == 1)
            {
                return true;
            }

            if (i < 24)
            {
                Thread.SpinWait(8);
            }
            else
            {
                Thread.Yield();
            }
        }

        return Volatile.Read(ref _flushRequested) == 1;
    }

    private async Task ReadLoopAsync()
    {
        try
        {
            while (!_loopCts.IsCancellationRequested)
            {
                RedisResult result = await _reader!.ReadAsync(_loopCts.Token);
                if (!_pending.TryDequeue(out PendingCommand? pending))
                {
                    throw new InvalidDataException("Redis 回复与在途命令不匹配");
                }

                Interlocked.Decrement(ref _pendingCount);
                if (result.IsError)
                {
                    pending.TrySetException(new RedisServerException(result.ErrorMessage!));
                }
                else
                {
                    pending.TrySetResult(result);
                }
            }
        }
        catch (OperationCanceledException) when (_loopCts.IsCancellationRequested)
        {
            FailAll(new ObjectDisposedException(nameof(RedisConnection)));
        }
        catch (Exception ex)
        {
            FailAll(ex);
        }
    }

    private void FailAll(Exception exception)
    {
        _fault ??= exception;

        // 必须在 _enqueueLock 内重新排空 _pending：入队方是在同一把锁里先
        // ThrowIfFaulted 再 Enqueue 的。若只在锁外排空，一条刚通过故障检查、
        // 尚未入队的命令会在排空之后才进入队列，之后再也没有读者/写者完成它，
        // 调用方将永久等待。锁内排空保证“通过检查的入队”要么已经入队并被取走，
        // 要么之后看到 _fault 直接失败。
        List<PendingCommand> failed = [];
        lock (_enqueueLock)
        {
            while (_pending.TryDequeue(out PendingCommand? pending))
            {
                Interlocked.Decrement(ref _pendingCount);
                failed.Add(pending);
            }

            ReturnUnsentBuffersLocked();
        }

        // 完成动作放到锁外，避免用户续体在持锁时同步执行。
        foreach (PendingCommand pending in failed)
        {
            pending.TrySetException(exception);
        }
    }

    // ---- 独占路径 --------------------------------------------------------------------

    public RedisResult SendResultSync(byte[] command, CancellationToken cancellationToken = default, bool blocking = false) =>
        SendResultSync(command.AsSpan(), cancellationToken, blocking);

    /// <summary>
    /// span 版：同步命令在栈上编码后直接写出，不需要为发送再分配一块 byte[]。
    /// </summary>
    public RedisResult SendResultSync(ReadOnlySpan<byte> command, CancellationToken cancellationToken = default, bool blocking = false)
    {
        Touch();
        _gate.Wait(cancellationToken);
        // 阻塞命令（BLPOP/BZPOPMIN/XREAD BLOCK 等）由服务器决定何时回复，
        // socket 级 ReceiveTimeout 会把合法的长阻塞误判为超时；独占连接期间临时放开，读完恢复。
        bool restoreTimeout = blocking && _client is not null && _client.ReceiveTimeout > 0;
        int savedTimeout = restoreTimeout ? _client!.ReceiveTimeout : 0;
        if (restoreTimeout)
        {
            _client!.ReceiveTimeout = Timeout.Infinite;
        }

        // 阻塞期间 socket 读超时已放开，同步 Read 阻塞时不会响应取消令牌；
        // 只能注册回调关闭底层传输来打断阻塞读（连接随后判死，不再回池）。
        CancellationTokenRegistration abortRegistration = default;
        if (blocking && cancellationToken.CanBeCanceled)
        {
            abortRegistration = cancellationToken.Register(
                static state => ((RedisConnection)state!).AbortTransport(),
                this
            );
        }

        try
        {
            WriteSync(command, cancellationToken);
            RedisResult result = _reader!.ReadSync(cancellationToken);
            return result.IsError ? throw new RedisServerException(result.ErrorMessage!) : result;
        }
        catch (Exception ex) when (ex is not RedisServerException)
        {
            // 写一半或读一半就失败时，这条连接的字节流可能已经错帧：必须判死，
            // 否则 IsConnected 仍是 true（socket 还开着），ReturnSync 会把它当成健康连接放回空闲池，
            // 下一位借用者拿到的是从中间开始的回复。
            // RedisServerException 不在此列——那是一条完整读完的错误回复，流仍然对齐。
            FailAll(ex);
            if (cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException("Redis 阻塞命令已取消", ex, cancellationToken);
            }

            throw;
        }
        finally
        {
            abortRegistration.Dispose();
            if (restoreTimeout)
            {
                try
                {
                    _client!.ReceiveTimeout = savedTimeout;
                }
                catch
                {
                    // 取消打断或故障已释放底层传输（TcpClient 释放后其属性设置会抛空引用/释放异常）
                }
            }

            _gate.Release();
        }
    }

    private void AbortTransport()
    {
        FailAll(new OperationCanceledException("Redis 阻塞命令已取消"));
        try
        {
            _stream?.Dispose();
        }
        catch
        {
            // 关闭传输只为唤醒阻塞读
        }

        try
        {
            _client?.Dispose();
        }
        catch
        {
            // 同上
        }
    }

    /// <summary>
    /// 强制中断在途操作（池释放时对已租出的独占连接调用）：只判死并关闭传输以唤醒阻塞读写，
    /// 信号量等托管资源留给持有方归还连接时随 Dispose 收尾，避免并发释放把正在退出的路径打成释放异常。
    /// </summary>
    internal void Abort()
    {
        try
        {
            _loopCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // 并发释放路径已收尾
        }

        FailAll(new ObjectDisposedException(nameof(RedisConnection)));
        try
        {
            _stream?.Dispose();
        }
        catch
        {
            // 关闭传输只为唤醒阻塞读写
        }

        try
        {
            _client?.Dispose();
        }
        catch
        {
            // 同上
        }
    }

    public async ValueTask<RedisResult> SendResultAsync(byte[] command, CancellationToken cancellationToken = default, bool blocking = false)
    {
        Touch();
        await AcquireGateAsync(cancellationToken);
        try
        {
            await WriteAsync(command, cancellationToken);
            RedisResult result = await ReadExclusiveAsync(blocking, cancellationToken);
            return result.IsError ? throw new RedisServerException(result.ErrorMessage!) : result;
        }
        catch (Exception ex) when (ex is not RedisServerException)
        {
            // 同同步面：流可能错帧，判死后才允许出池。
            FailAll(ex);
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 独占连接的应答读取：非阻塞操作套一层 receiveTimeout（异步流不认 socket.ReceiveTimeout），
    /// 阻塞命令不套（由服务器端阻塞时长决定）。超时按传输失败处理，由调用方判死连接。
    /// </summary>
    private async ValueTask<RedisResult> ReadExclusiveAsync(bool blocking, CancellationToken cancellationToken)
    {
        int timeoutMs = _endPoint.ReceiveTimeoutMs;
        if (blocking || timeoutMs <= 0)
        {
            return await _reader!.ReadAsync(cancellationToken);
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(timeoutMs);
        try
        {
            return await _reader!.ReadAsync(timeoutCts.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Redis 命令响应超时（{timeoutMs}ms）：{_endPoint.HostAndPort}");
        }
    }

    /// <summary>
    /// 管道批量回复读取：整批共用一只联动 CTS，每次读前重置截止时间，避免逐条回复分配
    /// CTS/定时器（该路径的设计前提就是无逐命令开销），每条回复各自享有完整的 receiveTimeout。
    /// </summary>
    private async ValueTask<RedisResult[]> ReadPipelineRepliesAsync(int count, CancellationToken cancellationToken)
    {
        int timeoutMs = _endPoint.ReceiveTimeoutMs;
        var results = new RedisResult[count];
        if (timeoutMs <= 0)
        {
            for (int i = 0; i < count; i++)
            {
                results[i] = await _reader!.ReadAsync(cancellationToken);
            }

            return results;
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        for (int i = 0; i < count; i++)
        {
            timeoutCts.CancelAfter(timeoutMs);
            try
            {
                results[i] = await _reader!.ReadAsync(timeoutCts.Token);
                // 读完即停表：下一条回复的计时从下一轮开始，避免回复间隔里的线程调度停顿造成误判
                timeoutCts.CancelAfter(Timeout.Infinite);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"Redis 命令响应超时（{timeoutMs}ms）：{_endPoint.HostAndPort}");
            }
        }

        return results;
    }

    public async ValueTask<RedisResult[]> SendPipelineResultsAsync(
        IReadOnlyList<byte[]> commands,
        CancellationToken cancellationToken = default
    )
    {
        Touch();
        await AcquireGateAsync(cancellationToken);
        try
        {
            await WriteBatchAsync(commands, cancellationToken);
            RedisResult[] results = await ReadPipelineRepliesAsync(commands.Count, cancellationToken);

            foreach (RedisResult result in results)
            {
                if (result.IsError)
                {
                    throw new RedisServerException(result.ErrorMessage!);
                }
            }

            return results;
        }
        catch (Exception ex) when (ex is not RedisServerException)
        {
            // 写一半或读一半失败时，连接字节流可能已错帧（例如取消发生在读完部分
            // QUEUED 回复之后）。必须与 SendResult* 一样判死连接，否则事务 Dispose
            // 时的 DISCARD 会读到残留回复，把错帧连接放回池。
            FailAll(ex);
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 预合并管道缓冲（一块 byte[] 承载 N 条命令）：一次写出、顺序直读 N 条回复（同步版）。
    /// </summary>
    public RedisResult[] SendPipelineResultsSync(IReadOnlyList<byte[]> commands, CancellationToken cancellationToken = default)
    {
        Touch();
        _gate.Wait(cancellationToken);
        try
        {
            if (commands.Count == 1)
            {
                WriteSync(commands[0], cancellationToken);
            }
            else
            {
                int total = 0;
                for (int i = 0; i < commands.Count; i++)
                {
                    total += commands[i].Length;
                }

                byte[] rented = ArrayPool<byte>.Shared.Rent(total);
                try
                {
                    int offset = 0;
                    for (int i = 0; i < commands.Count; i++)
                    {
                        commands[i].CopyTo(rented, offset);
                        offset += commands[i].Length;
                    }

                    WriteSync(rented.AsSpan(0, offset), cancellationToken);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(rented);
                }
            }

            var results = new RedisResult[commands.Count];
            for (int i = 0; i < commands.Count; i++)
            {
                results[i] = _reader!.ReadSync(cancellationToken);
            }

            foreach (RedisResult result in results)
            {
                if (result.IsError)
                {
                    throw new RedisServerException(result.ErrorMessage!);
                }
            }

            return results;
        }
        catch (Exception ex) when (ex is not RedisServerException)
        {
            // 写一半或读一半失败时，连接字节流可能已错帧（例如取消发生在读完部分
            // QUEUED 回复之后）。必须与 SendResult* 一样判死连接，否则事务 Dispose
            // 时的 DISCARD 会读到残留回复，把错帧连接放回池。
            FailAll(ex);
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 预合并管道缓冲（一块 byte[] 承载 N 条命令）：一次写出、顺序直读 N 条回复（同步版）。
    /// </summary>
    public RedisResult[] SendPipelineResultsSync(byte[] batch, int commandCount, CancellationToken cancellationToken = default) =>
        SendPipelineResultsSync(batch.AsSpan(), commandCount, cancellationToken);

    /// <summary>
    /// span 版：调用方从 ArrayPool 租用整批缓冲、只把已编码前缀传进来，写完即还池。
    /// </summary>
    public RedisResult[] SendPipelineResultsSync(ReadOnlySpan<byte> batch, int commandCount, CancellationToken cancellationToken = default)
    {
        Touch();
        _gate.Wait(cancellationToken);
        try
        {
            WriteSync(batch, cancellationToken);

            var results = new RedisResult[commandCount];
            for (int i = 0; i < commandCount; i++)
            {
                results[i] = _reader!.ReadSync(cancellationToken);
            }

            foreach (RedisResult result in results)
            {
                if (result.IsError)
                {
                    throw new RedisServerException(result.ErrorMessage!);
                }
            }

            return results;
        }
        catch (Exception ex) when (ex is not RedisServerException)
        {
            // 写一半或读一半失败时，连接字节流可能已错帧（例如取消发生在读完部分
            // QUEUED 回复之后）。必须与 SendResult* 一样判死连接，否则事务 Dispose
            // 时的 DISCARD 会读到残留回复，把错帧连接放回池。
            FailAll(ex);
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 预合并管道缓冲（一块 byte[] 承载 N 条命令）：一次写出、顺序直读 N 条回复。
    /// 与逐命令入队多路复用不同，此路径无 PendingCommand/注册开销，供 PipelineAsync 独占连接使用。
    /// </summary>
    public ValueTask<RedisResult[]> SendPipelineResultsAsync(
        byte[] batch,
        int commandCount,
        CancellationToken cancellationToken = default
    ) => SendPipelineResultsAsync(batch.AsMemory(), commandCount, cancellationToken);

    /// <summary>
    /// memory 版：调用方从 ArrayPool 租用整批缓冲、只把已编码前缀传进来，写完即由调用方还池。
    /// </summary>
    public async ValueTask<RedisResult[]> SendPipelineResultsAsync(
        ReadOnlyMemory<byte> batch,
        int commandCount,
        CancellationToken cancellationToken = default
    )
    {
        Touch();
        await AcquireGateAsync(cancellationToken);
        try
        {
            await WriteAsync(batch, cancellationToken);
            RedisResult[] results = await ReadPipelineRepliesAsync(commandCount, cancellationToken);

            foreach (RedisResult result in results)
            {
                if (result.IsError)
                {
                    throw new RedisServerException(result.ErrorMessage!);
                }
            }

            return results;
        }
        catch (Exception ex) when (ex is not RedisServerException)
        {
            // 写一半或读一半失败时，连接字节流可能已错帧（例如取消发生在读完部分
            // QUEUED 回复之后）。必须与 SendResult* 一样判死连接，否则事务 Dispose
            // 时的 DISCARD 会读到残留回复，把错帧连接放回池。
            FailAll(ex);
            throw;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 只写不读（订阅模式：确认与消息统一由接收循环读取）。
    /// </summary>
    public async ValueTask WriteCommandAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        Touch();
        await AcquireGateAsync(cancellationToken);
        try
        {
            await WriteAsync(command, cancellationToken);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 订阅推送读取：订阅者独占连接、接收循环是唯一读者，读侧不过门，
    /// 否则阻塞读会占住信号量，订阅/退订的写命令永远拿不到锁。
    /// </summary>
    public ValueTask<RedisResult> ReadPushAsync(CancellationToken cancellationToken = default) =>
        _reader!.ReadAsync(cancellationToken);

    private void SendCoreSync(byte[] command, CancellationToken cancellationToken)
    {
        WriteSync(command, cancellationToken);
        _reader!.ReadValueSync(cancellationToken);
    }

    private async ValueTask<RedisValue> SendCoreAsync(byte[] command, CancellationToken cancellationToken)
    {
        await WriteAsync(command, cancellationToken);
        RedisResult result = await _reader!.ReadAsync(cancellationToken);
        return result.IsError ? throw new RedisServerException(result.ErrorMessage!) : result.AsValue();
    }

    /// <summary>
    /// 多条已编码命令拼进一块缓冲，一次 write syscall 发出。
    /// </summary>
    private async ValueTask WriteBatchAsync(IReadOnlyList<byte[]> commands, CancellationToken cancellationToken)
    {
        if (commands.Count == 0)
        {
            return;
        }

        if (commands.Count == 1)
        {
            await WriteAsync(commands[0], cancellationToken);
            return;
        }

        int total = 0;
        for (int i = 0; i < commands.Count; i++)
        {
            total += commands[i].Length;
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(total);
        try
        {
            int offset = 0;
            for (int i = 0; i < commands.Count; i++)
            {
                byte[] command = commands[i];
                command.CopyTo(rented, offset);
                offset += command.Length;
            }

            if (_stream is null)
            {
                throw new InvalidOperationException("连接尚未建立");
            }

            await _stream.WriteAsync(rented.AsMemory(0, offset), cancellationToken);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private void WriteSync(ReadOnlySpan<byte> command, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_stream is null)
        {
            throw new InvalidOperationException("连接尚未建立");
        }

        _stream.Write(command);
    }

    private ValueTask WriteAsync(ReadOnlyMemory<byte> command, CancellationToken cancellationToken)
    {
        if (_stream is null)
        {
            throw new InvalidOperationException("连接尚未建立");
        }

        // 直接尾返回流的 ValueTask：不再为这一层 await 多挂一个状态机。
        return _stream.WriteAsync(command, cancellationToken);
    }

    private ValueTask AcquireGateAsync(CancellationToken cancellationToken) =>
        _gate.Wait(0, cancellationToken)
            ? ValueTask.CompletedTask
            : new ValueTask(_gate.WaitAsync(cancellationToken));

    public void DisposeSync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        // 必须先取消再 Dispose：SemaphoreSlim.Dispose 和 CancellationTokenSource.Dispose 都不会唤醒
        // 已挂在 WaitAsync 上的读写循环，只 Dispose 会让每条多路复用连接留下一个永久挂起的任务
        //（容器只调同步 Dispose 的框架正是这条路径）。同步释放不能 await 循环收尾——那会在调用方
        // 持锁的线程上死锁——所以靠取消让它们自己退出。
        _loopCts.Cancel();
        _stream?.Dispose();
        _client?.Dispose();
        FailAll(new ObjectDisposedException(nameof(RedisConnection)));
        DisposeQuietly(_gate);
        DisposeQuietly(_writeGate);
        DisposeQuietly(_wake);
        DisposeQuietly(_watchdogWake);
        _loopCts.Dispose();
    }

    /// <summary>与刚被唤醒的循环抢释放会抛 ObjectDisposedException，这里吞掉：目标本来就是让它释放。</summary>
    private static void DisposeQuietly(SemaphoreSlim semaphore)
    {
        try
        {
            semaphore.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _loopCts.Cancel();
        await WaitLoopAsync(_readerLoop);
        await WaitLoopAsync(_writerLoop);
        await WaitLoopAsync(_watchdogLoop);

        _gate.Dispose();
        _writeGate.Dispose();
        _wake.Dispose();
        _watchdogWake.Dispose();
        _loopCts.Dispose();
        if (_stream is not null)
        {
            await _stream.DisposeAsync();
        }

        _client?.Dispose();
        FailAll(new ObjectDisposedException(nameof(RedisConnection)));
    }

    private static async ValueTask WaitLoopAsync(Task? loop)
    {
        if (loop is null)
        {
            return;
        }

        try
        {
            await loop.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch
        {
            // 循环内部已消化异常
        }
    }
}

    /// <summary>
    /// 多路复用下的一条在途命令：读循环按 FIFO 完成；调用方取消不破坏连接（回复仍会被消费）。
    /// 用 <see cref="IValueTaskSource{T}"/> 承载完成（无 Task/TCS 分配）；
    /// 完成回调统一异步执行，避免用户续体内联在读循环线程上（续体同步等待同连接命令会自锁，
    /// 耗时续体也会阻塞该连接上所有其它命令）。
    /// 对象经 <see cref="Lease"/> 池化复用（软上限 1024，超出走 GC）：归还发生在消费者
    /// <see cref="IValueTaskSource{RedisResult}.GetResult"/> 之后；代际号保证迟到的取消回调
    /// 不会毒化已复用的新租约。
    /// </summary>
    internal sealed class PendingCommand : IValueTaskSource<RedisResult>, IValueTaskSource<RedisValue>,
        IValueTaskSource<long>, IValueTaskSource<bool>
    {
        // 租出在调用方线程、归还常在读循环/续体线程：ConcurrentBag 的线程本地段在这种跨线程租还下
        // 容易落到偷取路径；小锁 + 全局栈让最近归还的对象立刻可复用（依然保持 LIFO 热缓存），
        // 临界区只有一次 Pop/Push。
        private static readonly Lock PoolLock = new();
        private static readonly Stack<PendingCommand> Pool = new(MaxPooled);
        private const int MaxPooled = 1024;

        private readonly Lock _sync = new();
        private ManualResetValueTaskSourceCore<RedisResult> _core;
        private int _completed;
        private bool _canceled;
        private int _generation;
        private int _waitGeneration;
        private bool _deferPoolReturn;
        private long _enqueuedAtTicks;

        /// <summary>入队时刻（TickCount64），多路复用看门狗据此判定命令响应超时。</summary>
        internal long EnqueuedAtTicks => Volatile.Read(ref _enqueuedAtTicks);

        public ValueTask<RedisResult> WaitAsync(CancellationToken cancellationToken)
        {
            ValueTask<RedisResult> task = new(this, _core.Version);
            return PrepareWait(task, cancellationToken);
        }

        /// <summary>标量投影版等待：把 AsValue 并入完成源的 GetResult，调用方少挂一层续体。</summary>
        public ValueTask<RedisValue> WaitValueAsync(CancellationToken cancellationToken)
        {
            ValueTask<RedisValue> task = new(this, _core.Version);
            return PrepareWait(task, cancellationToken);
        }

        /// <summary>整数投影：把 ToInt64 并入完成源的 GetResult。</summary>
        public ValueTask<long> WaitInt64Async(CancellationToken cancellationToken)
        {
            ValueTask<long> task = new(this, _core.Version);
            return PrepareWait(task, cancellationToken);
        }

        /// <summary>布尔投影：把 ToBoolean 并入完成源的 GetResult。</summary>
        public ValueTask<bool> WaitBooleanAsync(CancellationToken cancellationToken)
        {
            ValueTask<bool> task = new(this, _core.Version);
            return PrepareWait(task, cancellationToken);
        }

        private ValueTask<T> PrepareWait<T>(ValueTask<T> task, CancellationToken cancellationToken)
        {
            if (!cancellationToken.CanBeCanceled)
            {
                return task;
            }

            _deferPoolReturn = true;
            Volatile.Write(ref _waitGeneration, _generation);
            return WaitWithCancellationAsync(task, cancellationToken);
        }

        /// <summary>
        /// 可取消等待的唯一实现，四项时序约束缺一不可：
        /// 1) _waitGeneration 在注册前写好，迟到的旧代际回调会被 TrySetCanceled 拒绝；
        /// 2) _deferPoolReturn 让 GetResultCore 不提前回池，归还推迟到本方法 finally；
        /// 3) finally 在 using 释放取消注册之后才 ReturnToPool，迟到回调不可能碰到新租约；
        /// 4) Register 自身抛错时 _completed 仍为 0，命令还在队列里，绝不能提前回池复用。
        /// </summary>
        // 命令真挂起时，这个状态机每个可取消命令都要装箱一次；改用池化构建器把箱子留在池里。
        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        private async ValueTask<T> WaitWithCancellationAsync<T>(
            ValueTask<T> task,
            CancellationToken cancellationToken
        )
        {
            try
            {
                using (cancellationToken.Register(static state => ((PendingCommand)state!).TrySetCanceledForWait(), this))
                {
                    return await task;
                }
            }
            finally
            {
                if (Volatile.Read(ref _completed) != 0)
                {
                    ReturnToPool();
                }
            }
        }

        private void TrySetCanceledForWait() => TrySetCanceled(Volatile.Read(ref _waitGeneration));

        public void TrySetResult(RedisResult result)
        {
            if (Interlocked.Exchange(ref _completed, 1) == 0)
            {
                _core.SetResult(result);
            }
        }

        public void TrySetException(Exception exception)
        {
            if (Interlocked.Exchange(ref _completed, 1) == 0)
            {
                _core.SetException(exception);
            }
        }

        public void TrySetCanceled(int generation)
        {
            // 代际判断与 _completed 抢占必须和 ResetForLease 的代际递增互斥。
            // 否则回调可能在“判断通过”之后被抢占，期间对象完成、回池、被新命令租走，
            // 回调恢复后就会把新租约误判为取消。
            lock (_sync)
            {
                if (generation != _generation)
                {
                    return;
                }

                if (Interlocked.Exchange(ref _completed, 1) == 0)
                {
                    // ManualResetValueTaskSourceCore 没有 SetCanceled：用 OCE 表达取消，await 侧语义一致。
                    // 取消完成的对象不入池（否则迟到取消与新租约竞态），交由 GC 回收。
                    _canceled = true;
                    _core.SetException(new OperationCanceledException());
                }
            }
        }

        /// <summary>从池中租取（或新建）一条在途命令并完成复位。</summary>
        public static PendingCommand Lease()
        {
            PendingCommand command;
            lock (PoolLock)
            {
                if (Pool.Count > 0)
                {
                    command = Pool.Pop();
                }
                else
                {
                    command = new PendingCommand();
                }
            }

            command.ResetForLease();
            return command;
        }

        private void ResetForLease()
        {
            // 与 TrySetCanceled 共用 _sync：代际递增、_completed 复位和 core 复位必须
            // 对取消回调原子可见，避免“旧回调判断通过后，对象已被新租约复用”的窗口。
            lock (_sync)
            {
                _generation++;
                _completed = 0;
                _canceled = false;
                _waitGeneration = 0;
                _deferPoolReturn = false;
                _enqueuedAtTicks = Environment.TickCount64;
                _core.Reset();
                _core.RunContinuationsAsynchronously = true;
            }
        }

        private RedisResult GetResultCore(short token)
        {
            try
            {
                return _core.GetResult(token);
            }
            finally
            {
                // 正常完成（含服务端错误回复）可复用；取消完成的交由 GC。finally 保证异常路径同样归还。
                // 可取消等待的归还推迟到取消注册释放之后（见 WaitWithCancellationAsync）。
                if (!_deferPoolReturn)
                {
                    ReturnToPool();
                }
            }
        }

        private void ReturnToPool()
        {
            if (_canceled)
            {
                return;
            }

            // 软上限：满 1024 后新完成的对象不入池，交给 GC 回收。
            lock (PoolLock)
            {
                if (Pool.Count < MaxPooled)
                {
                    Pool.Push(this);
                }
            }
        }

        RedisResult IValueTaskSource<RedisResult>.GetResult(short token) => GetResultCore(token);

        ValueTaskSourceStatus IValueTaskSource<RedisResult>.GetStatus(short token) => _core.GetStatus(token);

        void IValueTaskSource<RedisResult>.OnCompleted(
            Action<object?> continuation,
            object? state,
            short token,
            ValueTaskSourceOnCompletedFlags flags
        ) => _core.OnCompleted(continuation, state, token, flags);

        RedisValue IValueTaskSource<RedisValue>.GetResult(short token) => GetResultCore(token).AsValue();

        ValueTaskSourceStatus IValueTaskSource<RedisValue>.GetStatus(short token) => _core.GetStatus(token);

        void IValueTaskSource<RedisValue>.OnCompleted(
            Action<object?> continuation,
            object? state,
            short token,
            ValueTaskSourceOnCompletedFlags flags
        ) => _core.OnCompleted(continuation, state, token, flags);

        long IValueTaskSource<long>.GetResult(short token) => GetResultCore(token).AsValue().ToInt64();

        ValueTaskSourceStatus IValueTaskSource<long>.GetStatus(short token) => _core.GetStatus(token);

        void IValueTaskSource<long>.OnCompleted(
            Action<object?> continuation,
            object? state,
            short token,
            ValueTaskSourceOnCompletedFlags flags
        ) => _core.OnCompleted(continuation, state, token, flags);

        bool IValueTaskSource<bool>.GetResult(short token) => GetResultCore(token).AsValue().ToBoolean();

        ValueTaskSourceStatus IValueTaskSource<bool>.GetStatus(short token) => _core.GetStatus(token);

        void IValueTaskSource<bool>.OnCompleted(
            Action<object?> continuation,
            object? state,
            short token,
            ValueTaskSourceOnCompletedFlags flags
        ) => _core.OnCompleted(continuation, state, token, flags);
    }

/// <summary>
/// 单个节点的连接池：普通命令走多路复用共享连接（合并写按需扩容），
/// 事务/订阅/阻塞命令走独占连接（信号量串行化）。
/// </summary>
internal sealed class RedisConnectionPool : IAsyncDisposable
{
    private const int SharedBatchThreshold = 16;

    private readonly ConcurrentBag<RedisConnection> _idleExclusive = [];
    // 在租的独占连接：池释放时逐条中断，唤醒持有方的阻塞读写。
    // 用加锁的 HashSet 而不是 ConcurrentDictionary——每次租还就是一次插入加一次删除，
    // ConcurrentDictionary 的每次插入都要新建节点（实测 40 B/次），HashSet 的增删不分配。
    private readonly Lock _rentedLock = new();
    private readonly HashSet<RedisConnection> _rentedExclusive = [];
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly SemaphoreSlim _limiter;
    private readonly object _sharedLock = new();
    private readonly List<RedisConnection> _shared = [];
    private readonly SemaphoreSlim _createGate = new(1, 1);
    // 空闲清扫：IdleSeconds=0 关闭；扫描周期 = 阈值的 1/5（下限 1s，上限 60s）。
    private readonly Timer? _sweepTimer;
    private int _warmed;
    private int _sweepPasses;
    private int _disposed;

    public RedisEndPoint EndPoint { get; }

    public RedisConnectionPool(RedisEndPoint endPoint)
    {
        EndPoint = endPoint;
        _limiter = new SemaphoreSlim(endPoint.MaxPoolSize, endPoint.MaxPoolSize);
        if (endPoint.IdleSeconds > 0)
        {
            int sweepPeriodMs = Math.Clamp(endPoint.IdleSeconds * 200, 1000, 60000);
            _sweepTimer = new Timer(SweepIdle, null, sweepPeriodMs, sweepPeriodMs);
        }
    }

    /// <summary>
    /// 运行期连接名覆盖（由 CLIENT SETNAME 设置）：优先于端点里的 name=，
    /// 且对**之后新建的每条连接**都生效——池化客户端只有在这里命名，才能让 CLIENT LIST 看到全部连接。
    /// </summary>
    internal string? ClientNameOverride;

    private RedisEndPoint EffectiveEndPoint =>
        ClientNameOverride is null ? EndPoint : EndPoint with { ClientName = ClientNameOverride };

    /// <summary>诊断：当前共享连接数（测试/运维观测用）。</summary>
    internal int SharedConnectionCount
    {
        get
        {
            lock (_sharedLock)
            {
                return _shared.Count;
            }
        }
    }

    /// <summary>诊断：当前空闲独占连接数。</summary>
    internal int IdleExclusiveCount => _idleExclusive.Count;

    /// <summary>
    /// 诊断：清扫回调完整跑完的轮次（测试/运维观测用）。回调卡在池内即不再增长，
    /// 因此可用来判定清扫器是否还在正常工作，而不必靠连接计数的瞬时值推断。
    /// </summary>
    internal int SweepPassCount => Volatile.Read(ref _sweepPasses);

    // ---- 多路复用路径 ----------------------------------------------------------------

    // 尾返回而非 async：共享连接的挑选几乎总是同步完成，async 包装只为这一层多挂一个会挂起的
    // 状态机盒子（回复未到时 await 必挂）。挂起成本挪到调用方本来就存在的那个状态机上。
    // 慢路径 helper 必须按命令类型分重载——泛型 <T> 的参数静态类型匹配不上 SendMultiplexedAsync 的任何一个重载。

    public ValueTask<RedisResult> SendAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedAsync(command, cancellationToken)
            : SendAfterPickAsync(picked, command, cancellationToken);
    }

    public ValueTask<RedisResult[]> SendBatchAsync(IReadOnlyList<byte[]> commands, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendBatchMultiplexedAsync(commands, cancellationToken)
            : SendBatchAfterPickAsync(picked, commands, cancellationToken);
    }

    public ValueTask<RedisResult> SendAsync(string[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedAsync(arguments, cancellationToken)
            : SendAfterPickAsync(picked, arguments, cancellationToken);
    }

    public ValueTask<RedisResult> SendAsync(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedAsync(arguments, cancellationToken)
            : SendAfterPickAsync(picked, arguments, cancellationToken);
    }

    public ValueTask<RedisValue> SendValueAsync(string[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedValueAsync(arguments, cancellationToken)
            : SendValueAfterPickAsync(picked, arguments, cancellationToken);
    }

    public ValueTask<RedisValue> SendValueAsync(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedValueAsync(arguments, cancellationToken)
            : SendValueAfterPickAsync(picked, arguments, cancellationToken);
    }

    private static async ValueTask<RedisValue> SendValueAfterPickAsync(
        ValueTask<RedisConnection> picked,
        string[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedValueAsync(arguments, cancellationToken).ConfigureAwait(false);

    private static async ValueTask<RedisValue> SendValueAfterPickAsync(
        ValueTask<RedisConnection> picked,
        RedisValueInput[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedValueAsync(arguments, cancellationToken).ConfigureAwait(false);

    public ValueTask<long> SendInt64Async(string[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedInt64Async(arguments, cancellationToken)
            : SendInt64AfterPickAsync(picked, arguments, cancellationToken);
    }

    private static async ValueTask<long> SendInt64AfterPickAsync(
        ValueTask<RedisConnection> picked,
        string[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedInt64Async(arguments, cancellationToken).ConfigureAwait(false);

    public ValueTask<long> SendInt64Async(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedInt64Async(arguments, cancellationToken)
            : SendInt64AfterPickAsync(picked, arguments, cancellationToken);
    }

    private static async ValueTask<long> SendInt64AfterPickAsync(
        ValueTask<RedisConnection> picked,
        RedisValueInput[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedInt64Async(arguments, cancellationToken).ConfigureAwait(false);

    public ValueTask<bool> SendBooleanAsync(string[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedBooleanAsync(arguments, cancellationToken)
            : SendBooleanAfterPickAsync(picked, arguments, cancellationToken);
    }

    private static async ValueTask<bool> SendBooleanAfterPickAsync(
        ValueTask<RedisConnection> picked,
        string[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedBooleanAsync(arguments, cancellationToken).ConfigureAwait(false);

    public ValueTask<bool> SendBooleanAsync(RedisValueInput[] arguments, CancellationToken cancellationToken = default)
    {
        ValueTask<RedisConnection> picked = PickSharedAsync(cancellationToken);
        return picked.IsCompletedSuccessfully
            ? picked.Result.SendMultiplexedBooleanAsync(arguments, cancellationToken)
            : SendBooleanAfterPickAsync(picked, arguments, cancellationToken);
    }

    private static async ValueTask<bool> SendBooleanAfterPickAsync(
        ValueTask<RedisConnection> picked,
        RedisValueInput[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedBooleanAsync(arguments, cancellationToken).ConfigureAwait(false);

    private static async ValueTask<RedisResult> SendAfterPickAsync(
        ValueTask<RedisConnection> picked,
        byte[] command,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedAsync(command, cancellationToken).ConfigureAwait(false);

    private static async ValueTask<RedisResult> SendAfterPickAsync(
        ValueTask<RedisConnection> picked,
        string[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedAsync(arguments, cancellationToken).ConfigureAwait(false);

    private static async ValueTask<RedisResult> SendAfterPickAsync(
        ValueTask<RedisConnection> picked,
        RedisValueInput[] arguments,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendMultiplexedAsync(arguments, cancellationToken).ConfigureAwait(false);

    private static async ValueTask<RedisResult[]> SendBatchAfterPickAsync(
        ValueTask<RedisConnection> picked,
        IReadOnlyList<byte[]> commands,
        CancellationToken cancellationToken
    ) => await (await picked.ConfigureAwait(false)).SendBatchMultiplexedAsync(commands, cancellationToken).ConfigureAwait(false);

    private async ValueTask<RedisConnection> PickSharedAsync(CancellationToken cancellationToken)
    {
        RedisConnection? chosen = null;
        List<RedisConnection>? dead = null;
        lock (_sharedLock)
        {
            for (int i = _shared.Count - 1; i >= 0; i--)
            {
                RedisConnection candidate = _shared[i];
                if (!candidate.IsConnected)
                {
                    (dead ??= []).Add(candidate);
                    _shared.RemoveAt(i);
                }
            }

            RedisConnection? bestFit = null;
            RedisConnection? leastBusy = null;
            int bestFitPending = -1;
            int leastBusyPending = int.MaxValue;
            foreach (RedisConnection candidate in _shared)
            {
                int pending = candidate.PendingCount;
                if (pending < leastBusyPending)
                {
                    leastBusyPending = pending;
                    leastBusy = candidate;
                }

                // 优先堆到"未达批量阈值且最忙"的连接上，提高合并写命中率。
                if (pending < SharedBatchThreshold && pending > bestFitPending)
                {
                    bestFitPending = pending;
                    bestFit = candidate;
                }
            }

            if (bestFit is not null)
            {
                chosen = bestFit;
            }
            else if (_shared.Count >= EndPoint.MaxPoolSize && leastBusy is not null)
            {
                chosen = leastBusy;
            }

            // Pick 预留即 Touch：封堵"刚被选中、尚未发命令就被清扫判空逐出"的竞态。
            chosen?.Touch();
        }

        if (dead is not null)
        {
            foreach (RedisConnection connection in dead)
            {
                await connection.DisposeAsync();
            }
        }

        return chosen ?? await CreateSharedAsync(warmup: false, cancellationToken);
    }

    private async ValueTask<RedisConnection> CreateSharedAsync(bool warmup, CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
        try
        {
            await _createGate.WaitAsync(linked.Token);
        }
        catch (OperationCanceledException) when (_disposeCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(RedisConnectionPool));
        }

        try
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(RedisConnectionPool));
            }

            if (!warmup)
            {
                lock (_sharedLock)
                {
                    // 等创建权期间可能已有别人建好：有可用连接就直接复用。
                    foreach (RedisConnection candidate in _shared)
                    {
                        if (!candidate.IsFaulted && candidate.PendingCount < SharedBatchThreshold)
                        {
                            return candidate;
                        }
                    }

                    if (_shared.Count >= EndPoint.MaxPoolSize && _shared.Count > 0)
                    {
                        return _shared.MinBy(c => c.PendingCount)!;
                    }
                }
            }

            var connection = new RedisConnection(EffectiveEndPoint, multiplexed: true);
            try
            {
                await connection.ConnectAsync(cancellationToken);
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }

            bool disposed;
            lock (_sharedLock)
            {
                disposed = Volatile.Read(ref _disposed) != 0;
                if (!disposed)
                {
                    _shared.Add(connection);
                }
            }

            if (disposed)
            {
                await connection.DisposeAsync();
                throw new ObjectDisposedException(nameof(RedisConnectionPool));
            }

            WarmupIfNeeded();
            return connection;
        }
        finally
        {
            _createGate.Release();
        }
    }

    // 首次使用后台补齐 MinPoolSize 条共享连接。
    private void WarmupIfNeeded()
    {
        if (EndPoint.MinPoolSize > 1 && Interlocked.Exchange(ref _warmed, 1) == 0)
        {
            _ = WarmupAsync();
        }
    }

    private async Task WarmupAsync()
    {
        for (int i = 0; i < EndPoint.MinPoolSize - 1; i++)
        {
            try
            {
                await CreateSharedAsync(warmup: true, CancellationToken.None);
            }
            catch
            {
                break;
            }
        }
    }

    // ---- 独占路径（事务 / 订阅 / 阻塞命令） ------------------------------------------

    public RedisConnection RentSync(CancellationToken cancellationToken = default)
    {
        // 池被拓扑刷新替换后不能再新建到旧端点的连接：调用方会捕获 ODE 并重新解析。
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        // 只有调用方真带了可取消令牌才需要联动 CTS：池释放由 _disposeCts.Token 自己就能打断等许可。
        // 无条件新建 linked CTS 曾让每次独占租用多分配 208 B（同步 GET 的一半）。
        CancellationToken waitToken = _disposeCts.Token;
        CancellationTokenSource? linked = null;
        try
        {
            if (cancellationToken.CanBeCanceled)
            {
                linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
                waitToken = linked.Token;
            }

            _limiter.Wait(waitToken);
        }
        catch (OperationCanceledException) when (_disposeCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(RedisConnectionPool));
        }
        finally
        {
            linked?.Dispose();
        }

        try
        {
            // 等许可期间池可能被释放，拿到许可后必须再确认一次。
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_idleExclusive.TryTake(out RedisConnection? connection))
            {
                if (connection.IsConnected)
                {
                    MarkRented(connection);
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        UnmarkRented(connection);
                        connection.DisposeSync();
                        throw new ObjectDisposedException(nameof(RedisConnectionPool));
                    }

                    return connection;
                }

                // 已失效的空闲连接：先释放再补建，不能覆盖引用后泄漏 socket。
                connection.DisposeSync();
            }

            connection = new RedisConnection(EffectiveEndPoint);
            try
            {
                connection.ConnectSync(cancellationToken);
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                MarkRented(connection);
                if (Volatile.Read(ref _disposed) != 0)
                {
                    UnmarkRented(connection);
                    connection.DisposeSync();
                    throw new ObjectDisposedException(nameof(RedisConnectionPool));
                }

                return connection;
            }
            catch
            {
                connection.DisposeSync();
                throw;
            }
        }
        catch
        {
            _limiter.Release();
            throw;
        }
    }

    public void ReturnSync(RedisConnection connection)
    {
        UnmarkRented(connection);
        try
        {
            if (connection.IsConnected && Volatile.Read(ref _disposed) == 0)
            {
                _idleExclusive.Add(connection);
            }
            else
            {
                connection.DisposeSync();
            }
        }
        finally
        {
            _limiter.Release();
        }
    }

    public async ValueTask<RedisConnection> RentAsync(CancellationToken cancellationToken = default)
    {
        // 池被拓扑刷新替换后不能再新建到旧端点的连接：调用方会捕获 ODE 并重新解析。
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        // 同 RentSync：没有可取消令牌就不建联动 CTS，直接用池的释放令牌等许可。
        CancellationToken waitToken = _disposeCts.Token;
        CancellationTokenSource? linked = null;
        try
        {
            if (cancellationToken.CanBeCanceled)
            {
                linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
                waitToken = linked.Token;
            }

            if (!_limiter.Wait(0, waitToken))
            {
                await _limiter.WaitAsync(waitToken);
            }
        }
        catch (OperationCanceledException) when (_disposeCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(RedisConnectionPool));
        }
        finally
        {
            linked?.Dispose();
        }

        try
        {
            // 等许可期间池可能被释放，拿到许可后必须再确认一次。
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_idleExclusive.TryTake(out RedisConnection? connection))
            {
                if (connection.IsConnected)
                {
                    MarkRented(connection);
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        UnmarkRented(connection);
                        await connection.DisposeAsync();
                        throw new ObjectDisposedException(nameof(RedisConnectionPool));
                    }

                    return connection;
                }

                // 已失效的空闲连接：先释放再补建，不能覆盖引用后泄漏 socket。
                await connection.DisposeAsync();
            }

            connection = new RedisConnection(EffectiveEndPoint);
            try
            {
                await connection.ConnectAsync(cancellationToken);
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                MarkRented(connection);
                if (Volatile.Read(ref _disposed) != 0)
                {
                    UnmarkRented(connection);
                    await connection.DisposeAsync();
                    throw new ObjectDisposedException(nameof(RedisConnectionPool));
                }

                return connection;
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }
        }
        catch
        {
            _limiter.Release();
            throw;
        }
    }

    public async ValueTask ReturnAsync(RedisConnection connection)
    {
        UnmarkRented(connection);
        try
        {
            if (connection.IsConnected && Volatile.Read(ref _disposed) == 0)
            {
                _idleExclusive.Add(connection);
            }
            else
            {
                // 必须等待：ValueTask 丢弃会隐藏释放失败，且可能污染池化对象。
                await connection.DisposeAsync();
            }
        }
        finally
        {
            _limiter.Release();
        }
    }

    private void MarkRented(RedisConnection connection)
    {
        lock (_rentedLock)
        {
            _rentedExclusive.Add(connection);
        }
    }

    private void UnmarkRented(RedisConnection connection)
    {
        lock (_rentedLock)
        {
            _rentedExclusive.Remove(connection);
        }
    }

    /// <summary>
    /// 空闲清扫：突发期撑起的连接在 IdleSeconds 内无使用即逐出，总量收敛到 MinPoolSize。
    /// 共享连接要求 PendingCount==0 且空闲超阈值；Pick 预留时已 Touch，刚被选中的连接不会被误逐。
    /// 独占连接是突发资源（管道/阻塞命令），空闲即全逐出——共享连接已承担 MinPoolSize 的预热。
    /// 死连接无条件清理。
    /// </summary>
    private void SweepIdle(object? state)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        try
        {
            long now = Environment.TickCount64;
            long idleMs = EndPoint.IdleSeconds * 1000L;
            var dead = new List<RedisConnection>();

            lock (_sharedLock)
            {
                for (int i = _shared.Count - 1; i >= 0 && _shared.Count > EndPoint.MinPoolSize; i--)
                {
                    RedisConnection candidate = _shared[i];
                    if (!candidate.IsConnected
                        || (candidate.PendingCount == 0 && now - candidate.LastUsedTicks >= idleMs))
                    {
                        dead.Add(candidate);
                        _shared.RemoveAt(i);
                    }
                }
            }

            // 未到阈值的存活连接必须在抽干结束后再回填：
            // 边 TryTake 边 Add 同一个 ConcurrentBag 会立刻再取到它，且 now 是循环前的固定值，
            // 条件永不翻转——回调会自旋到某轮 tick 把该连接判为超龄为止（默认 idleseconds=300 ≈ 5 分钟单核空转）。
            List<RedisConnection>? keep = null;
            while (_idleExclusive.TryTake(out RedisConnection? idle))
            {
                if (idle.IsConnected && now - idle.LastUsedTicks < idleMs)
                {
                    (keep ??= []).Add(idle);
                    continue;
                }

                dead.Add(idle);
            }

            if (keep is not null)
            {
                foreach (RedisConnection alive in keep)
                {
                    _idleExclusive.Add(alive);
                }
            }

            foreach (RedisConnection connection in dead)
            {
                _ = Task.Run(async () =>
                {
                    try
                    {
                        await connection.DisposeAsync();
                    }
                    catch
                    {
                        // 逐出清理失败仅影响单个连接，下轮不会再被租到
                    }
                });
            }

            Interlocked.Increment(ref _sweepPasses);
        }
        catch
        {
            // 清扫异常下轮再试
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        // 唤醒等许可/等创建权的调用方，避免持有者卡在阻塞命令上时等待者永不被唤醒。
        _disposeCts.Cancel();
        _sweepTimer?.Dispose();

        RedisConnection[] shared;
        lock (_sharedLock)
        {
            shared = [.. _shared];
            _shared.Clear();
        }

        foreach (RedisConnection connection in shared)
        {
            await connection.DisposeAsync();
        }

        while (_idleExclusive.TryTake(out RedisConnection? connection))
        {
            await connection.DisposeAsync();
        }

        // 在租连接只中断、不等归还：持有方可能正阻塞在读写上，等它反而会把释放卡住。
        // 快照与清空在同一把锁内完成，归还路径随后的 UnmarkRented 落在空集上，无事可做。
        RedisConnection[] rented;
        lock (_rentedLock)
        {
            rented = [.. _rentedExclusive];
            _rentedExclusive.Clear();
        }

        foreach (RedisConnection connection in rented)
        {
            connection.Abort();
        }
    }

    /// <summary>
    /// 同步释放：与 DisposeAsync 等价，但不等待读写循环收尾（socket 关闭本身是同步的，
    /// 循环会因流断开而自行退出并 FailAll）。供容器只调 Dispose() 的释放路径使用。
    /// </summary>
    public void DisposeSync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _disposeCts.Cancel();
        _sweepTimer?.Dispose();

        RedisConnection[] shared;
        lock (_sharedLock)
        {
            shared = [.. _shared];
            _shared.Clear();
        }

        foreach (RedisConnection connection in shared)
        {
            connection.DisposeSync();
        }

        while (_idleExclusive.TryTake(out RedisConnection? connection))
        {
            connection.DisposeSync();
        }

        // 同 DisposeAsync：在租连接只中断、不等归还。
        RedisConnection[] rented;
        lock (_rentedLock)
        {
            rented = [.. _rentedExclusive];
            _rentedExclusive.Clear();
        }

        foreach (RedisConnection connection in rented)
        {
            connection.Abort();
        }
    }
}