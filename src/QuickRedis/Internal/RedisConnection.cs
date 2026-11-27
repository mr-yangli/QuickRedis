using System.Buffers;
using System.Collections.Concurrent;
using System.Net.Security;
using System.Net.Sockets;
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
    private readonly Queue<byte[]> _unsent = new();
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly SemaphoreSlim _wake = new(0);
    private readonly CancellationTokenSource _loopCts = new();
    private TcpClient? _client;
    private Stream? _stream;
    private RespReader? _reader;
    private Task? _readerLoop;
    private Task? _writerLoop;
    private int _flushRequested;
    private int _burstScore;
    private Exception? _fault;
    private int _disposed;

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
    public int PendingCount => _pending.Count;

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
        if (_endPoint.ReceiveTimeoutMs > 0)
        {
            client.ReceiveTimeout = _endPoint.ReceiveTimeoutMs;
            client.SendTimeout = _endPoint.ReceiveTimeoutMs;
        }

        try
        {
            Stream stream = client.GetStream();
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
        catch
        {
            client.Dispose();
            throw;
        }

        if (!string.IsNullOrEmpty(_endPoint.Password))
        {
            string[] authArgs = string.IsNullOrEmpty(_endPoint.User)
                ? ["AUTH", _endPoint.Password]
                : ["AUTH", _endPoint.User, _endPoint.Password];
            await SendCoreAsync(RespWriter.Encode(authArgs), cancellationToken);
        }

        if (_endPoint.Database != 0)
        {
            await SendCoreAsync(RespWriter.Encode("SELECT", _endPoint.Database.ToString()), cancellationToken);
        }

        if (_multiplexed)
        {
            _writerLoop = Task.Run(WriteLoopAsync);
            _readerLoop = Task.Run(ReadLoopAsync);
        }
    }

    // ---- 多路复用路径 ----------------------------------------------------------------

    public async ValueTask<RedisResult> SendMultiplexedAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        (PendingCommand pending, bool inline) = Enqueue(command);
        await TryInlineFlushAsync(inline);
        return await pending.WaitAsync(cancellationToken);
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

        var pendings = new PendingCommand[commands.Count];
        bool inline;
        lock (_enqueueLock)
        {
            ThrowIfFaulted();
            bool idle = _pending.Count == 0;
            UpdateBurstScore(idle);
            inline = idle;
            bool asyncCompletion = !idle;
            for (int i = 0; i < commands.Count; i++)
            {
                var pending = new PendingCommand(asyncCompletion);
                pendings[i] = pending;
                _pending.Enqueue(pending);
                _unsent.Enqueue(commands[i]);
            }
        }

        await TryInlineFlushAsync(inline);
        return await AwaitBatchAsync(pendings, cancellationToken);
    }

    /// <summary>
    /// 预合并的管道缓冲：N 条命令一个 byte[]，只入队一次写（回复仍按 N 个等待者配对）。
    /// </summary>
    public async ValueTask<RedisResult[]> SendBatchMultiplexedAsync(
        byte[] encodedBatch,
        int commandCount,
        CancellationToken cancellationToken = default
    )
    {
        if (commandCount == 0)
        {
            return [];
        }

        var pendings = new PendingCommand[commandCount];
        bool inline;
        lock (_enqueueLock)
        {
            ThrowIfFaulted();
            bool idle = _pending.Count == 0;
            UpdateBurstScore(idle);
            inline = idle;
            bool asyncCompletion = !idle;
            for (int i = 0; i < commandCount; i++)
            {
                var pending = new PendingCommand(asyncCompletion);
                pendings[i] = pending;
                _pending.Enqueue(pending);
            }

            _unsent.Enqueue(encodedBatch);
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
            bool idle = _pending.Count == 0;
            UpdateBurstScore(idle);
            // 空闲且近期无积压：调用方直写（单发延迟关键路径，无写循环唤醒）；
            // 并发在途或突发余温未退：交给写循环合并，避免每批首条命令单独写一次。
            inline = idle && _burstScore == 0;
            pending = new PendingCommand(!idle);
            _pending.Enqueue(pending);
            _unsent.Enqueue(command);
        }

        return (pending, inline);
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
        byte[][] commands;
        lock (_enqueueLock)
        {
            if (_unsent.Count == 0)
            {
                return;
            }

            commands = new byte[_unsent.Count][];
            int index = 0;
            while (_unsent.Count > 0)
            {
                commands[index++] = _unsent.Dequeue();
            }
        }

        await WriteBatchAsync(commands, _loopCts.Token);
    }

    private void SignalFlush()
    {
        // 0→1 才唤醒写循环：写循环会在一次唤醒里把当时积压的全部命令合并写出。
        if (Interlocked.Exchange(ref _flushRequested, 1) == 0)
        {
            _wake.Release();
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
        while (_pending.TryDequeue(out PendingCommand? pending))
        {
            pending.TrySetException(exception);
        }

        lock (_enqueueLock)
        {
            _unsent.Clear();
        }
    }

    // ---- 独占路径 --------------------------------------------------------------------

    public async ValueTask<RedisResult> SendResultAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        await AcquireGateAsync(cancellationToken);
        try
        {
            await WriteAsync(command, cancellationToken);
            RedisResult result = await _reader!.ReadAsync(cancellationToken);
            return result.IsError ? throw new RedisServerException(result.ErrorMessage!) : result;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask<RedisResult[]> SendPipelineResultsAsync(
        IReadOnlyList<byte[]> commands,
        CancellationToken cancellationToken = default
    )
    {
        await AcquireGateAsync(cancellationToken);
        try
        {
            await WriteBatchAsync(commands, cancellationToken);

            var results = new RedisResult[commands.Count];
            for (int i = 0; i < commands.Count; i++)
            {
                results[i] = await _reader!.ReadAsync(cancellationToken);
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

    private async ValueTask WriteAsync(byte[] command, CancellationToken cancellationToken)
    {
        if (_stream is null)
        {
            throw new InvalidOperationException("连接尚未建立");
        }

        await _stream.WriteAsync(command, cancellationToken);
    }

    private ValueTask AcquireGateAsync(CancellationToken cancellationToken) =>
        _gate.Wait(0, cancellationToken)
            ? ValueTask.CompletedTask
            : new ValueTask(_gate.WaitAsync(cancellationToken));

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _loopCts.Cancel();
        await WaitLoopAsync(_readerLoop);
        await WaitLoopAsync(_writerLoop);

        _gate.Dispose();
        _writeGate.Dispose();
        _wake.Dispose();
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
/// 完成回调按场景选择同步/异步——单发同步（省线程池调度），并发异步（避免读循环被续体拖延）。
/// </summary>
internal sealed class PendingCommand : IValueTaskSource<RedisResult>
{
    private ManualResetValueTaskSourceCore<RedisResult> _core;
    private int _completed;

    public PendingCommand(bool runContinuationsAsynchronously) =>
        _core = new ManualResetValueTaskSourceCore<RedisResult>
        {
            RunContinuationsAsynchronously = runContinuationsAsynchronously
        };

    public ValueTask<RedisResult> WaitAsync(CancellationToken cancellationToken)
    {
        ValueTask<RedisResult> task = new(this, _core.Version);
        return cancellationToken.CanBeCanceled
            ? WaitWithCancellationAsync(task, cancellationToken)
            : task;
    }

    private async ValueTask<RedisResult> WaitWithCancellationAsync(ValueTask<RedisResult> task, CancellationToken cancellationToken)
    {
        using (cancellationToken.Register(static state => ((PendingCommand)state!).TrySetCanceled(), this))
        {
            return await task;
        }
    }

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

    public void TrySetCanceled()
    {
        // ManualResetValueTaskSourceCore 没有 SetCanceled：用 OCE 表达取消，await 侧语义一致。
        if (Interlocked.Exchange(ref _completed, 1) == 0)
        {
            _core.SetException(new OperationCanceledException());
        }
    }

    RedisResult IValueTaskSource<RedisResult>.GetResult(short token) => _core.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<RedisResult>.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource<RedisResult>.OnCompleted(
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
internal sealed class RedisConnectionPool(RedisEndPoint endPoint) : IAsyncDisposable
{
    private const int SharedBatchThreshold = 16;

    private readonly ConcurrentBag<RedisConnection> _idleExclusive = [];
    private readonly SemaphoreSlim _limiter = new(endPoint.MaxPoolSize, endPoint.MaxPoolSize);
    private readonly object _sharedLock = new();
    private readonly List<RedisConnection> _shared = [];
    private readonly SemaphoreSlim _createGate = new(1, 1);
    private int _warmed;
    private int _disposed;

    public RedisEndPoint EndPoint { get; } = endPoint;

    // ---- 多路复用路径 ----------------------------------------------------------------

    public async ValueTask<RedisResult> SendAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        RedisConnection connection = await PickSharedAsync(cancellationToken);
        return await connection.SendMultiplexedAsync(command, cancellationToken);
    }

    public async ValueTask<RedisResult[]> SendBatchAsync(IReadOnlyList<byte[]> commands, CancellationToken cancellationToken = default)
    {
        RedisConnection connection = await PickSharedAsync(cancellationToken);
        return await connection.SendBatchMultiplexedAsync(commands, cancellationToken);
    }

    public async ValueTask<RedisResult[]> SendBatchAsync(byte[] encodedBatch, int commandCount, CancellationToken cancellationToken = default)
    {
        RedisConnection connection = await PickSharedAsync(cancellationToken);
        return await connection.SendBatchMultiplexedAsync(encodedBatch, commandCount, cancellationToken);
    }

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
            foreach (RedisConnection candidate in _shared)
            {
                int pending = candidate.PendingCount;
                if (leastBusy is null || pending < leastBusy.PendingCount)
                {
                    leastBusy = candidate;
                }

                // 优先堆到"未达批量阈值且最忙"的连接上，提高合并写命中率。
                if (pending < SharedBatchThreshold && (bestFit is null || pending > bestFit.PendingCount))
                {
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
        await _createGate.WaitAsync(cancellationToken);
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

            var connection = new RedisConnection(EndPoint, multiplexed: true);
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

    public async ValueTask<RedisConnection> RentAsync(CancellationToken cancellationToken = default)
    {
        if (!_limiter.Wait(0, cancellationToken))
        {
            await _limiter.WaitAsync(cancellationToken);
        }
        try
        {
            if (_idleExclusive.TryTake(out RedisConnection? connection) && connection.IsConnected)
            {
                return connection;
            }

            connection = new RedisConnection(EndPoint);
            try
            {
                await connection.ConnectAsync(cancellationToken);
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

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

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
    }
}