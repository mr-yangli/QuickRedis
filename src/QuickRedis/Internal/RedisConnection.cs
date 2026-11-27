using System.Buffers;
using System.Collections.Concurrent;
using System.Net.Security;
using System.Net.Sockets;

namespace QuickRedis.Internal;

/// <summary>
/// 单条 TCP 连接：命令通过信号量串行化，保证 RESP 请求/响应一一对应。
/// </summary>
internal sealed class RedisConnection : IAsyncDisposable
{
    private readonly RedisEndPoint _endPoint;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private TcpClient? _client;
    private Stream? _stream;
    private RespReader? _reader;
    private int _disposed;

    public RedisConnection(RedisEndPoint endPoint) => _endPoint = endPoint;

    // TcpClient.Connected 只反映最近一次 IO 的缓存状态；必须叠加 disposed 标记，
    // 否则已释放的连接会被归还池并再次租出。
    public bool IsConnected => Volatile.Read(ref _disposed) == 0 && _client?.Connected == true;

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
    }

    public async ValueTask<RedisResult> SendAskingAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        await AcquireGateAsync(cancellationToken);
        try
        {
            byte[] asking = RespWriter.Encode("ASKING");
            // ASKING 与命令合并为一次写；两条回复按序读，先读掉 ASKING 的 +OK。
            await WriteBatchAsync([asking, command], cancellationToken);
            await _reader!.ReadAsync(cancellationToken);
            return await _reader.ReadAsync(cancellationToken);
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
    /// 只读一条回复（订阅模式下接收服务端推送）。
    /// </summary>
    public async ValueTask<RedisResult> ReadResultAsync(CancellationToken cancellationToken = default)
    {
        await AcquireGateAsync(cancellationToken);
        try
        {
            return await _reader!.ReadAsync(cancellationToken);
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

    public async ValueTask<RedisResult> SendResultAsync(byte[] command, CancellationToken cancellationToken = default)
    {
        await AcquireGateAsync(cancellationToken);
        try
        {
            await WriteAsync(command, cancellationToken);
            return await _reader!.ReadAsync(cancellationToken);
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

            return results;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// 管道合并写：多条已编码命令拼进一块缓冲，一次 write syscall 发出。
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

    private async ValueTask<RedisValue> SendCoreAsync(byte[] command, CancellationToken cancellationToken)
    {
        await WriteAsync(command, cancellationToken);
        return await _reader!.ReadValueAsync(cancellationToken);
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

        _gate.Dispose();
        if (_stream is not null)
        {
            await _stream.DisposeAsync();
        }

        _client?.Dispose();
    }
}

/// <summary>
/// 单个节点的连接池：用完归还，失败的连接直接丢弃。
/// </summary>
internal sealed class RedisConnectionPool(RedisEndPoint endPoint) : IAsyncDisposable
{
    private readonly ConcurrentBag<RedisConnection> _idle = [];
    private readonly SemaphoreSlim _limiter = new(endPoint.MaxPoolSize, endPoint.MaxPoolSize);
    private int _disposed;
    private int _warmed;

    public RedisEndPoint EndPoint { get; } = endPoint;

    public async ValueTask<RedisConnection> RentAsync(CancellationToken cancellationToken = default)
    {
        if (!_limiter.Wait(0, cancellationToken))
        {
            await _limiter.WaitAsync(cancellationToken);
        }
        try
        {
            if (_idle.TryTake(out RedisConnection? connection) && connection.IsConnected)
            {
                WarmupIfNeeded();
                return connection;
            }

            connection = new RedisConnection(EndPoint);
            try
            {
                await connection.ConnectAsync(cancellationToken);
                WarmupIfNeeded();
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

    // 首次租用时后台补齐 MinPoolSize；走正常租/还流程，受 MaxPoolSize 约束。
    private void WarmupIfNeeded()
    {
        if (EndPoint.MinPoolSize > 1 && Interlocked.Exchange(ref _warmed, 1) == 0)
        {
            _ = WarmupAsync();
        }
    }

    private async Task WarmupAsync()
    {
        for (int i = 1; i < EndPoint.MinPoolSize; i++)
        {
            try
            {
                RedisConnection connection = await RentAsync(CancellationToken.None);
                await ReturnAsync(connection);
            }
            catch
            {
                break;
            }
        }
    }

    public async ValueTask ReturnAsync(RedisConnection connection)
    {
        try
        {
            if (connection.IsConnected && Volatile.Read(ref _disposed) == 0)
            {
                _idle.Add(connection);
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

        while (_idle.TryTake(out RedisConnection? connection))
        {
            await connection.DisposeAsync();
        }
    }
}
