using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using QuickRedis;

namespace QuickRedis.Tests;

public sealed class ConnectionTimeoutTests
{
    [Fact]
    public void sync_tls_handshake_honors_connect_timeout()
    {
        using SilentTcpServer server = new();
        using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},ssl=true,connectTimeout=250,receiveTimeout=250,idleseconds=0,maxPoolSize=1");

        Stopwatch sw = Stopwatch.StartNew();
        Assert.Throws<TimeoutException>(() => client.Sync.Ping());
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"TLS 握手超时耗时异常：{sw.Elapsed}");
    }

    [Fact]
    public async Task sync_tls_handshake_honors_cancellation()
    {
        using SilentTcpServer server = new();
        using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},ssl=true,connectTimeout=5000,receiveTimeout=250,idleseconds=0,maxPoolSize=1");
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Task.Run(() => client.Sync.Ping(cts.Token)));
    }

    [Fact]
    public async Task async_command_times_out_on_silent_server()
    {
        using SilentTcpServer server = new();
        await using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},connectTimeout=1000,receiveTimeout=250,idleseconds=0,maxPoolSize=1");

        Stopwatch sw = Stopwatch.StartNew();
        await Assert.ThrowsAsync<TimeoutException>(() => client.PingAsync().AsTask());
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"异步命令超时耗时异常：{sw.Elapsed}");
    }

    [Fact]
    public async Task async_handshake_times_out_on_silent_server()
    {
        using SilentTcpServer server = new();
        await using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},password=secret,connectTimeout=1000,receiveTimeout=250,idleseconds=0,maxPoolSize=1");

        Stopwatch sw = Stopwatch.StartNew();
        await Assert.ThrowsAsync<TimeoutException>(() => client.PingAsync().AsTask());
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"异步握手超时耗时异常：{sw.Elapsed}");
    }

    [Fact]
    public async Task async_pipeline_times_out_on_silent_server()
    {
        using SilentTcpServer server = new();
        await using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},connectTimeout=1000,receiveTimeout=250,idleseconds=0,maxPoolSize=1");

        Stopwatch sw = Stopwatch.StartNew();
        await Assert.ThrowsAsync<TimeoutException>(() => client.PipelineAsync([["PING"]]).AsTask());
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"异步管道超时耗时异常：{sw.Elapsed}");
    }

    [Fact]
    public async Task sync_blocking_command_honors_cancellation_on_silent_server()
    {
        using SilentTcpServer server = new();
        using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},connectTimeout=1000,receiveTimeout=5000,idleseconds=0,maxPoolSize=1");
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));

        Stopwatch sw = Stopwatch.StartNew();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Task.Run(() => client.Sync.BLPop(["queue"], 0, cts.Token)));
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"同步阻塞命令取消耗时异常：{sw.Elapsed}");
    }

    [Fact]
    public async Task async_blocking_command_honors_cancellation_on_silent_server()
    {
        using SilentTcpServer server = new();
        await using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},connectTimeout=1000,receiveTimeout=5000,idleseconds=0,maxPoolSize=1");
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));

        Stopwatch sw = Stopwatch.StartNew();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.BLPopAsync(["queue"], 0, cts.Token).AsTask());
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"异步阻塞命令取消耗时异常：{sw.Elapsed}");
    }

    [Fact]
    public async Task dispose_unblocks_inflight_blocking_command_and_limiter_waiters()
    {
        using SilentTcpServer server = new();
        QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},connectTimeout=1000,receiveTimeout=5000,idleseconds=0,maxPoolSize=1");

        Task<Exception?> first = Task.Run(() => Record.Exception(() => client.Sync.BLPop(["queue"], 0)));
        Task<Exception?> second = Task.Run(() => Record.Exception(() => client.Sync.BLPop(["queue"], 0)));
        await Task.Delay(200);
        client.Dispose();

        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(3));
        Assert.NotNull(await first);
        Assert.NotNull(await second);
    }

    private sealed class SilentTcpServer : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly ConcurrentBag<TcpClient> _clients = [];
        private readonly CancellationTokenSource _stop = new();

        public SilentTcpServer()
        {
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _ = Task.Run(AcceptLoopAsync);
        }

        public int Port { get; }

        private async Task AcceptLoopAsync()
        {
            while (!_stop.IsCancellationRequested)
            {
                try
                {
                    TcpClient client = await _listener.AcceptTcpClientAsync(_stop.Token);
                    _clients.Add(client);
                }
                catch
                {
                    return;
                }
            }
        }

        public void Dispose()
        {
            _stop.Cancel();
            _listener.Stop();
            foreach (TcpClient client in _clients)
            {
                client.Dispose();
            }

            _stop.Dispose();
        }
    }
}
