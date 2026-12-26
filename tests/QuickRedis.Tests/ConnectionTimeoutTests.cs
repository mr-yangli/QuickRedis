using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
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

    [Fact]
    public async Task async_watchdog_does_not_fail_replies_that_arrive_before_the_timeout()
    {
        // 看门狗醒来之后必须重看队头：慢命令若在一次巡检间隔内正常完成，拿睡前记下的队头去算
        // "已等多久"会把它误判成超时并判死连接。这里超时 2000 ms → 巡检间隔 500 ms，每条回复压到
        // 1850 ms 才回：第 4 次巡检在 1.5 s 附近看到它、再睡一轮就过了 2 s，旧时序必判超时；
        // 真正的超时判定要求回复晚于 2 s，这里留了 150 ms 余量。连发 3 条，避免单次调度抖动漏检。
        using SlowReplyServer server = new(TimeSpan.FromMilliseconds(1850));
        await using QuickRedisClient client = QuickRedisClient.Standalone(
            $"127.0.0.1:{server.Port},connectTimeout=2000,receiveTimeout=2000,idleseconds=0,maxPoolSize=1");
        for (int i = 0; i < 3; i++)
        {
            Assert.True(await client.PingAsync());
        }

        // 被误判的连接会被悄悄换掉而命令照常成功，异常看不出来；看服务器一共被连了几次。
        Assert.Equal(1, server.Connections);
    }

    /// <summary>收下一条 RESP 命令，压指定时长后回 +PONG（只够 PING 用）。</summary>
    private sealed class SlowReplyServer : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly TimeSpan _delay;
        private readonly ConcurrentBag<TcpClient> _clients = [];
        private readonly CancellationTokenSource _stop = new();

        public SlowReplyServer(TimeSpan delay)
        {
            _delay = delay;
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _ = Task.Run(AcceptLoopAsync);
        }

        public int Port { get; }

        /// <summary>一共被客户端连了几次。</summary>
        public int Connections => _clients.Count;

        private async Task AcceptLoopAsync()
        {
            while (!_stop.IsCancellationRequested)
            {
                try
                {
                    TcpClient client = await _listener.AcceptTcpClientAsync(_stop.Token);
                    _clients.Add(client);
                    _ = Task.Run(() => ServeAsync(client));
                }
                catch (Exception ex) when (_stop.IsCancellationRequested && ex is OperationCanceledException or ObjectDisposedException or SocketException)
                {
                    return;
                }
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            try
            {
                NetworkStream stream = client.GetStream();
                while (!_stop.IsCancellationRequested)
                {
                    // *N\r\n，随后 N 段 $len\r\n正文\r\n
                    int count = int.Parse((await ReadLineAsync(stream))[1..], System.Globalization.CultureInfo.InvariantCulture);
                    for (int i = 0; i < count; i++)
                    {
                        int length = int.Parse((await ReadLineAsync(stream))[1..], System.Globalization.CultureInfo.InvariantCulture);
                        byte[] body = new byte[length + 2];
                        await stream.ReadExactlyAsync(body, _stop.Token);
                    }

                    await Task.Delay(_delay, _stop.Token);
                    await stream.WriteAsync("+PONG\r\n"u8.ToArray(), _stop.Token);
                }
            }
            catch (Exception ex) when (_stop.IsCancellationRequested && ex is OperationCanceledException or ObjectDisposedException or IOException)
            {
                // 停服或客户端先断
            }
            catch (Exception ex) when (ex is IOException or SocketException)
            {
                // 客户端断开
            }
        }

        private async Task<string> ReadLineAsync(NetworkStream stream)
        {
            List<byte> line = [];
            byte[] one = new byte[1];
            while (true)
            {
                await stream.ReadExactlyAsync(one, _stop.Token);
                if (one[0] == (byte)'\n')
                {
                    return Encoding.UTF8.GetString([.. line]).TrimEnd('\r');
                }

                line.Add(one[0]);
            }
        }

        public void Dispose()
        {
            _stop.Cancel();
            foreach (TcpClient client in _clients)
            {
                client.Dispose();
            }

            _listener.Stop();
        }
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
