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
