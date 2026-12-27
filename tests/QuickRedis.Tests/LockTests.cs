using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using QuickRedis;

namespace QuickRedis.Tests;

public class LockTests
{
    private static readonly string Prefix = $"qr:lock:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task acquire_is_mutually_exclusive_and_release_is_idempotent()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("exclusive");
        try
        {
            QuickRedisLock? first = await client.AcquireAsync(key, TimeSpan.FromSeconds(5), TimeSpan.Zero);
            Assert.NotNull(first);

            QuickRedisLock? second = await client.AcquireAsync(key, TimeSpan.FromSeconds(5), TimeSpan.Zero);
            Assert.Null(second);

            Assert.True(await first!.ReleaseAsync());
            Assert.False(await first.ReleaseAsync());
            Assert.False(await client.ExistsAsync(key));

            using QuickRedisLock? third = client.Acquire(key, TimeSpan.FromSeconds(5), TimeSpan.Zero);
            Assert.NotNull(third);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task acquire_waits_until_the_owner_releases()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("wait");
        try
        {
            await using QuickRedisLock first = (await client.AcquireAsync(
                key,
                TimeSpan.FromSeconds(5),
                TimeSpan.Zero
            ))!;

            Task<QuickRedisLock?> waiting = client.AcquireAsync(
                key,
                TimeSpan.FromSeconds(5),
                TimeSpan.FromSeconds(2)
            ).AsTask();
            await Task.Delay(100);
            Assert.False(waiting.IsCompleted);

            await first.DisposeAsync();
            await using QuickRedisLock second = (await waiting.WaitAsync(TimeSpan.FromSeconds(1)))!;
            Assert.NotNull(second);
            Assert.True(await client.ExistsAsync(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task acquire_without_wait_timeout_waits_until_the_owner_releases()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("wait-forever");
        try
        {
            await using QuickRedisLock first = (await client.AcquireAsync(
                key,
                TimeSpan.FromSeconds(5),
                TimeSpan.Zero
            ))!;

            Task<QuickRedisLock?> waiting = client.AcquireAsync(
                key,
                TimeSpan.FromSeconds(5)
            ).AsTask();
            await Task.Delay(100);
            Assert.False(waiting.IsCompleted);

            await first.DisposeAsync();
            await using QuickRedisLock second = (await waiting.WaitAsync(TimeSpan.FromSeconds(1)))!;
            Assert.NotNull(second);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task waiting_acquire_wakes_on_release_instead_of_polling()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        // 退避拉到 10 秒：纯轮询的等待方在 5 秒等待期内一次都不会重试，只能靠"同客户端释放"的唤醒拿到锁。
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.LockRetryBase = TimeSpan.FromSeconds(10);
        options.LockRetryMax = TimeSpan.FromSeconds(10);
        await using var client = QuickRedisClient.Create(options);
        string key = K("wake");
        try
        {
            await using QuickRedisLock first = (await client.AcquireAsync(key, TimeSpan.FromSeconds(30), TimeSpan.Zero))!;
            Task<QuickRedisLock?> waiting = client.AcquireAsync(
                key,
                TimeSpan.FromSeconds(30),
                TimeSpan.FromSeconds(5)
            ).AsTask();
            await Task.Delay(200);
            Assert.False(waiting.IsCompleted);

            Assert.True(await first.ReleaseAsync());
            await using QuickRedisLock second = (await waiting.WaitAsync(TimeSpan.FromSeconds(2)))!;
            Assert.NotNull(second);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task waiting_acquire_sync_wakes_on_release_instead_of_polling()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.LockRetryBase = TimeSpan.FromSeconds(10);
        options.LockRetryMax = TimeSpan.FromSeconds(10);
        using var client = QuickRedisClient.Create(options);
        string key = K("wake-sync");
        try
        {
            using QuickRedisLock first = client.Acquire(key, TimeSpan.FromSeconds(30), TimeSpan.Zero)!;
            Task<QuickRedisLock?> waiting = Task.Run(() => client.Acquire(key, TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5)));
            await Task.Delay(200);
            Assert.False(waiting.IsCompleted);

            Assert.True(first.Release());
            using QuickRedisLock? second = await waiting.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.NotNull(second);
        }
        finally
        {
            client.Del(key);
        }
    }

    [Fact]
    public async Task wait_timeout_is_not_bypassed_when_release_wakeup_skips_the_backoff()
    {
        // 旧实现在版本变化分支跳过等待的同时也跳过超时/取消检查：等待超时期间正好有同客户端释放
        // 改变版本时，会再发一次 SET 才发现已超时。这里用假服务端卡住第二次 SET，超时后触发一次
        // 版本递增并放行回复，断言等待方直接返回 null、不再多打一次 SET。
        await VerifyAsync(syncSurface: false);
        await VerifyAsync(syncSurface: true);

        static async Task VerifyAsync(bool syncSurface)
        {
            using ControlledSetServer server = new();
            // 靶无关：使用进程内假 RESP 服务端，不访问共享 Redis 靶。
            RedisOptions options = RedisOptions.Standalone($"127.0.0.1:{server.Port}");
            await using QuickRedisClient client = QuickRedisClient.Create(options);
            string key = K(syncSurface ? "timeout-sync" : "timeout-async");
            Task<QuickRedisLock?> waiting = syncSurface
                ? Task.Run(() => client.Acquire(key, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(100)))
                : client.AcquireAsync(key, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(100)).AsTask();

            await server.SecondSetSeen.WaitAsync(TimeSpan.FromSeconds(5));
            // 等待 100ms 的 waitTimeout 确实到期；3 倍余量避免计时器与线程池调度抖动。
            await Task.Delay(300);
            client.NotifyLockWaiters(key);
            server.ReleaseSecondSet();

            Assert.Null(await waiting.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(2, server.SetCount);
        }
    }

    [Fact]
    public void lock_backoff_options_are_validated()
    {
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.LockRetryBase = TimeSpan.FromMilliseconds(20);
        options.LockRetryMax = TimeSpan.FromMilliseconds(5);
        Assert.Throws<ArgumentException>(() => QuickRedisClient.Create(options));
    }

    [Fact]
    public async Task acquire_watchdog_renews_and_reports_a_lost_lock()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("renew");
        try
        {
            QuickRedisLock handle = (await client.AcquireAsync(
                key,
                TimeSpan.FromMilliseconds(800),
                TimeSpan.Zero,
                TimeSpan.FromMilliseconds(200)
            ))!;

            await Task.Delay(1100);
            Assert.True(await client.ExistsAsync(key));
            Assert.False(handle.IsLost);

            await client.DelAsync(key);
            Task lost = Task.Delay(Timeout.InfiniteTimeSpan, handle.HandleLostToken);
            Task completed = await Task.WhenAny(lost, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(lost, completed);
            Assert.True(handle.IsLost);
            await handle.DisposeAsync();
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task sync_lock_from_inline_continuation_does_not_deadlock()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        // 单条共享连接：普通单发命令的续体可能直接跑在读循环线程。
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string syncKey = K("sync-cont");
        string otherKey = K("sync-other");
        try
        {
            await client.SetAsync(otherKey, "value");

            Task<RedisValue>? delayedGet = null;
            long blockedTicks = 0;
            await client.GetAsync(otherKey).AsTask().ContinueWith(
                _ =>
                {
                    // 同连接另一条 GET 先入队，再同步调用锁：观察读线程被占用的时长。
                    delayedGet = client.GetAsync(otherKey).AsTask();
                    var sw = Stopwatch.StartNew();
                    using QuickRedisLock? handle = client.Acquire(
                        syncKey, TimeSpan.FromSeconds(5), TimeSpan.Zero);
                    Assert.NotNull(handle);
                    blockedTicks = sw.Elapsed.Ticks;
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );

            Assert.NotNull(delayedGet);
            await delayedGet!.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(blockedTicks < TimeSpan.FromSeconds(2).Ticks);
        }
        finally
        {
            await client.DelAsync(syncKey, otherKey);
        }
    }

    [Fact]
    public async Task sync_dispose_with_watchdog_from_inline_continuation_does_not_deadlock()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string trigger = K("watchdog-trigger");
        try
        {
            await client.SetAsync(trigger, "value");
            for (int i = 0; i < 10; i++)
            {
                string key = K($"watchdog-sync:{i}");
                QuickRedisLock handle = (await client.AcquireAsync(
                    key, TimeSpan.FromSeconds(5), TimeSpan.Zero, TimeSpan.FromMilliseconds(10)))!;

                await client.GetAsync(trigger).AsTask().ContinueWith(
                    _ => handle.Dispose(),
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                ).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.False(await client.ExistsAsync(key));
            }
        }
        finally
        {
            await client.DelAsync(trigger);
        }
    }

    [Fact]
    public async Task sync_acquire_without_wait_timeout_waits_until_the_owner_releases()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("sync-wait-forever");
        try
        {
            await using QuickRedisLock first = (await client.AcquireAsync(
                key,
                TimeSpan.FromSeconds(5),
                TimeSpan.Zero
            ))!;

            // 回归：无限等待曾因 CancellationToken.None 的 WaitHandle 永不置位而立即返回 null。
            Task<QuickRedisLock?> waiting = Task.Run(
                () => client.Acquire(key, TimeSpan.FromSeconds(5))
            );
            await Task.Delay(100);
            Assert.False(waiting.IsCompleted);

            await first.DisposeAsync();
            using QuickRedisLock second = (await waiting.WaitAsync(TimeSpan.FromSeconds(2)))!;
            Assert.NotNull(second);
            Assert.True(await client.ExistsAsync(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task sync_infinite_wait_honors_cancellation()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("sync-wait-cancel");
        try
        {
            await using QuickRedisLock first = (await client.AcquireAsync(
                key,
                TimeSpan.FromSeconds(5),
                TimeSpan.Zero
            ))!;

            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                Task.Run(
                    () => client.Acquire(key, TimeSpan.FromSeconds(5), cancellationToken: cts.Token),
                    cts.Token
                ).WaitAsync(TimeSpan.FromSeconds(2))
            );
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task acquire_validates_timeouts_before_connecting()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:1"); // 靶无关：端口 1 不建连，校验先于连接

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            client.AcquireAsync("key", TimeSpan.Zero).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            client.AcquireAsync("key", TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(-1)).AsTask());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            client.AcquireAsync(
                "key",
                TimeSpan.FromSeconds(1),
                refreshInterval: TimeSpan.FromSeconds(1)
            ).AsTask());
    }

    /// <summary>最小假服务端：所有 SET 回 nil，第二次 SET 卡住等测试放行，并记录一共收到几次 SET。</summary>
    private sealed class ControlledSetServer : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly ConcurrentBag<TcpClient> _clients = [];
        private readonly CancellationTokenSource _stop = new();
        private readonly TaskCompletionSource _secondSetSeen = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _releaseSecondSet = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _setCount;

        public ControlledSetServer()
        {
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _ = Task.Run(AcceptLoopAsync);
        }

        public int Port { get; }

        public Task SecondSetSeen => _secondSetSeen.Task;

        public int SetCount => Volatile.Read(ref _setCount);

        public void ReleaseSecondSet() => _releaseSecondSet.TrySetResult();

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
                    string[] command = await ReadCommandAsync(stream);
                    if (command.Length > 0 && string.Equals(command[0], "SET", StringComparison.OrdinalIgnoreCase))
                    {
                        if (Interlocked.Increment(ref _setCount) == 2)
                        {
                            _secondSetSeen.TrySetResult();
                            await _releaseSecondSet.Task.WaitAsync(_stop.Token);
                        }
                    }

                    await stream.WriteAsync("$-1\r\n"u8.ToArray(), _stop.Token);
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException or IOException or SocketException)
            {
                // 停服或客户端断开
            }
        }

        private async Task<string[]> ReadCommandAsync(NetworkStream stream)
        {
            string header = await ReadLineAsync(stream);
            if (header.Length < 2 || header[0] != '*')
            {
                throw new IOException($"意外的 RESP 命令头：{header}");
            }

            int count = int.Parse(header[1..], CultureInfo.InvariantCulture);
            string[] args = new string[count];
            for (int i = 0; i < count; i++)
            {
                string lengthLine = await ReadLineAsync(stream);
                int length = int.Parse(lengthLine[1..], CultureInfo.InvariantCulture);
                byte[] body = new byte[length + 2];
                await stream.ReadExactlyAsync(body, _stop.Token);
                args[i] = Encoding.UTF8.GetString(body, 0, length);
            }

            return args;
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
            ReleaseSecondSet();
            _stop.Cancel();
            foreach (TcpClient client in _clients)
            {
                client.Dispose();
            }

            _listener.Stop();
        }
    }
}
