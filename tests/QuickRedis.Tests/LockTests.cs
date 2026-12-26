using System.Diagnostics;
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
}
