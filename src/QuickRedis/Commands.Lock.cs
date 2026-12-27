using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    /// <summary>
    /// 每把锁在本客户端里的等待者登记。争用时等锁的一方先等"这把锁被释放"的脉冲，退避轮询只作兜底：
    /// 同一进程里持有者一释放就立刻重试，而不是等下一个退避点（Windows 上计时器粒度约 15.6 ms，
    /// 要 2 ms 实际等 15 ms 以上）。别的进程释放锁感知不到，仍靠退避轮询。
    /// </summary>
    private readonly ConcurrentDictionary<string, LockWaiters> _lockWaiters = new(StringComparer.Ordinal);

    // 短于一个计时器刻度的同步退避走自旋而不是内核等待，见 <see cref="WaitLockPulse"/>。
    private static readonly TimeSpan LockSpinThreshold = TimeSpan.FromMilliseconds(16);

    /// <summary>某把锁的等待者：每次本客户端释放这把锁，<see cref="Version"/> 加一、当前这代脉冲完成。</summary>
    private sealed class LockWaiters
    {
        private TaskCompletionSource<bool>? _pulse;

        public long Version;

        public int Count;

        public bool Removed;

        /// <summary>当前这一代的脉冲；上一代完成后换新的。</summary>
        public Task Pulse
        {
            get
            {
                lock (this)
                {
                    return (_pulse ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                }
            }
        }

        public void Notify()
        {
            lock (this)
            {
                Interlocked.Increment(ref Version);
                _pulse?.TrySetResult(true);
                _pulse = null;
            }
        }
    }

    private LockWaiters RegisterLockWaiter(string key)
    {
        while (true)
        {
            LockWaiters waiters = _lockWaiters.GetOrAdd(key, static _ => new LockWaiters());
            lock (waiters)
            {
                // 上一个等待者已经把它标成摘除：等字典里真的摘掉后换一个新实例。
                if (waiters.Removed)
                {
                    continue;
                }

                waiters.Count++;
                return waiters;
            }
        }
    }

    private void ReleaseLockWaiter(string key, LockWaiters waiters)
    {
        lock (waiters)
        {
            if (--waiters.Count != 0)
            {
                return;
            }

            waiters.Removed = true;
            // 摘除必须在 waiters 锁内完成：RegisterLockWaiter 在锁内看到 Removed 后会立即重试，
            // 若 Remove 放在锁外，它会在两者之间对着同一个已摘除的实例原地空转。
            ((ICollection<KeyValuePair<string, LockWaiters>>)_lockWaiters).Remove(new(key, waiters));
        }
    }

    /// <summary>这把锁在本客户端被释放（或持有者丢锁）：唤醒所有在等它的等待者。</summary>
    internal void NotifyLockWaiters(string key)
    {
        if (_lockWaiters.TryGetValue(key, out LockWaiters? waiters))
        {
            waiters.Notify();
        }
    }

    /// <summary>同步等一次脉冲：短退避自旋，长退避内核等待；被取消时由调用方判定令牌。</summary>
    private static void WaitLockPulse(Task pulse, TimeSpan delay, CancellationToken cancellationToken)
    {
        if (delay >= LockSpinThreshold)
        {
            try
            {
                // WaitAsync 在脉冲完成或取消时回收内部计时器；不再经 ((IAsyncResult)pulse).AsyncWaitHandle
                // 为每一代脉冲分配一个不受我们管理的内核等待句柄。
                pulse.WaitAsync(delay, cancellationToken).GetAwaiter().GetResult();
            }
            catch (TimeoutException)
            {
            }
            catch (OperationCanceledException)
            {
                // 调用方取消与等待超时由外层分别判定（前者抛 OCE，后者返回 null）。
            }

            return;
        }

        // 内核等待再短也要等满一个计时器刻度，所以短退避自旋到点；每圈让出时间片，不把同核的释放方饿死。
        long until = Stopwatch.GetTimestamp() + (long)(delay.TotalSeconds * Stopwatch.Frequency);
        while (!pulse.IsCompleted && !cancellationToken.IsCancellationRequested && Stopwatch.GetTimestamp() < until)
        {
            Thread.Yield();
        }
    }

    /// <summary>同步获取分布式锁；超时返回 null</summary>
    public QuickRedisLock? Acquire(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ValidateLockTimeouts(lockTimeout, waitTimeout, refreshInterval);
        cancellationToken.ThrowIfCancellationRequested();

        string token = Guid.NewGuid().ToString("N");
        if (TryAcquireOnceSync(key, token, lockTimeout, cancellationToken))
        {
            return new QuickRedisLock(this, key, token, lockTimeout, refreshInterval);
        }

        if (waitTimeout is TimeSpan zeroWait && zeroWait <= TimeSpan.Zero)
        {
            return null;
        }

        // 只有调用方带了有限等待才需要联动 CTS；无限等待直接复用调用方令牌，
        // 不再为每次锁等待额外建一个 CTS/定时器注册（与异步面 AcquireAsyncCore 一致）。
        using var linked = waitTimeout.HasValue
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
            : null;
        if (waitTimeout is TimeSpan finiteWait)
        {
            linked!.CancelAfter(finiteWait);
        }

        CancellationToken retryToken = linked?.Token ?? cancellationToken;
        LockWaiters waiters = RegisterLockWaiter(key);
        try
        {
            int attempt = 0;
            long version = Volatile.Read(ref waiters.Version);
            while (true)
            {
                // 版本变化分支会跳过下面的等待与检查，这里统一兜底：超时回 null，用户取消抛 OCE。
                if (retryToken.IsCancellationRequested)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    return null;
                }

                if (TryAcquireOnceSync(key, token, lockTimeout, cancellationToken))
                {
                    return new QuickRedisLock(this, key, token, lockTimeout, refreshInterval);
                }

                // 先登记这一代脉冲，再看版本：这次尝试期间（或之后）锁被本客户端释放过就不退避，立刻再试。
                Task pulse = waiters.Pulse;
                if (Volatile.Read(ref waiters.Version) == version)
                {
                    WaitLockPulse(pulse, GetRetryDelay(attempt++, waitTimeout), retryToken);
                    cancellationToken.ThrowIfCancellationRequested();
                    if (linked is not null && linked.IsCancellationRequested)
                    {
                        return null;
                    }
                }

                version = Volatile.Read(ref waiters.Version);
            }
        }
        finally
        {
            ReleaseLockWaiter(key, waiters);
        }
    }

    /// <summary>异步获取分布式锁；超时返回 null</summary>
    public ValueTask<QuickRedisLock?> AcquireAsync(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    ) => AcquireAsyncCore(key, lockTimeout, waitTimeout, refreshInterval, cancellationToken);

    private async ValueTask<QuickRedisLock?> AcquireAsyncCore(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout,
        TimeSpan? refreshInterval,
        CancellationToken cancellationToken
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ValidateLockTimeouts(lockTimeout, waitTimeout, refreshInterval);
        cancellationToken.ThrowIfCancellationRequested();

        string token = Guid.NewGuid().ToString("N");
        if (await TryAcquireOnceAsync(key, token, lockTimeout, cancellationToken))
        {
            return new QuickRedisLock(this, key, token, lockTimeout, refreshInterval);
        }

        if (waitTimeout is TimeSpan zeroWait && zeroWait <= TimeSpan.Zero)
        {
            return null;
        }

        using var linked = waitTimeout.HasValue
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
            : null;
        if (waitTimeout is TimeSpan finiteWait)
        {
            linked!.CancelAfter(finiteWait);
        }

        CancellationToken retryToken = linked?.Token ?? cancellationToken;
        LockWaiters waiters = RegisterLockWaiter(key);
        try
        {
            int attempt = 0;
            long version = Volatile.Read(ref waiters.Version);
            while (true)
            {
                // 口径同同步面：版本变化分支也要先看等待超时/用户取消。
                if (retryToken.IsCancellationRequested)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    return null;
                }

                if (await TryAcquireOnceAsync(key, token, lockTimeout, cancellationToken))
                {
                    return new QuickRedisLock(this, key, token, lockTimeout, refreshInterval);
                }

                // 口径同同步面：先登记脉冲再看版本；退避与脉冲谁先到就谁把等待结束。
                Task pulse = waiters.Pulse;
                if (Volatile.Read(ref waiters.Version) == version)
                {
                    try
                    {
                        // 脉冲先到就立刻结束等待并回收计时器；超时抛 TimeoutException，取消抛 OCE。
                        await pulse.WaitAsync(GetRetryDelay(attempt++, waitTimeout), retryToken);
                    }
                    catch (TimeoutException)
                    {
                    }
                    catch (OperationCanceledException)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        return null;
                    }
                }

                version = Volatile.Read(ref waiters.Version);
            }
        }
        finally
        {
            ReleaseLockWaiter(key, waiters);
        }
    }

    private bool TryAcquireOnceSync(
        string key,
        string token,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken
    )
    {
        RedisResult result = ExecuteInputsSync(
            key,
            true,
            cancellationToken,
            ["SET", key, token, "PX", ((long)lockTimeout.TotalMilliseconds).ToString(CultureInfo.InvariantCulture), "NX"]
        );
        return result.AsValue().AsSpan.SequenceEqual("OK"u8);
    }

    private ValueTask<bool> TryAcquireOnceAsync(
        string key,
        string token,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken
    ) => SetAsync(key, token, lockTimeout, onlyIfNotExists: true, cancellationToken: cancellationToken);

    // 指数退避 + 25% 抖动：短临界区释放等待更快，高竞争控制惊群。
    private TimeSpan GetRetryDelay(int attempt, TimeSpan? waitTimeout)
    {
        double milliseconds = Math.Min(
            LockRetryBaseMs * Math.Pow(2, Math.Min(attempt, 6)),
            LockRetryMaxMs
        );
        milliseconds *= 0.75 + (Random.Shared.NextDouble() * 0.5);
        TimeSpan delay = TimeSpan.FromMilliseconds(Math.Max(0.1, milliseconds));
        return waitTimeout.HasValue && waitTimeout.Value < delay ? waitTimeout.Value : delay;
    }

    private static void ValidateLockTimeouts(
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout,
        TimeSpan? refreshInterval
    )
    {
        if (lockTimeout.TotalMilliseconds < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(lockTimeout), "锁过期时间必须至少为 1 毫秒。");
        }

        if (waitTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(waitTimeout), "等待超时不能为负数。");
        }

        if (refreshInterval is TimeSpan refresh
            && (refresh.TotalMilliseconds < 1 || refresh >= lockTimeout))
        {
            throw new ArgumentOutOfRangeException(
                nameof(refreshInterval),
                "续期间隔必须至少为 1 毫秒且小于锁过期时间。"
            );
        }
    }
}

internal static class QuickRedisLockScripts
{
    internal const string Refresh = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('pexpire', KEYS[1], ARGV[2])
        end
        return 0
        """;

    internal const string Release = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        end
        return 0
        """;

    internal static readonly byte[] RefreshBytes = Encoding.UTF8.GetBytes(Refresh);
    internal static readonly byte[] ReleaseBytes = Encoding.UTF8.GetBytes(Release);
}

/// <summary>分布式锁句柄：属主令牌 + 可选看门狗</summary>
public sealed class QuickRedisLock : IAsyncDisposable, IDisposable
{
    private readonly QuickRedisClient _client;
    private readonly string _token;
    private readonly string _lockTimeoutText;
    private readonly CancellationTokenSource? _stopRenew;
    private readonly CancellationTokenSource _lost = new();
    private readonly Task? _renewTask;
    private int _disposed;

    internal QuickRedisLock(
        QuickRedisClient client,
        string key,
        string token,
        TimeSpan lockTimeout,
        TimeSpan? refreshInterval
    )
    {
        _client = client;
        Key = key;
        _token = token;
        _lockTimeoutText = ((long)lockTimeout.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);

        if (refreshInterval is TimeSpan refresh)
        {
            _stopRenew = new CancellationTokenSource();
            _renewTask = Task.Run(() => RenewLoopAsync(refresh, _stopRenew.Token));
        }
    }

    /// <summary>锁的键名</summary>
    public string Key { get; }

    /// <summary>锁被夺走或续期失败时取消的令牌</summary>
    public CancellationToken HandleLostToken => _lost.Token;

    /// <summary>锁是否已丢失</summary>
    public bool IsLost => _lost.IsCancellationRequested;

    /// <summary>续期锁的过期时间（看门狗内部亦调用）</summary>
    public async ValueTask<bool> RefreshAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _disposed) != 0 || IsLost)
        {
            return false;
        }

        RedisValue result = await _client.EvalPreEncodedAsync(
            Key,
            QuickRedisLockScripts.RefreshBytes,
            cancellationToken,
            _token,
            _lockTimeoutText
        );
        bool refreshed = result.ToInt64() == 1;
        if (!refreshed)
        {
            SignalLost();
        }

        return refreshed;
    }

    /// <summary>校验属主后释放锁</summary>
    public ValueTask<bool> ReleaseAsync(CancellationToken cancellationToken = default) =>
        ReleaseAsyncCore(cancellationToken);

    /// <summary>同步释放（属主校验）；重复释放返回 false。</summary>
    public bool Release(CancellationToken cancellationToken = default) => ReleaseSync(cancellationToken);

    /// <summary>异步释放锁（属主校验后删键）并停止看门狗</summary>
    public async ValueTask DisposeAsync()
    {
        await ReleaseAsync();
    }

    /// <summary>同步释放锁（属主校验后删键）并停止看门狗</summary>
    public void Dispose()
    {
        ReleaseSync();
    }

    private async ValueTask<bool> ReleaseAsyncCore(CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return false;
        }

        await StopRenewalAsync();
        RedisValue result = await _client.EvalPreEncodedAsync(
            Key,
            QuickRedisLockScripts.ReleaseBytes,
            cancellationToken,
            _token
        );
        bool released = result.ToInt64() == 1;
        _lost.Dispose();
        _client.NotifyLockWaiters(Key);
        return released;
    }

    private bool ReleaseSync(CancellationToken cancellationToken = default)
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return false;
        }

        StopRenewalSync();
        RedisValue result = _client.EvalPreEncodedSync(
            Key,
            QuickRedisLockScripts.ReleaseBytes,
            cancellationToken,
            _token
        );
        bool released = result.ToInt64() == 1;
        _lost.Dispose();
        _client.NotifyLockWaiters(Key);
        return released;
    }

    private async Task RenewLoopAsync(TimeSpan refreshInterval, CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(refreshInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken))
            {
                if (!await RefreshAsync(cancellationToken))
                {
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch
        {
            SignalLost();
        }
    }

    private async ValueTask StopRenewalAsync()
    {
        if (_stopRenew is null)
        {
            return;
        }

        _stopRenew.Cancel();
        if (_renewTask is not null)
        {
            try
            {
                // 看门狗正常会随取消快速退出；等待设上限，悬住的续期任务不阻塞释放。
                await _renewTask.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch
            {
                // 超时或任务异常都按已尽力收尾处理
            }
        }

        if (_renewTask is null || _renewTask.IsCompleted)
        {
            _stopRenew.Dispose();
        }
        else
        {
            _ = _renewTask.ContinueWith(
                static (_, state) => ((CancellationTokenSource)state!).Dispose(),
                _stopRenew,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
        }
    }

    private void StopRenewalSync()
    {
        if (_stopRenew is null)
        {
            return;
        }

        _stopRenew.Cancel();
        if (_renewTask is null)
        {
            _stopRenew.Dispose();
        }
        else
        {
            // 不能在这里阻塞等待：看门狗可能正在共享连接上续期，而调用线程恰是读循环线程。
            // 属主校验脚本保证并发续期/释放安全；任务结束后再释放 CTS。
            _ = _renewTask.ContinueWith(
                static (_, state) => ((CancellationTokenSource)state!).Dispose(),
                _stopRenew,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
        }
    }

    private void SignalLost()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        try
        {
            _lost.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        // 持有者丢了锁：等这把锁的一方可以马上再试。
        _client.NotifyLockWaiters(Key);
    }
}
