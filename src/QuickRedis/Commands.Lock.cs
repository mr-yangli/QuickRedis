using System.Globalization;
using System.Text;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    private const int LockRetryBaseMs = 2;
    private const int LockRetryMaxMs = 50;

    /// <summary>同步获取分布式锁；超时返回 null</summary>
    public QuickRedisLock? Acquire(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    ) => AcquireSync(key, lockTimeout, waitTimeout, refreshInterval, cancellationToken);

    /// <summary>异步获取分布式锁；超时返回 null</summary>
    public ValueTask<QuickRedisLock?> AcquireAsync(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    ) => AcquireAsyncCore(key, lockTimeout, waitTimeout, refreshInterval, cancellationToken);

    private QuickRedisLock? AcquireSync(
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
        if (TryAcquireOnceSync(key, token, lockTimeout, cancellationToken))
        {
            return new QuickRedisLock(this, key, token, lockTimeout, refreshInterval);
        }

        if (waitTimeout is TimeSpan zeroWait && zeroWait <= TimeSpan.Zero)
        {
            return null;
        }

        // 无限等待也统一走 linked CTS：不依赖 None 的 WaitHandle 映射到
        // s_neverCanceledSource 这一运行时实现细节（旧 TFM/未来版本行为可能不同），
        // 且真 token 的 WaitHandle 是缓存在调用方 CTS 上的内核对象，不如 linked 干净。
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (waitTimeout is TimeSpan finiteWait)
        {
            linked.CancelAfter(finiteWait);
        }

        CancellationToken retryToken = linked.Token;
        int attempt = 0;
        while (true)
        {
            if (retryToken.WaitHandle.WaitOne(GetRetryDelay(attempt++, waitTimeout)))
            {
                cancellationToken.ThrowIfCancellationRequested();
                return null;
            }

            if (TryAcquireOnceSync(key, token, lockTimeout, cancellationToken))
            {
                return new QuickRedisLock(this, key, token, lockTimeout, refreshInterval);
            }

            if (linked.IsCancellationRequested)
            {
                cancellationToken.ThrowIfCancellationRequested();
                return null;
            }
        }
    }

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
        int attempt = 0;
        while (true)
        {
            try
            {
                await Task.Delay(GetRetryDelay(attempt++, waitTimeout), retryToken);
            }
            catch (OperationCanceledException)
            {
                cancellationToken.ThrowIfCancellationRequested();
                return null;
            }

            if (await TryAcquireOnceAsync(key, token, lockTimeout, cancellationToken))
            {
                return new QuickRedisLock(this, key, token, lockTimeout, refreshInterval);
            }

            if (linked?.IsCancellationRequested == true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                return null;
            }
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
            "SET",
            key,
            token,
            "PX",
            ((long)lockTimeout.TotalMilliseconds).ToString(CultureInfo.InvariantCulture),
            "NX"
        );
        return result.AsValue().ToString().Equals("OK", StringComparison.OrdinalIgnoreCase);
    }

    private ValueTask<bool> TryAcquireOnceAsync(
        string key,
        string token,
        TimeSpan lockTimeout,
        CancellationToken cancellationToken
    ) => SetAsync(key, token, lockTimeout, onlyIfNotExists: true, cancellationToken: cancellationToken);

    // 2ms 起步指数退避 + 25% 抖动，上限 50ms：短临界区释放等待更快，高竞争控制惊群。
    private static TimeSpan GetRetryDelay(int attempt, TimeSpan? waitTimeout)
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
    }
}
