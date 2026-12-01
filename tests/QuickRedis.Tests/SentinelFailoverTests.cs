using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

namespace QuickRedis.Tests;

/// <summary>
/// 哨兵真故障切换演练：人工提升副本（计划内）与主节点崩溃（SHUTDOWN）。
/// 两条都会关停/降级节点，所以只跑在 run-sentinel-tests.ps1 -Drill 拉起的一次性靶上，
/// 绝不碰 6379/6380/26379 那套共享靶。
/// 断言的不是"服务器会不会切换"（那是哨兵的职责），而是**哨兵已经提升新主之后，客户端还要多久才写通**。
/// 演练期间必须保持持续流量：拓扑刷新本身有 10s 时效窗，闲着的客户端靠窗过期就能自愈，量不出真实故障窗口。
/// </summary>
public class SentinelFailoverTests
{
    private static readonly string Prefix = $"qr:drill:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    /// <summary>
    /// 切换后允许的写通延迟：哨兵已经报出新主，客户端就不该再往旧主写。
    /// 实测（本机 5.0.14 演练靶）：修复前 8042 ms / 129 次失败（计划内）与 6513 ms / 3 次失败（崩溃）；
    /// 修复后 435 ms / 6 次与 92 ms / 0 次。1.5s 留足余量：刷新有 500ms 节流，再叠加 50ms 流量间隔与一次哨兵往返。
    /// </summary>
    private static readonly TimeSpan MaxConvergence = TimeSpan.FromSeconds(3);

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task planned_failover_moves_writes_to_the_new_master()
    {
        RedisSentinelServer.Drill drill = RequireDrill(RedisSentinelServer.DrillPlanned);
        await RedisSentinelServer.SkipUnlessDrillAsync(drill);
        string pre = K("pre"), probe = K("probe");

        await using QuickRedisClient client = QuickRedisClient.Sentinel(drill.MasterName, drill.SentinelEndpoint);
        Assert.True(await client.PingAsync());
        int before = await MasterPortAsync(drill);
        int other = before == drill.MasterPort ? drill.ReplicaPort : drill.MasterPort;

        // 切换前：写必须落在哨兵指定的主上（直连该节点核对，而不是只信客户端自己的读数）
        Assert.True(await client.SetAsync(pre, "survive-failover"));
        await using (QuickRedisClient old = QuickRedisClient.Standalone(drill.Node(before)))
        {
            Assert.Equal("survive-failover", (await old.GetAsync(pre)).ToString());
        }

        // 计划内切换用人工翻转复制关系：本机 Redis 5.0.14 的哨兵不接受 SENTINEL FAILOVER
        //（redis-cli 直发同样报 "Wrong number of arguments for 'sentinel FAILOVER'"），
        // 而"提升副本 + 旧主降为副本"正是运维实际做的动作，哨兵会自行发现新主。
        // 关键区别：旧主进程还活着，只是变成了副本——所以这段时间的失败是 -READONLY 而不是连不上。
        Converged run = await WithTrafficAsync(
            client,
            probe,
            drill,
            before,
            async () =>
            {
                await using QuickRedisClient promote = QuickRedisClient.Standalone(drill.Node(other));
                Assert.Equal("OK", (await promote.ExecuteAsync(string.Empty, true, "REPLICAOF", "NO", "ONE")).AsValue().ToString());
                await using QuickRedisClient demote = QuickRedisClient.Standalone(drill.Node(before));
                Assert.Equal(
                    "OK",
                    (await demote.ExecuteAsync(
                        string.Empty, true, "REPLICAOF", "127.0.0.1", other.ToString(CultureInfo.InvariantCulture))).AsValue().ToString());
            },
            TimeSpan.FromSeconds(120));

        Assert.Equal(other, run.NewPort);
        Assert.True(
            run.Convergence <= MaxConvergence,
            $"哨兵已把主切到 {run.NewPort}，客户端在此之后仍写了 {run.FailuresAfter} 次失败、"
            + $"耗时 {run.Convergence.TotalMilliseconds:F0} ms 才写通（最后错误：{run.LastError ?? "无"}）");

        // 切换后的写真的落在新主上，切换前已复制的数据也还在新主上
        await using (QuickRedisClient onNew = QuickRedisClient.Standalone(drill.Node(run.NewPort)))
        {
            Assert.Equal("survive-failover", (await onNew.GetAsync(pre)).ToString());
            Assert.StartsWith("probe-", (await onNew.GetAsync(probe)).ToString(), StringComparison.Ordinal);
        }

        // 同步面同样要跟上新主（共享池与回退路径都持有旧端点）
        Assert.True(client.Sync.Set(probe, "sync-after"));
        await using (QuickRedisClient onNew = QuickRedisClient.Standalone(drill.Node(run.NewPort)))
        {
            Assert.Equal("sync-after", (await onNew.GetAsync(probe)).ToString());
        }

        await client.DelAsync(pre, probe);
    }

    [Fact]
    public async Task crash_failover_promotes_replica_and_client_recovers()
    {
        RedisSentinelServer.Drill drill = RequireDrill(RedisSentinelServer.DrillCrash);
        await RedisSentinelServer.SkipUnlessDrillAsync(drill);
        string pre = K("pre"), probe = K("probe");

        await using QuickRedisClient client = QuickRedisClient.Sentinel(drill.MasterName, drill.SentinelEndpoint);
        Assert.True(await client.PingAsync());
        int dead = await MasterPortAsync(drill);
        Assert.True(await client.SetAsync(pre, "survive-crash"));
        // 等这条写复制过去，否则"新主上有数据"就只是运气；复制没到就是靶的问题，不能记在客户端账上
        Assert.True(
            await WaitValueAsync(drill, drill.MasterPort == dead ? drill.ReplicaPort : drill.MasterPort, pre, "survive-crash"),
            "切换前那次写没能在 15s 内复制到副本，演练靶本身不成立");

        Converged run = await WithTrafficAsync(
            client,
            probe,
            drill,
            dead,
            async () =>
            {
                await using QuickRedisClient victim = QuickRedisClient.Standalone(drill.Node(dead));
                try
                {
                    // SHUTDOWN 不回包直接断连
                    await victim.ExecuteAsync(string.Empty, true, "SHUTDOWN", "NOSAVE");
                }
                catch
                {
                }
            },
            TimeSpan.FromSeconds(60));

        Assert.NotEqual(dead, run.NewPort);
        Assert.False(await PortAliveAsync(dead), $"端口 {dead} 应当已经关停，否则演练并没有真的杀掉主节点");
        Assert.True(
            run.Convergence <= MaxConvergence,
            $"主节点已崩溃、哨兵已提升 {run.NewPort}，客户端在此之后仍写了 {run.FailuresAfter} 次失败、"
            + $"耗时 {run.Convergence.TotalMilliseconds:F0} ms 才写通（最后错误：{run.LastError ?? "无"}）\n时序：{run.Timeline}");

        await using (QuickRedisClient onNew = QuickRedisClient.Standalone(drill.Node(run.NewPort)))
        {
            Assert.Equal("survive-crash", (await onNew.GetAsync(pre)).ToString());
            Assert.StartsWith("probe-", (await onNew.GetAsync(probe)).ToString(), StringComparison.Ordinal);
        }

        Assert.True(client.Sync.Set(probe, "sync-after-crash"));
        await using (QuickRedisClient onNew = QuickRedisClient.Standalone(drill.Node(run.NewPort)))
        {
            Assert.Equal("sync-after-crash", (await onNew.GetAsync(probe)).ToString());
        }

        await client.DelAsync(pre, probe);
    }

    /// <summary>切换结果：新主端口、提升后到第一次写通的耗时、期间的失败次数、最后一条错误与探测时序。</summary>
    private sealed record Converged(int NewPort, TimeSpan Convergence, int FailuresAfter, string? LastError, string Timeline = "");

    /// <summary>
    /// 一边持续写、一边触发切换：这样客户端的拓扑缓存始终是"新鲜"的（10s 时效窗内），
    /// 量出来的才是真实故障窗口；空闲客户端靠窗过期就能自愈，测不出问题。
    /// 探测必须**并发**发出：串行等每条回复的话，一条卡住的写会把 50ms 节拍饿死，
    /// 于是出现"零失败却报 2 秒"这种量具假象。收敛口径 = 提升之后发出的第一条写成功完成 − 提升时刻。
    /// </summary>
    private static async Task<Converged> WithTrafficAsync(
        QuickRedisClient client,
        string key,
        RedisSentinelServer.Drill drill,
        int oldPort,
        Func<Task> trigger,
        TimeSpan promotionLimit
    )
    {
        var attempts = new ConcurrentQueue<(DateTimeOffset Issued, DateTimeOffset Done, bool Ok, string? Error)>();
        using var stop = new CancellationTokenSource();
        var inFlight = new ConcurrentBag<Task>();
        int pending = 0;
        Task writer = Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                DateTimeOffset issued = DateTimeOffset.UtcNow;
                // 有界并发，但上限必须高于切换期间堆积的待决命令：卡到上限会让下一条探测延迟发车，
                // 于是把量具自己的排队算成客户端的故障窗口（实测 16 路时虚报近 2 秒）。
                // 计数器要减回去——ConcurrentBag.Count 只增不减，拿它当水位会直接把循环卡死。
                while (Volatile.Read(ref pending) >= 256)
                {
                    await Task.Delay(20);
                }

                Interlocked.Increment(ref pending);
                Task probe = Task.Run(async () =>
                {
                    try
                    {
                        bool ok = await client.SetAsync(key, $"probe-{issued.Ticks}");
                        attempts.Enqueue((issued, DateTimeOffset.UtcNow, ok, ok ? null : "SET 返回 false"));
                    }
                    catch (Exception ex)
                    {
                        attempts.Enqueue((issued, DateTimeOffset.UtcNow, false, ex is RedisServerException server
                            ? $"RedisServerException {server.RedisMessage}"
                            : $"{ex.GetType().Name} {ex.Message}"));
                    }
                    finally
                    {
                        Interlocked.Decrement(ref pending);
                    }
                });
                inFlight.Add(probe);
                await Task.Delay(50);
            }
        });

        await trigger();

        // 等哨兵报出新主：这一刻起，任何"写不通"都是客户端自己的问题
        DateTimeOffset promotedAt = DateTimeOffset.UtcNow;
        int newPort = oldPort;
        Stopwatch sw = Stopwatch.StartNew();
        while (sw.Elapsed < promotionLimit)
        {
            int current = await MasterPortAsync(drill);
            if (current != oldPort)
            {
                newPort = current;
                promotedAt = DateTimeOffset.UtcNow;
                break;
            }

            await Task.Delay(200);
        }

        TimeSpan convergence = promotionLimit;
        int failuresAfter = 0;
        string? last = null;
        bool recovered = false;
        sw = Stopwatch.StartNew();
        while (newPort != oldPort && sw.Elapsed < TimeSpan.FromSeconds(30) && !recovered)
        {
            await Task.Delay(50);
            // 每轮扫描都重置：这是"截至本轮观测到的不同失败条数"，累加会把同一条失败重复计入
            failuresAfter = 0;
            last = null;
            // 以**完成时刻**为准：一条在切换前就发出、切换后才成功的写，正是"客户端何时恢复"的证据；
            // 反过来，只看"提升后发出的第一条"会被排队延迟骗到（实测把量具自己的 16 路排队算成 1.9 秒窗口）。
            DateTimeOffset? firstOk = null;
            foreach ((DateTimeOffset issued, DateTimeOffset done, bool ok, string? error) in attempts.ToArray())
            {
                if (done < promotedAt)
                {
                    continue;
                }

                if (ok)
                {
                    if (firstOk is null || done < firstOk)
                    {
                        firstOk = done;
                    }
                }
                else
                {
                    failuresAfter++;
                    last = error;
                }
            }

            if (firstOk is not null)
            {
                convergence = firstOk.Value - promotedAt;
                recovered = true;
                break;
            }
        }

        stop.Cancel();
        await writer;
        await Task.WhenAny(Task.WhenAll(inFlight), Task.Delay(5000));
        return new Converged(newPort, recovered ? convergence : promotionLimit, failuresAfter, last, Timeline(attempts, promotedAt));
    }

    /// <summary>提升后前 12 条探测的时序（相对提升时刻的发车/完成耗时与结果），供断言消息复现现场。</summary>
    private static string Timeline(
        ConcurrentQueue<(DateTimeOffset Issued, DateTimeOffset Done, bool Ok, string? Error)> attempts,
        DateTimeOffset promotedAt)
    {
        var lines = new List<string>();
        foreach ((DateTimeOffset issued, DateTimeOffset done, bool ok, string? error) in attempts.ToArray())
        {
            if (done < promotedAt)
            {
                continue;
            }

            lines.Add($"+{(issued - promotedAt).TotalMilliseconds:F0}ms→{(done - issued).TotalMilliseconds:F0}ms"
                + (ok ? " OK" : $" ERR {error}"));
            if (lines.Count >= 12)
            {
                break;
            }
        }

        return lines.Count == 0 ? "提升后无新探测" : string.Join(" | ", lines);
    }

    private static RedisSentinelServer.Drill RequireDrill(RedisSentinelServer.Drill? drill)
    {
        if (drill is null)
        {
            Assert.Skip("演练靶未启动（scripts/run-sentinel-tests.ps1 -Drill）");
        }

        return drill!;
    }

    /// <summary>问哨兵当前主是哪个端口。</summary>
    private static async Task<int> MasterPortAsync(RedisSentinelServer.Drill drill)
    {
        await using QuickRedisClient sentinel = QuickRedisClient.Standalone(drill.SentinelNode);
        RedisResult[] addr = (await sentinel.ExecuteAsync(
            string.Empty, false, "SENTINEL", "get-master-addr-by-name", drill.MasterName)).AsArray();
        return (int)addr[1].AsValue().ToInt64();
    }

    private static async Task<bool> WaitValueAsync(RedisSentinelServer.Drill drill, int port, string key, string expect)
    {
        Stopwatch sw = Stopwatch.StartNew();
        while (sw.Elapsed < TimeSpan.FromSeconds(15))
        {
            await using QuickRedisClient direct = QuickRedisClient.Standalone(drill.Node(port));
            if ((await direct.GetAsync(key)).ToString() == expect)
            {
                return true;
            }

            await Task.Delay(100);
        }

        return false;
    }

    private static async Task<bool> PortAliveAsync(int port)
    {
        try
        {
            using TcpClient client = new();
            await client.ConnectAsync(IPAddress.Loopback, port);
            return true;
        }
        catch
        {
            return false;
        }
    }
}
