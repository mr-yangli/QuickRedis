using QuickRedis;
using QuickRedis.Internal;

namespace QuickRedis.Tests;

/// <summary>
/// 空闲连接逐出：突发期撑起的共享/独占连接在 IdleSeconds 空闲后被清扫到 MinPoolSize 下限，
/// 回收后连接池仍正常工作；在用连接（Pick 预留/在途）不被误逐。
/// </summary>
public class IdleEvictionTests
{
    private static string ConnectionString(string extra) =>
        $"127.0.0.1:6379,defaultDatabase=12,maxPoolSize=8,minPoolSize=1,{extra}";

    private static RedisConnectionPool SharedPool(QuickRedisClient client) =>
        ((StandaloneRouter)client.RouterForDiagnostics).Pool;

    [Fact]
    public async Task idle_shared_connections_are_evicted_to_min_pool_size()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(ConnectionString("idleseconds=2"));
        var pool = SharedPool(client);

        // 并发突发撑起多条共享连接（300 条在途同时发出，PendingCount>16 触发扩容）。
        await Task.WhenAll(Enumerable.Range(0, 300).Select(_ => client.GetAsync("evict:probe").AsTask()));
        int afterBurst = pool.SharedConnectionCount;
        Assert.True(afterBurst >= 2, $"突发后共享连接数应 ≥2，实际 {afterBurst}");

        // IdleSeconds=2 + 扫描周期 1s → 等待收敛到 MinPoolSize=1。
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < deadline && pool.SharedConnectionCount > 1)
        {
            await Task.Delay(200);
        }

        Assert.Equal(1, pool.SharedConnectionCount);

        // 回收后连接池仍正常。
        Assert.True(await client.PingAsync());
    }

    [Fact]
    public async Task idle_exclusive_connections_are_all_evicted_after_idle()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(ConnectionString("idleseconds=2"));
        var pool = SharedPool(client);

        // 并发管道走独占连接：撑起多条空闲独占连接。
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
            await client.PipelineAsync(Enumerable.Range(0, 50).Select(i => new[] { "GET", "evict:probe" }).ToArray())));
        Assert.True(pool.IdleExclusiveCount >= 2, $"突发后空闲独占连接数应 ≥2，实际 {pool.IdleExclusiveCount}");

        // 独占连接是突发资源：空闲后全逐出（共享连接已承担 MinPoolSize 预热）。
        // 固定等待 > idle(2s) + 多轮清扫周期(1s)，避免轮询撞上清扫器抽干-回填的瞬时 0
        //（清扫回调里存活连接是先取出、抽干结束后再回填，轮询可能正好落在中间窗口）。
        await Task.Delay(6000);
        Assert.Equal(0, pool.IdleExclusiveCount);
        Assert.True(await client.PingAsync());
    }

    /// <summary>
    /// 回归：清扫回调遇到「比阈值更年轻」的独占连接时必须原样放回并返回。
    /// 早先的实现边 TryTake 边往同一个 ConcurrentBag 里 Add，且 now 取在循环外的固定值，
    /// 条件永不翻转 → 该回调自旋到这条连接超过阈值为止（默认 idleseconds=300，期间每个 tick 再来一个
    /// 自旋线程），表现为单核 100%；旧用例只在连接已超阈值时触发清扫，正好漏掉这一支。
    /// 判据用「回调完整跑完的轮次」而不是连接数：自旋期间连接在取出/放回之间抖动，单次采样不可信。
    /// </summary>
    [Fact]
    public async Task sweep_returns_after_keeping_young_exclusive_connection()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(ConnectionString("idleseconds=3"));
        var pool = SharedPool(client);

        int passesAtStart = pool.SweepPassCount;
        await client.PipelineAsync([["PING"], ["PING"]]);
        Assert.True(pool.IdleExclusiveCount >= 1, $"管道后应有空闲独占连接，实际 {pool.IdleExclusiveCount}");

        // 扫描周期 = clamp(3*200,1000,60000) = 1s。第一轮（≈t1.0）触发时该连接只空闲 ≈0.9s，属"年轻"分支：
        // 回调必须放回并返回，所以 t1.5 时至少完成 1 轮、t2.5 时至少 2 轮，且它还没到该被逐出的时候。
        // 自旋版在这里是 0 轮（第一轮不返回，第二轮还没到点），判别余量是一整轮而不是边界值。
        await Task.Delay(1500);
        Assert.True(
            pool.SweepPassCount >= passesAtStart + 1,
            $"第一轮清扫（连接尚年轻）应完成并返回，实际 {passesAtStart} → {pool.SweepPassCount}（为 0 即回调自旋未返回）"
        );
        Assert.True(
            pool.IdleExclusiveCount >= 1,
            $"未到阈值的独占连接应被清扫放回，实际 {pool.IdleExclusiveCount}"
        );

        await Task.Delay(1000);
        Assert.True(
            pool.SweepPassCount >= passesAtStart + 2,
            $"两轮清扫周期内应各完成一次回调，实际 {passesAtStart} → {pool.SweepPassCount}"
        );

        // 超过阈值后照常逐出，且清扫器仍在继续跑轮次。
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline && (pool.IdleExclusiveCount > 0 || pool.SweepPassCount < passesAtStart + 5))
        {
            await Task.Delay(200);
        }

        Assert.Equal(0, pool.IdleExclusiveCount);
        Assert.True(
            pool.SweepPassCount >= passesAtStart + 5,
            $"清扫器应持续工作（至少再跑 3 轮），实际 {passesAtStart} → {pool.SweepPassCount}"
        );
        Assert.True(await client.PingAsync());
    }

    [Fact]
    public async Task eviction_disabled_when_idle_seconds_is_zero()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(ConnectionString("idleseconds=0"));
        var pool = SharedPool(client);

        await Task.WhenAll(Enumerable.Range(0, 300).Select(_ => client.GetAsync("evict:off").AsTask()));
        int afterBurst = pool.SharedConnectionCount;
        if (afterBurst < 2)
        {
            return; // 池未扩容则无可逐出对象，本用例只需验证不误回收
        }

        await Task.Delay(4000);
        Assert.Equal(afterBurst, pool.SharedConnectionCount);
        Assert.True(await client.PingAsync());
    }
}
