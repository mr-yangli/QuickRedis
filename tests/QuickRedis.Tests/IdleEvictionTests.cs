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
        //（晚创建的连接未到阈值会被保留，需等其也超过阈值）。
        await Task.Delay(6000);
        Assert.Equal(0, pool.IdleExclusiveCount);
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
