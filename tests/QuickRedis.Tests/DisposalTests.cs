using QuickRedis.Internal;

namespace QuickRedis.Tests;

/// <summary>
/// 释放语义：QuickRedisClient 同时实现 IDisposable 与 IAsyncDisposable，两条路径等价且幂等互斥。
/// 加同步 Dispose 的动机是容器侧——只调 ServiceProvider.Dispose() 的框架（如 Furion 的
/// App.DisposeUnmanagedObjects）遇到仅实现 IAsyncDisposable 的单例会直接抛异常，连接池也不会关闭。
/// </summary>
public class DisposalTests
{
    private static string ConnectionString(string extra = "") =>
        $"127.0.0.1:6379,defaultDatabase=12,maxPoolSize=4{(extra.Length == 0 ? "" : "," + extra)}";

    private static RedisConnectionPool SharedPool(QuickRedisClient client) =>
        ((StandaloneRouter)client.RouterForDiagnostics).Pool;

    [Fact]
    public void client_satisfies_both_disposable_contracts()
    {
        // 构造不建连，可在无服务器环境验证契约本身。
        using QuickRedisClient client = QuickRedisClient.Standalone(ConnectionString());
        Assert.IsAssignableFrom<IDisposable>(client);
        Assert.IsAssignableFrom<IAsyncDisposable>(client);
    }

    [Fact]
    public async Task sync_dispose_closes_shared_connections()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        QuickRedisClient client = QuickRedisClient.Standalone(ConnectionString());
        Assert.True(await client.PingAsync());
        RedisConnectionPool pool = SharedPool(client);
        Assert.True(pool.SharedConnectionCount >= 1, $"PING 后应有共享连接，实际 {pool.SharedConnectionCount}");

        client.Dispose();

        Assert.Equal(0, pool.SharedConnectionCount);
    }

    [Fact]
    public async Task async_dispose_still_closes_shared_connections()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        QuickRedisClient client = QuickRedisClient.Standalone(ConnectionString());
        Assert.True(await client.PingAsync());
        RedisConnectionPool pool = SharedPool(client);

        await client.DisposeAsync();

        Assert.Equal(0, pool.SharedConnectionCount);
    }

    [Fact]
    public async Task dispose_is_idempotent_in_both_orders()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();

        QuickRedisClient syncFirst = QuickRedisClient.Standalone(ConnectionString());
        await syncFirst.PingAsync();
        syncFirst.Dispose();
        await syncFirst.DisposeAsync();
        syncFirst.Dispose();
        Assert.Equal(0, SharedPool(syncFirst).SharedConnectionCount);

        QuickRedisClient asyncFirst = QuickRedisClient.Standalone(ConnectionString());
        await asyncFirst.PingAsync();
        await asyncFirst.DisposeAsync();
        asyncFirst.Dispose();
        Assert.Equal(0, SharedPool(asyncFirst).SharedConnectionCount);
    }

    [Fact]
    public async Task commands_after_sync_dispose_fail_as_disposed()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        QuickRedisClient client = QuickRedisClient.Standalone(ConnectionString());
        await client.PingAsync();

        client.Dispose();

        ObjectDisposedException error = await Assert.ThrowsAsync<ObjectDisposedException>(
            async () => await client.GetAsync("dispose:probe")
        );
        Assert.Contains(nameof(RedisConnectionPool), error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task sync_dispose_closes_exclusive_connections()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        QuickRedisClient client = QuickRedisClient.Standalone(ConnectionString("idleseconds=60"));
        RedisConnectionPool pool = SharedPool(client);

        // 管道走独占连接，归还后停在 idle 集合里（idleseconds=60 保证清扫不会先把它们收走）。
        await client.PipelineAsync([["PING"], ["PING"]]);
        Assert.True(pool.IdleExclusiveCount >= 1, $"管道后应有空闲独占连接，实际 {pool.IdleExclusiveCount}");

        client.Dispose();

        Assert.Equal(0, pool.IdleExclusiveCount);
        Assert.Equal(0, pool.SharedConnectionCount);
    }
}
