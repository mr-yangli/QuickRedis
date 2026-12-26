using System.Reflection;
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
        RedisTestServer.With($"maxPoolSize=4{(extra.Length == 0 ? string.Empty : "," + extra)}");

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
        // 命令面现在先查客户端自己的释放标记：报错主体是客户端，而不是"某个池被释放了"这种间接线索
        Assert.Contains(nameof(QuickRedisClient), error.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// 回归（审查 #16）：释放之后发命令不得把拓扑整份重建。以前只有池自己报 ObjectDisposedException，
    /// 而路由器的 ResolveAsync 会重新发现并新建池——这些新池再没人持有，二次 Dispose 又被幂等门挡掉。
    /// </summary>
    [Fact]
    public async Task disposed_client_does_not_rebuild_the_topology()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        QuickRedisClient client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);
        Assert.True(await client.PingAsync());
        ClusterRouter router = (ClusterRouter)client.RouterForDiagnostics;
        Assert.True(router.PoolCountForDiagnostics >= 1, "运行期间应至少持有一个节点池");

        await client.DisposeAsync();
        Assert.Equal(0, router.PoolCountForDiagnostics);

        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await client.GetAsync("dispose:probe"));
        Assert.Equal(0, router.PoolCountForDiagnostics);
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await client.SetAsync("dispose:probe", "1"));
        Assert.Equal(0, router.PoolCountForDiagnostics);
    }

    [Fact]
    public async Task disposed_cluster_client_rejects_direct_router_entry_points()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        QuickRedisClient client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);
        Assert.True(await client.PingAsync());
        ClusterRouter router = (ClusterRouter)client.RouterForDiagnostics;

        await client.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.PipelineAsync([["PING"]]).AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.BeginTransactionAsync().AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.ScriptLoadAllMastersAsync("return 1").AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.ClusterCountKeysInSlotAsync(0).AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            client.ShardSubscribeAsync("dispose:shard", static (_, _) => { }).AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            client.SubscribeAndWaitAsync(["dispose:channel"], static (_, _) => { }).AsTask());
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
        {
            await foreach (string _ in client.ScanKeysAsync())
            {
            }
        });

        Assert.Throws<ObjectDisposedException>(() => client.Sync.Pipeline([["PING"]]));
        Assert.Throws<ObjectDisposedException>(() => client.Sync.BeginTransaction());
        Assert.Throws<ObjectDisposedException>(() => client.Sync.ScriptLoadAllMasters("return 1"));
        Assert.Throws<ObjectDisposedException>(() => client.Sync.ScanKeys());
        Assert.Throws<ObjectDisposedException>(() => client.Sync.ClusterCountKeysInSlot(0));
        Assert.Equal(0, router.PoolCountForDiagnostics);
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

    /// <summary>
    /// 回归（审查 #15）：同步释放必须唤醒读写循环。旧实现只 Dispose 了 CTS 与信号量——
    /// 两者都不会叫醒已挂在 WaitAsync 上的等待者——于是"容器只调同步 Dispose"这条路径上，
    /// 每条多路复用连接都留下一个永久挂起的任务（连接数看起来是 0，任务还在）。
    /// </summary>
    [Fact]
    public async Task sync_dispose_wakes_the_multiplexed_loops()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using QuickRedisClient client = QuickRedisClient.Standalone(ConnectionString());
        Assert.True(await client.PingAsync());
        // 并发压一下：空闲单发走的是调用方直写的内联路径，写循环可能压根没启动，
        // 那样本用例就只是在测"没有任务要唤醒"，毫无意义。
        await Task.WhenAll(Enumerable.Range(0, 16).Select(i => client.SetAsync($"dispose:loop-{i}", "v").AsTask()));
        await client.DelAsync([.. Enumerable.Range(0, 16).Select(i => $"dispose:loop-{i}")]);

        RedisConnectionPool pool = ((StandaloneRouter)client.RouterForDiagnostics).Pool;
        var shared = (System.Collections.IList)typeof(RedisConnectionPool)
            .GetField("_shared", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(pool)!;
        FieldInfo ctsField = typeof(RedisConnection).GetField("_loopCts", BindingFlags.Instance | BindingFlags.NonPublic)!;

        // 先抓令牌副本（CTS 一旦 Dispose 就再也读不到状态）：本用例要钉的正是"同步释放有没有取消循环"，
        // 而不是"循环任务有没有被调度完"——后者在全量并发下受线程池排队影响，测出来是假 flake。
        var tokens = shared.Cast<RedisConnection>()
            .Select(c => ((CancellationTokenSource)ctsField.GetValue(c)!).Token)
            .ToArray();
        Assert.NotEmpty(tokens);
        Assert.All(tokens, token => Assert.False(token.IsCancellationRequested, "释放前令牌不应已取消"));

        client.Dispose();

        Assert.All(tokens, token => Assert.True(token.IsCancellationRequested, "同步释放没有取消循环令牌：读写循环会被留在 WaitAsync 上永久挂起"));
    }

    /// <summary>
    /// 池释放必须中断已租出的独占连接，同步、异步两条释放路径都一样：持有方可能正阻塞在
    /// BLPOP 这类命令的读上，不去关它的传输，这次读就永远等不到回复。
    /// 在租登记从 ConcurrentDictionary 换成加锁 HashSet（去掉逐次租还的节点分配）后，这条语义由本用例钉住。
    /// </summary>
    [Fact]
    public async Task dispose_aborts_rented_exclusive_connections()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        QuickRedisClient syncDisposed = QuickRedisClient.Standalone(ConnectionString("idleseconds=0"));
        QuickRedisClient asyncDisposed = QuickRedisClient.Standalone(ConnectionString("idleseconds=0"));
        try
        {
            RedisConnectionPool syncPool = SharedPool(syncDisposed);
            RedisConnectionPool asyncPool = SharedPool(asyncDisposed);
            RedisConnection syncRented = syncPool.RentSync();
            RedisConnection asyncRented = await asyncPool.RentAsync();
            Assert.True(syncRented.IsConnected, "租出的独占连接应当可用");
            Assert.True(asyncRented.IsConnected, "租出的独占连接应当可用");

            syncDisposed.Dispose();
            await asyncDisposed.DisposeAsync();

            Assert.True(syncRented.IsFaulted, "同步释放没有中断在租的独占连接");
            Assert.True(asyncRented.IsFaulted, "异步释放没有中断在租的独占连接");

            // 被中断的连接归还后按故障处理，不得回到空闲集。
            syncPool.ReturnSync(syncRented);
            await asyncPool.ReturnAsync(asyncRented);
            Assert.Equal(0, syncPool.IdleExclusiveCount);
            Assert.Equal(0, asyncPool.IdleExclusiveCount);
        }
        finally
        {
            syncDisposed.Dispose();
            await asyncDisposed.DisposeAsync();
        }
    }

    /// <summary>
    /// 中断要真的能把阻塞读叫醒：持有方正卡在 BLPOP 0 的读上时释放池，这次读必须以异常收场，
    /// 而不是永远挂着（锁看门狗、订阅者都靠这一条在释放时收尾）。
    /// </summary>
    [Fact]
    public async Task dispose_interrupts_blocking_read_on_rented_connection()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        QuickRedisClient client = QuickRedisClient.Standalone(ConnectionString("idleseconds=0"));
        try
        {
            RedisConnectionPool pool = SharedPool(client);
            RedisConnection connection = await pool.RentAsync();
            string key = $"dispose:block:{Guid.NewGuid():N}";

            // timeout 0 = 服务端一直阻塞到有元素入列为止；只有连接被关掉才会返回。
            ValueTask<RedisResult> blocked = connection.SendResultAsync(
                RespWriter.Encode("BLPOP", key, "0"),
                blocking: true);
            Assert.False(blocked.IsCompleted, "BLPOP 0 不应在释放前返回");

            await client.DisposeAsync();

            await Assert.ThrowsAnyAsync<Exception>(() => blocked.AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(connection.IsFaulted, "释放后仍被持有的独占连接应当已被中断");
            await pool.ReturnAsync(connection);
            Assert.Equal(0, pool.IdleExclusiveCount);
        }
        finally
        {
            await client.DisposeAsync();
        }
    }
}
