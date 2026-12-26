using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 同步命令面（ISyncRedisClient）：真同步 I/O 管线的端到端正确性——
/// 各命令组读写往返、同步管道有序、事务 WATCH/EXEC、阻塞弹出的取消语义、并发下的回复配对。
/// </summary>
public class SyncTests
{
    private static readonly string Prefix = $"qr:sync:{Environment.ProcessId}:{Guid.NewGuid():N}:";
    private static readonly string Connection = RedisTestServer.With("maxPoolSize=8");

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task string_sync_roundtrip_and_counters()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        string key = K("str");
        try
        {
            Assert.True(sync.Set(key, "v1"));
            Assert.Equal("v1", sync.Get(key).ToString());

            Assert.True(sync.Set(key, "ttl", TimeSpan.FromSeconds(30)));
            Assert.True(sync.Ttl(key) is > 0 and <= 30000);

            Assert.Equal(1, sync.Incr(K("cnt")));
            Assert.Equal(3, sync.IncrBy(K("cnt"), 2));
            Assert.Equal(2, sync.Decr(K("cnt")));

            Assert.True(sync.SetNx(K("nx"), "first", 30));
            Assert.False(sync.SetNx(K("nx"), "second", 30));
            Assert.Equal("first", sync.Get(K("nx")).ToString());

            Assert.Equal("ttl", sync.GetSet(key, "v2").ToString()); // GetSet 返回旧值（此刻为 "ttl"）
            Assert.Equal(2, sync.StrLen(key));
            Assert.True(sync.Exists(key));
            Assert.Equal(1, sync.Del(key));
            Assert.False(sync.Exists(key));
        }
        finally
        {
            sync.Del(K("cnt"), K("nx"), key);
        }
    }

    [Fact]
    public async Task hash_and_collections_sync_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        string hash = K("hash");
        string list = K("list");
        string zset = K("zset");
        try
        {
            sync.HSet(hash, "f1", "a");
            sync.HMSet(hash, new Dictionary<string, string> { ["f2"] = "b" });
            Assert.Equal("a", sync.HGet(hash, "f1").ToString());
            Assert.Equal(2, sync.HLen(hash));
            Assert.Equal(["a", "b"], sync.HVals(hash).Select(v => v.ToString()).OrderBy(x => x).ToArray());
            Assert.Equal(1, sync.HDel(hash, "f1"));

            Assert.Equal(3, sync.RPush(list, "a", "b", "c"));
            Assert.Equal("a", sync.LPop(list).ToString());
            Assert.Equal(["b", "c"], sync.LRange(list, 0, -1).Select(v => v.ToString()).ToArray());

            Assert.Equal(2, sync.ZAdd(zset, [new KeyValuePair<double, string>(1, "one"), new KeyValuePair<double, string>(2, "two")]));
            Assert.Equal(["one", "two"], sync.ZRange(zset, 0, -1).Select(v => v.ToString()).ToArray());
            Assert.Equal("1", sync.ZScore(zset, "one").ToString());
            Assert.Equal(1, sync.ZRem(zset, "one"));

            Assert.Equal(2, sync.SAdd(K("set"), "m1", "m2"));
            Assert.True(sync.SIsMember(K("set"), "m1"));
            Assert.Equal(1, sync.SRem(K("set"), "m1"));
        }
        finally
        {
            sync.Del(hash, list, zset, K("set"));
        }
    }

    [Fact]
    public async Task sync_pipeline_returns_ordered_results()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        string key = K("pipe");
        try
        {
            RedisResult[] results = sync.Pipeline(
            [
                new[] { "SET", key, "v" },
                new[] { "GET", key },
                new[] { "PING" },
            ]);
            Assert.Equal(3, results.Length);
            Assert.Equal("OK", results[0].AsValue().ToString());
            Assert.Equal("v", results[1].AsValue().ToString());
            Assert.Equal("PONG", results[2].AsValue().ToString());

            // 100 条管道的整批命令缓冲走 ArrayPool，预热后不应再为整批编码分配一块新的 byte[]；
            // 剩下的固定分配是 100 个回复值（短值 32 B）与结果数组本身（合计约 5.7 KB，预算 6.4 KB；
            // 退回每条调用分配整批缓冲时会多出 4 KB 级分配）。
            string[][] pipeline = Enumerable.Repeat(new[] { "GET", key }, 100).ToArray();
            for (int i = 0; i < 32; i++)
            {
                _ = sync.Pipeline(pipeline);
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 32; i++)
            {
                _ = sync.Pipeline(pipeline);
            }

            long perPipeline = (GC.GetAllocatedBytesForCurrentThread() - before) / 32;
            Assert.True(
                perPipeline <= 6400,
                $"100 条同步管道每轮分配 {perPipeline} B，超出预算 6400 B（整批命令缓冲应租自 ArrayPool）");
        }
        finally
        {
            sync.Del(key);
        }
    }

    [Fact]
    public async Task sync_transaction_exec_queued_and_discard_on_dispose()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        string key = K("tx");
        try
        {
            using (var tx = sync.BeginTransaction())
            {
                _ = tx.QueueSet(key, "txv").QueueIncr(K("txcnt"));
                RedisValue[]? results = tx.Exec();
                Assert.NotNull(results);
                Assert.Equal(2, results!.Length);
            }

            Assert.Equal("txv", sync.Get(key).ToString());
            Assert.Equal(1, sync.Get(K("txcnt")).ToInt64());

            // 未 Exec 就 Dispose：自动 DISCARD，key 不应被写入。
            using (var discarded = sync.BeginTransaction())
            {
                _ = discarded.QueueSet(key, "discarded");
            }

            Assert.Equal("txv", sync.Get(key).ToString());
        }
        finally
        {
            sync.Del(key, K("txcnt"));
        }
    }

    [Fact]
    public async Task sync_transaction_rejects_queue_and_second_exec_after_finish()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        string counter = K("txonce");
        try
        {
            using var tx = sync.BeginTransaction();
            tx.QueueIncr(counter);
            RedisValue[]? results = tx.Exec();
            Assert.NotNull(results);
            Assert.Equal("1", results![0].ToString());

            Assert.Throws<InvalidOperationException>(() => { tx.QueueIncr(counter); });
            Assert.Throws<InvalidOperationException>(() => tx.Exec());
            Assert.Throws<InvalidOperationException>(() => tx.Discard());

            Assert.Equal(1, sync.Get(counter).ToInt64());
        }
        finally
        {
            sync.Del(counter);
        }
    }

    [Fact]
    public async Task sync_transaction_watch_aborts_on_concurrent_modification()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        string key = K("watch");
        try
        {
            sync.Set(key, "initial");

            using (var tx = sync.BeginTransaction([key]))
            {
                _ = tx.QueueSet(key, "from-tx");
                sync.Set(key, "external-write"); // WATCH 的 key 在 EXEC 前被外部改动
                Assert.Null(tx.Exec());
            }

            Assert.Equal("external-write", sync.Get(key).ToString());
        }
        finally
        {
            sync.Del(key);
        }
    }

    [Fact]
    public async Task sync_blpop_blocks_until_element_pushed()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        string list = K("blpop");
        try
        {
            // 后台 300ms 后投递；BLPOP 同步阻塞等它。
            _ = Task.Run(async () =>
            {
                await Task.Delay(300);
                await client.LPushAsync(list, "late");
            });

            (string Key, RedisValue Value)? popped = sync.BLPop([list], 5);
            Assert.NotNull(popped);
            Assert.Equal(list, popped!.Value.Key);
            Assert.Equal("late", popped.Value.Value.ToString());
        }
        finally
        {
            sync.Del(list);
        }
    }

    [Fact]
    public async Task concurrent_sync_ops_pair_replies()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        // 并发同步操作各占独占连接：每个 GET 必须拿到自己的值（回复配对正确性）。
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        var keys = Enumerable.Range(0, 50).Select(i => K($"c{i}")).ToArray();
        foreach (var (key, i) in keys.Select((k, i) => (k, i)))
        {
            sync.Set(key, $"v{i}");
        }

        await Task.WhenAll(Enumerable.Range(0, 8).Select(async worker =>
        {
            for (int i = 0; i < 100; i++)
            {
                int index = (worker * 100 + i) % keys.Length;
                RedisValue got = sync.Get(keys[index]);
                Assert.Equal($"v{index}", got.ToString());
            }
        }));

        sync.Del(keys);
    }

    /// <summary>
    /// 同步命令面的分配预算：命令编码在栈上完成，预热后一次 GET 只应分配回复值本身（本用例的短值 32 B；
    /// 预算留一倍余量），一次 SET 的 +OK 复用静态回复字节、应为 0 B（预算 32 B）。旧实现为每条命令
    /// 再分配编码后的 byte[]（GET 88 B、SET 64 B），若退回会立刻越过预算。用线程本地的精确计数：
    /// 读循环、清扫等其它线程的分配不计入。
    /// </summary>
    [Fact]
    public async Task sync_get_stays_within_allocation_budget()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        const string key = "qr:sync:alloc-budget";
        try
        {
            Assert.True(sync.Set(key, "v"));

            // 预热：建连、JIT，并把连接放回空闲集；之后每次操作都是"取空闲连接 → 收发 → 归还"。
            for (int i = 0; i < 256; i++)
            {
                _ = sync.Get(key);
                _ = sync.Set(key, "v");
            }

            const int operations = 256;
            const long getBudgetBytes = 64;
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < operations; i++)
            {
                _ = sync.Get(key);
            }

            long perGet = (GC.GetAllocatedBytesForCurrentThread() - before) / operations;
            Assert.True(
                perGet <= getBudgetBytes,
                $"同步 GET 每次分配 {perGet} B，超出预算 {getBudgetBytes} B（命令应在栈上编码，只剩回复值）");

            const long setBudgetBytes = 32;
            before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < operations; i++)
            {
                _ = sync.Set(key, "v");
            }

            long perSet = (GC.GetAllocatedBytesForCurrentThread() - before) / operations;
            Assert.True(
                perSet <= setBudgetBytes,
                $"同步 SET 每次分配 {perSet} B，超出预算 {setBudgetBytes} B（命令应在栈上编码、+OK 复用静态回复）");
        }
        finally
        {
            sync.Del(key);
        }
    }

    /// <summary>
    /// 同步面参数编组的分配预算：带可选项或变长参数的命令（SET … EX NX、HSET、MSET、XADD、EVAL）此前每条都要
    /// 先建 List、再展开成第二个数组；现在定长走栈上参数槽、变长走池化缓冲，参数与编码后的命令都不再分配，
    /// 每条命令只剩回复值（五条一轮实测 208 B：SET EX NX 40 B 为 PX 超时字符串，其余为回复值；预算 400 B；
    /// 旧实现同形命令一轮约 872 B）。
    /// </summary>
    [Fact]
    public async Task sync_marshalled_commands_stay_within_allocation_budget()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(Connection);
        ISyncRedisClient sync = client.Sync;
        const string key = "qr:sync:alloc-budget:marshalled";
        string[] scriptKeys = [key + ":k1", key + ":k2"];
        KeyValuePair<string, RedisValueInput>[] pairs =
        [
            new(key + ":m1", "v1"),
            new(key + ":m2", "v2"),
            new(key + ":m3", "v3"),
        ];
        KeyValuePair<string, RedisValueInput>[] entries = [new("f", "v"), new("g", "w")];
        try
        {
            void Exercise()
            {
                _ = sync.Set(key, "v", TimeSpan.FromHours(1), true);
                _ = sync.HSet(key + ":h", "f", "v");
                sync.MSet(pairs);
                _ = sync.XAdd(key + ":s", entries, "*", null);
                _ = sync.Eval("return 1", scriptKeys, []);
            }

            for (int i = 0; i < 256; i++)
            {
                Exercise();
            }

            const int operations = 256;
            const long budgetBytes = 5 * 80;
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < operations; i++)
            {
                Exercise();
            }

            long perOperation = (GC.GetAllocatedBytesForCurrentThread() - before) / operations;
            Assert.True(
                perOperation <= budgetBytes,
                $"五条命令每轮分配 {perOperation} B，超出预算 {budgetBytes} B（参数编组与命令编码都不应再产生堆分配）");
        }
        finally
        {
            sync.Del(key, key + ":h", key + ":s", key + ":m1", key + ":m2", key + ":m3");
        }
    }
}
