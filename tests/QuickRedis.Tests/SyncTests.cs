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
}
