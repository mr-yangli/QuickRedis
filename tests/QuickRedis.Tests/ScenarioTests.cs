using System.Globalization;
using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 常用业务场景集成测试：分布式锁、事务（原子性/WATCH CAS）、Hash 日常操作、
/// 批量插入（Hash/Set/List/管道）、大 value 二进制往返、计数器限流。
/// 目标 Redis 不可用时动态跳过。
/// </summary>
public class ScenarioTests
{
    private static readonly string Prefix = $"qr:scenario:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    // ---- 分布式锁 -----------------------------------------------------------------------

    [Fact]
    public async Task distributed_lock_mutual_exclusion_under_contention()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string lockKey = K("lock");
        try
        {
            const int workers = 6;
            const int perWorker = 8;
            int counter = 0;
            int inside = 0;
            int maxInside = 0;
            int violations = 0;

            await Task.WhenAll(Enumerable.Range(0, workers).Select(async worker =>
            {
                string token = $"w{worker}-{Guid.NewGuid():N}";
                for (int i = 0; i < perWorker; i++)
                {
                    // 自旋获取：SET NX PX
                    bool acquired = false;
                    for (int attempt = 0; attempt < 200 && !acquired; attempt++)
                    {
                        acquired = await client.SetAsync(lockKey, token, TimeSpan.FromSeconds(10), onlyIfNotExists: true);
                        if (!acquired)
                        {
                            await Task.Delay(1);
                        }
                    }

                    Assert.True(acquired, "获取锁超时");

                    int now = Interlocked.Increment(ref inside);
                    if (now != 1)
                    {
                        Interlocked.Increment(ref violations);
                    }

                    InterlockedMax(ref maxInside, now);

                    // 临界区：无锁保护下这里会出现丢失更新
                    Interlocked.Increment(ref counter);

                    Interlocked.Decrement(ref inside);

                    // 属主校验释放：GET==token 才 DEL
                    RedisValue released = await client.EvalAsync(
                        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
                        [lockKey],
                        [token]);
                    Assert.Equal(1, released.ToInt64());
                }
            }));

            Assert.Equal(0, Volatile.Read(ref violations));
            Assert.Equal(workers * perWorker, counter);
            Assert.Equal(1, maxInside);
            Assert.False(await client.ExistsAsync(lockKey));
        }
        finally
        {
            await client.DelAsync(lockKey);
        }
    }

    [Fact]
    public async Task distributed_lock_owner_release_and_expiry()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string lockKey = K("lock2");
        try
        {
            Assert.True(await client.SetNxAsync(lockKey, "owner-a", 30));

            // 他人抢锁失败，且不能误删
            Assert.False(await client.SetNxAsync(lockKey, "owner-b", 30));
            RedisValue wrongOwnerRelease = await client.EvalAsync(
                "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
                [lockKey],
                ["owner-b"]);
            Assert.Equal(0, wrongOwnerRelease.ToInt64());
            Assert.True(await client.ExistsAsync(lockKey));

            // 过期自动释放：1 秒 TTL
            await client.SetAsync(lockKey, "short", TimeSpan.FromSeconds(1));
            Assert.True(await client.ExistsAsync(lockKey));
            await Task.Delay(1300);
            Assert.False(await client.ExistsAsync(lockKey));
            Assert.True(await client.SetNxAsync(lockKey, "after-expiry", 30));
        }
        finally
        {
            await client.DelAsync(lockKey);
        }
    }

    [Fact]
    public async Task distributed_lock_renewal_extends_ttl()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string lockKey = K("lock3");
        string token = Guid.NewGuid().ToString("N");
        try
        {
            Assert.True(await client.SetAsync(lockKey, token, TimeSpan.FromSeconds(2), onlyIfNotExists: true));
            long ttlBefore = await client.TtlAsync(lockKey);

            RedisValue renewed = await client.EvalAsync(
                "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end",
                [lockKey],
                [token, "30000"]);
            Assert.Equal(1, renewed.ToInt64());

            long ttlAfter = await client.TtlAsync(lockKey);
            Assert.True(ttlAfter > ttlBefore, $"续期未延长 TTL：{ttlBefore} -> {ttlAfter}");
        }
        finally
        {
            await client.DelAsync(lockKey);
        }
    }

    private static void InterlockedMax(ref int location, int value)
    {
        int current;
        do
        {
            current = Volatile.Read(ref location);
        }
        while (value > current && Interlocked.CompareExchange(ref location, value, current) != current);
    }

    // ---- 事务 ---------------------------------------------------------------------------

    [Fact]
    public async Task transaction_atomic_transfer()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string from = K("acct:from");
        string to = K("acct:to");
        try
        {
            await client.SetAsync(from, "100");
            await client.SetAsync(to, "0");

            await using QuickRedisTransaction tx = await client.BeginTransactionAsync();
            tx.Queue(["DECRBY", from, "30"]).Queue(["INCRBY", to, "30"]);
            RedisValue[]? results = await tx.ExecAsync();

            Assert.NotNull(results);
            Assert.Equal(["70", "30"], results.Select(v => v.ToString()).ToArray());
            Assert.Equal(70, (await client.GetAsync(from)).ToInt64());
            Assert.Equal(30, (await client.GetAsync(to)).ToInt64());
        }
        finally
        {
            await client.DelAsync(from, to);
        }
    }

    [Fact]
    public async Task transaction_watch_cas_abort_then_retry_succeeds()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        await using var other = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("cas");
        try
        {
            await client.SetAsync(key, "0");

            // 第一次尝试：WATCH 后被并发修改，EXEC 中止
            long observed = (await client.GetAsync(key)).ToInt64();
            await using (QuickRedisTransaction tx = await client.BeginTransactionAsync([key]))
            {
                tx.Queue(["SET", key, (observed + 1).ToString(CultureInfo.InvariantCulture)]);
                await other.SetAsync(key, "42");
                Assert.Null(await tx.ExecAsync());
            }

            // 重试：读取最新值，无干扰则提交
            observed = (await client.GetAsync(key)).ToInt64();
            await using QuickRedisTransaction retry = await client.BeginTransactionAsync([key]);
            retry.Queue(["SET", key, (observed + 1).ToString(CultureInfo.InvariantCulture)]);
            RedisValue[]? committed = await retry.ExecAsync();

            Assert.NotNull(committed);
            Assert.Equal(43, (await client.GetAsync(key)).ToInt64());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    // ---- Hash 日常 ------------------------------------------------------------------------

    [Fact]
    public async Task hash_profile_crud_and_hscan_paging()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("profile");
        try
        {
            await client.HMSetAsync(key, new Dictionary<string, string>
            {
                ["name"] = "alice",
                ["age"] = "30",
                ["city"] = "hz"
            });

            Assert.Equal("alice", (await client.HGetAsync(key, "name")).ToString());
            Assert.Equal(3, await client.HLenAsync(key));
            Assert.True(await client.HExistsAsync(key, "age"));
            Assert.Equal(31, await client.HIncrByAsync(key, "age", 1));

            Dictionary<string, RedisValue> all = await client.HGetAllAsync(key);
            Assert.Equal(3, all.Count);
            Assert.Equal("31", all["age"].ToString());

            Assert.Equal(2, await client.HDelAsync(key, "age", "city"));
            Assert.Equal(["name"], (await client.HKeysAsync(key)).Select(v => v.ToString()).ToArray());

            // HSCAN 小批量分页必须覆盖全部字段
            await client.HMSetAsync(key, new Dictionary<string, string> { ["b"] = "2", ["c"] = "3", ["d"] = "4" });
            var fields = new HashSet<string>();
            long cursor = 0;
            do
            {
                (cursor, RedisValue[] items) = await client.HScanAsync(key, cursor, count: 1);
                for (int i = 0; i + 1 < items.Length; i += 2)
                {
                    fields.Add(items[i].ToString());
                }
            }
            while (cursor != 0);

            Assert.Equal(["b", "c", "d", "name"], fields.OrderBy(x => x).ToArray());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    // ---- 批量插入 --------------------------------------------------------------------------

    [Fact]
    public async Task hash_bulk_insert_5000_fields()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bulk:hash");
        try
        {
            const int total = 5000;
            const int chunk = 100;
            for (int start = 0; start < total; start += chunk)
            {
                var fields = new Dictionary<string, RedisValueInput>(chunk, StringComparer.Ordinal);
                for (int i = start; i < Math.Min(start + chunk, total); i++)
                {
                    fields[$"f{i}"] = i.ToString(CultureInfo.InvariantCulture);
                }

                await client.HMSetAsync(key, fields);
            }

            Assert.Equal(total, await client.HLenAsync(key));
            Dictionary<string, RedisValue> all = await client.HGetAllAsync(key);
            Assert.Equal(total, all.Count);
            Assert.Equal("4999", all["f4999"].ToString());

            // 抽样读 + 删除一半
            Assert.Equal("2500", (await client.HGetAsync(key, "f2500")).ToString());
            var half = Enumerable.Range(0, total / 2).Select(i => $"f{i}").ToArray();
            Assert.Equal(half.Length, await client.HDelAsync(key, half));
            Assert.Equal(total / 2, await client.HLenAsync(key));
        }
        finally
        {
            await client.UnlinkAsync(key);
        }
    }

    [Fact]
    public async Task set_bulk_insert_and_membership()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bulk:set");
        try
        {
            const int total = 2000;
            const int chunk = 500;
            for (int start = 0; start < total; start += chunk)
            {
                await client.SAddAsync(key, Enumerable.Range(start, chunk).Select(i => i.ToString(CultureInfo.InvariantCulture)).ToArray());
            }

            Assert.Equal(total, await client.SCardAsync(key));
            Assert.Equal(total, (await client.SMembersAsync(key)).Length);
            Assert.True(await client.SIsMemberAsync(key, "1999"));
            Assert.False(await client.SIsMemberAsync(key, "2000"));
        }
        finally
        {
            await client.UnlinkAsync(key);
        }
    }

    [Fact]
    public async Task list_bulk_push_and_range()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bulk:list");
        try
        {
            const int total = 2000;
            const int chunk = 500;
            for (int start = 0; start < total; start += chunk)
            {
                await client.RPushAsync(key, Enumerable.Range(start, chunk).Select(i => $"v{i}").ToArray());
            }

            Assert.Equal(total, await client.LLenAsync(key));
            RedisValue[] all = await client.LRangeAsync(key, 0, -1);
            Assert.Equal("v0", all[0].ToString());
            Assert.Equal($"v{total - 1}", all[^1].ToString());

            RedisValue[] tail = await client.LRangeAsync(key, -10, -1);
            Assert.Equal(10, tail.Length);
            Assert.Equal($"v{total - 1}", tail[^1].ToString());
        }
        finally
        {
            await client.UnlinkAsync(key);
        }
    }

    [Fact]
    public async Task pipeline_bulk_set_500_keys()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string batchPrefix = Prefix + "bulk:pipe:";
        var keys = Enumerable.Range(0, 500).Select(i => batchPrefix + i).ToArray();
        try
        {
            for (int start = 0; start < keys.Length; start += 100)
            {
                string[][] commands = keys[start..(start + 100)]
                    .Select(k => new[] { "SET", k, "1" })
                    .ToArray();
                RedisResult[] results = await client.PipelineAsync(commands);
                Assert.Equal(100, results.Length);
            }

            RedisValue[] values = await client.MGetAsync(keys);
            Assert.Equal(500, values.Count(v => v.ToString() == "1"));
        }
        finally
        {
            await client.UnlinkAsync(keys);
        }
    }

    [Fact]
    public async Task transaction_with_a_rejected_command_reports_queue_failure_and_leaves_no_multi_state()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        ISyncRedisClient sync = client.Sync;
        string key = K("tx:rejected");
        try
        {
            // 入队命令与 EXEC 是同一次写出的：EXECABORT 之后连接必须已不在 MULTI 状态，归还后照常可用。
            await using (QuickRedisTransaction broken = await client.BeginTransactionAsync())
            {
                broken.Queue(["NOT_A_COMMAND"]);
                RedisException error = await Assert.ThrowsAsync<RedisException>(() => broken.ExecAsync().AsTask());
                Assert.Contains("入队失败", error.Message);
            }

            using (QuickRedisTransactionSync brokenSync = sync.BeginTransaction())
            {
                brokenSync.Queue(["NOT_A_COMMAND"]);
                Assert.Contains("入队失败", Assert.Throws<RedisException>(() => brokenSync.Exec()).Message);
            }

            await using (QuickRedisTransaction retry = await client.BeginTransactionAsync())
            {
                retry.QueueSet(key, "async");
                RedisValue[]? results = await retry.ExecAsync();
                Assert.NotNull(results);
                Assert.Equal("OK", results[0].ToString());
            }

            using (QuickRedisTransactionSync retrySync = sync.BeginTransaction())
            {
                retrySync.QueueSet(key, "sync");
                Assert.Equal("OK", retrySync.Exec()![0].ToString());
            }

            Assert.Equal("sync", (await client.GetAsync(key)).ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    // ---- 大 value --------------------------------------------------------------------------

    [Fact]
    public async Task large_value_binary_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("big:string");
        string hashKey = K("big:hash");
        try
        {
            var payload = new byte[1024 * 1024];
            new Random(42).NextBytes(payload);
            // 混入 RESP 特殊字节，验证跨缓冲读取不被 \r\n 干扰
            for (int i = 0; i < 1000; i++)
            {
                payload[i] = (byte)(i % 2 == 0 ? (byte)'\r' : (byte)'\n');
            }

            await client.SetAsync(key, payload);
            byte[]? back = (await client.GetAsync(key)).ToArray();
            Assert.NotNull(back);
            Assert.Equal(payload.Length, back!.Length);
            Assert.True(payload.AsSpan().SequenceEqual(back));

            var half = new byte[512 * 1024];
            new Random(7).NextBytes(half);
            await client.HSetAsync(hashKey, "blob", half);
            byte[]? hashBack = (await client.HGetAsync(hashKey, "blob")).ToArray();
            Assert.True(half.AsSpan().SequenceEqual(hashBack));

            Assert.Equal(payload.Length, await client.StrLenAsync(key));
        }
        finally
        {
            await client.DelAsync(key, hashKey);
        }
    }

    [Fact]
    public async Task large_values_roundtrip_at_read_thresholds_on_both_surfaces()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        ISyncRedisClient sync = client.Sync;

        // 免清零分配的门槛（512 B）与"剩余部分直接读进目标数组"的门槛（16 KB）两侧各取一遍：
        // 直读之后收尾的 CRLF 与后面的小回复仍走 4KB 缓冲，衔接处最容易错位。
        int[] sizes = [511, 512, 16 * 1024 - 1, 16 * 1024, 16 * 1024 + 1, 1024 * 1024];
        string[] keys = [.. sizes.Select((_, index) => K($"big:edge:{index}"))];
        try
        {
            for (int i = 0; i < sizes.Length; i++)
            {
                var payload = new byte[sizes[i]];
                new Random(i).NextBytes(payload);
                for (int j = 0; j < Math.Min(payload.Length, 64); j += 2)
                {
                    payload[j] = (byte)'\r';
                    payload[j + 1] = (byte)'\n';
                }

                await client.SetAsync(keys[i], payload);
                RedisValue asyncBack = await client.GetAsync(keys[i]);
                Assert.True(payload.AsSpan().SequenceEqual(asyncBack.AsSpan));
                Assert.True(payload.AsSpan().SequenceEqual(sync.Get(keys[i]).AsSpan));
            }

            // 大值成批回来，再接一条小命令：回复顺序与缓冲衔接都不能乱。
            RedisValue[] batch = await client.MGetAsync(keys);
            RedisValue[] syncBatch = sync.MGet(keys);
            for (int i = 0; i < sizes.Length; i++)
            {
                Assert.Equal(sizes[i], batch[i].AsSpan.Length);
                Assert.True(batch[i].AsSpan.SequenceEqual(syncBatch[i].AsSpan));
            }

            Assert.True(await client.PingAsync());
            Assert.True(sync.Ping());
        }
        finally
        {
            await client.UnlinkAsync(keys);
        }
    }

    // ---- 计数器 / 限流 ----------------------------------------------------------------------

    [Fact]
    public async Task counter_rate_limit_window()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("ratelimit");
        try
        {
            const int limit = 5;
            int allowed = 0;
            for (int i = 0; i < 8; i++)
            {
                long hits = await client.IncrAsync(key);
                if (hits == 1)
                {
                    Assert.True(await client.ExpireAsync(key, TimeSpan.FromMinutes(1)));
                }

                if (hits <= limit)
                {
                    allowed++;
                }
            }

            Assert.Equal(limit, allowed);
            Assert.True(await client.TtlAsync(key) > 0);
            Assert.Equal(8, (await client.GetAsync(key)).ToInt64());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}