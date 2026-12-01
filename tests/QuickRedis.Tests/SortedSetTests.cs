using System.Diagnostics;
using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 排序集补充命令：ZADD 修饰符、ZDIFF/ZUNION/ZINTER、ZRANGESTORE、字典序族、阻塞弹出。
/// GT/LT 与 ZDIFF/ZUNION/ZINTER/ZDIFFSTORE/ZRANGESTORE 需 6.2+，BZMPOP 需 7.0+，按版本跳过。
/// 含同步阻塞命令的回归：socket ReceiveTimeout 默认 5s，长阻塞必须不被掐断。
/// </summary>
public class SortedSetTests
{
    private static readonly string Prefix = $"qr:z:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static IEnumerable<KeyValuePair<double, string>> Members(params (double Score, string Member)[] items) =>
        items.Select(i => new KeyValuePair<double, string>(i.Score, i.Member));

    [Fact]
    public async Task zadd_nx_xx_ch_and_incr_semantics()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("flags");
        try
        {
            Assert.Equal(1, await client.ZAddAsync(key, Members((1, "a")), ZAddFlags.OnlyIfNotExists));
            Assert.Equal(0, await client.ZAddAsync(key, Members((2, "a")), ZAddFlags.OnlyIfNotExists));
            Assert.Equal("1", (await client.ZScoreAsync(key, "a")).ToString());

            // XX 不新增；更新不计入返回值（除非 CH）
            Assert.Equal(0, await client.ZAddAsync(key, Members((9, "ghost")), ZAddFlags.OnlyIfExists));
            Assert.Equal(0, await client.ZAddAsync(key, Members((3, "a")), ZAddFlags.OnlyIfExists));
            Assert.Equal("3", (await client.ZScoreAsync(key, "a")).ToString());
            Assert.Equal(1, await client.ZAddAsync(key, Members((4, "a")), ZAddFlags.OnlyIfExists | ZAddFlags.Changed));

            // INCR 返回新分数；配 NX 且成员已存在时返回 nil
            Assert.Equal("6", (await client.ZAddIncrAsync(key, 2, "a")).ToString());
            Assert.True((await client.ZAddIncrAsync(key, 5, "a", ZAddFlags.OnlyIfNotExists)).IsNull);
            Assert.Equal("6", client.Sync.ZAddIncr(key, 0, "a").ToString());

            // 同步面修饰符一致
            Assert.Equal(0, client.Sync.ZAdd(key, Members((7, "a")), ZAddFlags.OnlyIfNotExists));
            Assert.Equal(1, client.Sync.ZAdd(key, Members((8, "a")), ZAddFlags.Changed));
            Assert.Equal("8", (await client.ZScoreAsync(key, "a")).ToString());

            // INCR 不能走计数重载
            await Assert.ThrowsAsync<ArgumentException>(
                async () => await client.ZAddAsync(key, Members((1, "b")), ZAddFlags.Increment));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task zadd_gt_lt_update_only_in_direction()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("gtlt");
        try
        {
            await client.ZAddAsync(key, Members((5, "a")));
            Assert.Equal(1, await client.ZAddAsync(key, Members((9, "a")), ZAddFlags.GreaterThan | ZAddFlags.Changed));
            Assert.Equal(0, await client.ZAddAsync(key, Members((1, "a")), ZAddFlags.GreaterThan | ZAddFlags.Changed));
            Assert.Equal("9", (await client.ZScoreAsync(key, "a")).ToString());

            Assert.Equal(1, await client.ZAddAsync(key, Members((3, "a")), ZAddFlags.LessThan | ZAddFlags.Changed));
            Assert.Equal(0, await client.ZAddAsync(key, Members((7, "a")), ZAddFlags.LessThan | ZAddFlags.Changed));
            Assert.Equal("3", (await client.ZScoreAsync(key, "a")).ToString());

            // GT/LT 不阻止新增
            Assert.Equal(1, await client.ZAddAsync(key, Members((2, "new")), ZAddFlags.GreaterThan));
            Assert.Equal(1, client.Sync.ZAdd(key, Members((4, "new2")), ZAddFlags.LessThan));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task zdiff_zunion_zinter_readers_with_weights_and_scores()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string a = K("sa"), b = K("sb");
        try
        {
            await client.ZAddAsync(a, Members((1, "x"), (2, "y")));
            await client.ZAddAsync(b, Members((10, "y"), (20, "z")));

            RedisValue[] diff = await client.ZDiffAsync([a, b]);
            Assert.Equal(["x"], diff.Select(v => v.ToString()).ToArray());

            RedisValue[] union = await client.ZUnionAsync([a, b], withScores: true);
            Assert.Equal(6, union.Length); // x,y,z 各带分数

            RedisValue[] inter = await client.ZInterAsync([a, b], [2, 1], "SUM", true);
            Assert.Equal(["y", "14"], inter.Select(v => v.ToString()).ToArray());

            Assert.Equal(["y"], client.Sync.ZInter([a, b]).Select(v => v.ToString()).ToArray());
            Assert.Equal(6, client.Sync.ZUnion([a, b], withScores: true).Length);
            Assert.Equal(["x"], client.Sync.ZDiff([a, b]).Select(v => v.ToString()).ToArray());

            await Assert.ThrowsAsync<ArgumentException>(async () => await client.ZUnionAsync([a, b], [1]));
        }
        finally
        {
            await client.DelAsync(a);
            await client.DelAsync(b);
        }
    }

    [Fact]
    public async Task zdiffstore_and_zrangestore_write_destination()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string a = K("da"), b = K("db"), dest = K("dst"), dest2 = K("dst2");
        try
        {
            await client.ZAddAsync(a, Members((1, "x"), (2, "y"), (3, "z")));
            await client.ZAddAsync(b, Members((1, "y")));

            Assert.Equal(2, await client.ZDiffStoreAsync(dest, [a, b]));
            Assert.Equal(["x", "z"], (await client.ZRangeAsync(dest, 0, -1)).Select(v => v.ToString()).ToArray());

            Assert.Equal(2, await client.ZRangeStoreAsync(dest2, a, "1", "2", byScore: true));
            Assert.Equal(["x", "y"], (await client.ZRangeAsync(dest2, 0, -1)).Select(v => v.ToString()).ToArray());

            Assert.Equal(1, client.Sync.ZRangeStore(dest2, a, "0", "0", rev: false));
            Assert.Equal(2, client.Sync.ZDiffStore(dest, [a, b]));

            // LIMIT 必须 byScore 且成对
            await Assert.ThrowsAsync<ArgumentException>(
                async () => await client.ZRangeStoreAsync(dest2, a, "0", "1", offset: 0));
        }
        finally
        {
            await client.DelAsync(a);
            await client.DelAsync(b);
            await client.DelAsync(dest);
            await client.DelAsync(dest2);
        }
    }

    [Fact]
    public async Task zlex_family_roundtrip_and_limit_validation()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("lex");
        try
        {
            // 字典序命令要求所有成员分数相同
            await client.ZAddAsync(key, Members((0, "a"), (0, "b"), (0, "c"), (0, "d"), (0, "e")));

            Assert.Equal(["b", "c", "d"], (await client.ZRangeByLexAsync(key, "[b", "[d")).Select(v => v.ToString()).ToArray());
            Assert.Equal(["d", "c", "b"], (await client.ZRevRangeByLexAsync(key, "[d", "[b")).Select(v => v.ToString()).ToArray());
            Assert.Equal(["b", "c"], (await client.ZRangeByLexAsync(key, "-", "+", offset: 1, count: 2)).Select(v => v.ToString()).ToArray());
            Assert.Equal(3, await client.ZLexCountAsync(key, "[b", "[d"));
            Assert.Equal(3, client.Sync.ZLexCount(key, "[b", "[d"));
            Assert.Equal(["c", "b"], client.Sync.ZRevRangeByLex(key, "[c", "[b").Select(v => v.ToString()).ToArray());

            Assert.Equal(2, await client.ZRemRangeByLexAsync(key, "[b", "[c"));
            Assert.Equal(3, await client.ZCardAsync(key));
            Assert.Equal(1, client.Sync.ZRemRangeByLex(key, "[d", "[d"));

            await Assert.ThrowsAsync<ArgumentException>(async () => await client.ZRangeByLexAsync(key, "-", "+", count: 2));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    /// <summary>
    /// 回归：同步阻塞命令曾被 socket ReceiveTimeout（默认 5000ms）掐断——
    /// BLPOP 8s、6s 后才有人 push，修复前 5.0s 抛 IOException，修复后必须拿到值。
    /// </summary>
    [Fact]
    public async Task sync_blocking_pop_survives_receive_timeout()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("blk");
        try
        {
            Task push = Task.Run(async () =>
            {
                await Task.Delay(6000);
                await client.RPushAsync(key, "late");
            });

            Stopwatch sw = Stopwatch.StartNew();
            (string Key, RedisValue Value)? got = client.Sync.BLPop([key], 8);
            sw.Stop();
            await push;

            Assert.NotNull(got);
            Assert.Equal("late", got!.Value.Value.ToString());
            Assert.True(sw.Elapsed.TotalSeconds >= 5.5, $"应阻塞到 push 才返回，实际 {sw.Elapsed.TotalSeconds:F1}s");

            // 超时分支仍返回 null（不抛）
            Assert.Null(client.Sync.BLPop([K("blkempty")], 1));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task bzpopmin_bzpopmax_return_key_member_score()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bz");
        try
        {
            await client.ZAddAsync(key, Members((1, "low"), (9, "high")));

            (string Key, string Member, double Score)? min = await client.BZPopMinAsync([key], 1);
            Assert.NotNull(min);
            Assert.Equal(key, min!.Value.Key);
            Assert.Equal("low", min.Value.Member);
            Assert.Equal(1, min.Value.Score);

            (string Key, string Member, double Score)? max = client.Sync.BZPopMax([key], 1);
            Assert.Equal("high", max!.Value.Member);
            Assert.Equal(9, max.Value.Score);

            // 空集合 + 短超时 → null
            Assert.Null(await client.BZPopMinAsync([key], 1));
            Assert.Null(client.Sync.BZPopMax([key], 1));

            // 长阻塞不被 ReceiveTimeout 掐断（与 BLPOP 同一条通路）
            Task push = Task.Run(async () =>
            {
                await Task.Delay(6000);
                await client.ZAddAsync(key, Members((5, "late")));
            });
            Stopwatch sw = Stopwatch.StartNew();
            (string Key, string Member, double Score)? late = client.Sync.BZPopMin([key], 8);
            sw.Stop();
            await push;
            Assert.Equal("late", late!.Value.Member);
            Assert.True(sw.Elapsed.TotalSeconds >= 5.5, $"实际 {sw.Elapsed.TotalSeconds:F1}s");
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task bzmpop_pops_count_from_first_non_empty()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string empty = K("bzm0"), full = K("bzm1");
        try
        {
            await client.ZAddAsync(full, Members((1, "a"), (2, "b"), (3, "c")));

            (string Key, (string Member, double Score)[] Items)? got =
                await client.BZMPOPAsync(1, [empty, full], min: true, count: 2);
            Assert.NotNull(got);
            Assert.Equal(full, got!.Value.Key);
            Assert.Equal(["a", "b"], got.Value.Items.Select(i => i.Member).ToArray());
            Assert.Equal([1.0, 2.0], got.Value.Items.Select(i => i.Score).ToArray());

            (string Key, (string Member, double Score)[] Items)? max = client.Sync.BZMPOP(1, [full], min: false, count: 5);
            Assert.Equal(["c"], max!.Value.Items.Select(i => i.Member).ToArray());

            Assert.Null(await client.BZMPOPAsync(1, [empty, full], min: true));
        }
        finally
        {
            await client.DelAsync(empty);
            await client.DelAsync(full);
        }
    }

    /// <summary>
    /// 回归：ZRank 此前对不存在的成员返回 0（等于"第一名"），而姊妹方法 ZRevRank 返回 null。
    /// 现异步/同步、两个方向一致：存在给排名，缺失给 null。
    /// </summary>
    [Fact]
    public async Task zrank_reports_missing_member_as_null_not_zero()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("rank");
        try
        {
            await client.ZAddAsync(key, new[]
            {
                new KeyValuePair<double, string>(1, "a"),
                new KeyValuePair<double, string>(2, "b"),
            });

            Assert.Equal(0, await client.ZRankAsync(key, "a"));
            Assert.Equal(1, await client.ZRankAsync(key, "b"));
            Assert.Null(await client.ZRankAsync(key, "ghost"));
            Assert.Null(await client.ZRevRankAsync(key, "ghost"));
            Assert.Equal(1, client.Sync.ZRank(key, "b"));
            Assert.Null(client.Sync.ZRank(key, "ghost"));
            Assert.Null(client.Sync.ZRevRank(key, "ghost"));

            // 键不存在同样是 null，而不是 0
            Assert.Null(await client.ZRankAsync(K("rank-absent"), "a"));
            Assert.Null(client.Sync.ZRank(K("rank-absent"), "a"));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}
