using System.Diagnostics;
using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 列表/集合补充：带 count 的弹出、LPOS COUNT、BLMOVE、LMPOP/BLMPOP/ZMPOP。
/// LPOP/RPOP count 与 BLMOVE 需 6.2+，LPOS COUNT 需 6.0.6+，LMPOP/ZMPOP 需 7.0+。
/// </summary>
public class ListSetTests
{
    private static readonly string Prefix = $"qr:ls:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task spop_with_count_removes_random_members()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("spop");
        try
        {
            await client.SAddAsync(key, "a", "b", "c", "d");
            RedisValue[] popped = await client.SPopAsync(key, 2);
            Assert.Equal(2, popped.Length);
            Assert.Equal(2, await client.SCardAsync(key));
            Assert.Equal(2, client.Sync.SPop(key, 5).Length);
            Assert.Equal(0, await client.SCardAsync(key));
            Assert.Empty(await client.SPopAsync(key, 3));

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await client.SPopAsync(key, 0));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task lpop_rpop_with_count()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("lpop");
        try
        {
            await client.RPushAsync(key, "a", "b", "c", "d", "e");
            Assert.Equal(["a", "b"], (await client.LPopAsync(key, 2)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["e", "d"], (await client.RPopAsync(key, 2)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["c"], client.Sync.LPop(key, 5).Select(v => v.ToString()).ToArray());
            Assert.Empty(await client.LPopAsync(key, 3));
            Assert.Equal(0, await client.LLenAsync(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task lpos_count_with_rank_and_maxlen()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("lpos");
        try
        {
            await client.RPushAsync(key, "a", "b", "c", "b", "d", "b");
            Assert.Equal(new[] { 1L, 3L, 5L }, await client.LPosCountAsync(key, "b", 10));
            Assert.Equal(new[] { 1L, 3L }, await client.LPosCountAsync(key, "b", 2));
            Assert.Equal(new[] { 5L, 3L, 1L }, await client.LPosCountAsync(key, "b", 10, rank: -1));
            Assert.Equal(new[] { 1L }, await client.LPosCountAsync(key, "b", 10, maxLen: 2));
            Assert.Equal(new[] { 1L, 3L }, client.Sync.LPosCount(key, "b", 2));
            Assert.Empty(await client.LPosCountAsync(key, "zzz", 5));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task blmove_survives_receive_timeout_and_moves_element()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string src = K("blsrc"), dst = K("bldst");
        try
        {
            // 立即移动
            await client.RPushAsync(src, "x");
            Assert.Equal("x", (await client.BLMoveAsync(src, dst, RedisListSide.Left, RedisListSide.Right, 1)).ToString());
            Assert.Equal(["x"], (await client.LRangeAsync(dst, 0, -1)).Select(v => v.ToString()).ToArray());

            // 长阻塞：6s 后才有人 push，必须活过 socket ReceiveTimeout(5s)
            await client.DelAsync(src);
            Task push = Task.Run(async () =>
            {
                await Task.Delay(6000);
                await client.RPushAsync(src, "late");
            });
            Stopwatch sw = Stopwatch.StartNew();
            RedisValue moved = client.Sync.BLMove(src, dst, RedisListSide.Left, RedisListSide.Right, 8);
            sw.Stop();
            await push;
            Assert.Equal("late", moved.ToString());
            Assert.True(sw.Elapsed.TotalSeconds >= 5.5, $"实际 {sw.Elapsed.TotalSeconds:F1}s");

            // 超时返回 nil
            await client.DelAsync(src);
            Assert.True((await client.BLMoveAsync(src, dst, RedisListSide.Left, RedisListSide.Right, 1)).IsNull);
        }
        finally
        {
            await client.DelAsync(src);
            await client.DelAsync(dst);
        }
    }

    [Fact]
    public async Task lmpop_blmpop_zmpop_pick_first_non_empty()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string empty = K("mp0"), list = K("mp1"), zset = K("mp2");
        try
        {
            await client.RPushAsync(list, "a", "b", "c");
            (string Key, RedisValue[] Values)? got = await client.LMPopAsync([empty, list], RedisListSide.Left, 2);
            Assert.NotNull(got);
            Assert.Equal(list, got!.Value.Key);
            Assert.Equal(["a", "b"], got.Value.Values.Select(v => v.ToString()).ToArray());

            (string Key, RedisValue[] Values)? right = client.Sync.LMPop([list], RedisListSide.Right, 5);
            Assert.Equal(["c"], right!.Value.Values.Select(v => v.ToString()).ToArray());
            Assert.Null(await client.LMPopAsync([empty, list], RedisListSide.Left));

            await client.ZAddAsync(zset, new[] { new KeyValuePair<double, string>(1, "x"), new KeyValuePair<double, string>(2, "y") });
            (string Key, (string Member, double Score)[] Items)? z = await client.ZMPopAsync([empty, zset], min: true, 2);
            Assert.Equal(zset, z!.Value.Key);
            Assert.Equal(["x", "y"], z.Value.Items.Select(i => i.Member).ToArray());
            Assert.Equal(new[] { 1.0, 2.0 }, z.Value.Items.Select(i => i.Score).ToArray());
            Assert.Null(client.Sync.ZMPop([zset], min: false));

            // BLMPOP 阻塞通路：6s 后 push，活过 ReceiveTimeout
            Task push = Task.Run(async () =>
            {
                await Task.Delay(6000);
                await client.RPushAsync(list, "late");
            });
            Stopwatch sw = Stopwatch.StartNew();
            (string Key, RedisValue[] Values)? blocked = client.Sync.BLMPop(8, [empty, list], RedisListSide.Left);
            sw.Stop();
            await push;
            Assert.Equal(["late"], blocked!.Value.Values.Select(v => v.ToString()).ToArray());
            Assert.True(sw.Elapsed.TotalSeconds >= 5.5, $"实际 {sw.Elapsed.TotalSeconds:F1}s");
            Assert.Null(await client.BLMPopAsync(1, [empty, list], RedisListSide.Left));
        }
        finally
        {
            await client.DelAsync(empty);
            await client.DelAsync(list);
            await client.DelAsync(zset);
        }
    }
}
