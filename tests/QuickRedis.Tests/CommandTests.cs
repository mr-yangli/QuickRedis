using System.Globalization;
using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 命令覆盖集成测试：本机 127.0.0.1:6379 db12 在线时执行，否则动态跳过。
/// 6.2 / 7.0 才引入的命令按服务器版本跳过（本机为 5.0.14）。
/// </summary>
public class CommandTests
{
    private static readonly string Prefix = $"qr:cmd:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task string_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("str");
        string key2 = K("str2");
        string a = K("msnx:a");
        string b = K("msnx:b");
        try
        {
            await client.SetAsync(key, "10");
            Assert.Equal(7, await client.DecrByAsync(key, 3));
            Assert.Equal("7.5", (await client.IncrByFloatAsync(key, 0.5)).ToString());
            Assert.Equal("7.", (await client.GetRangeAsync(key, 0, 1)).ToString());
            Assert.Equal(3, await client.SetRangeAsync(key, 0, "ab"));
            Assert.Equal("ab5", (await client.GetAsync(key)).ToString());

            Assert.True(await client.SetExAsync(key2, "v", TimeSpan.FromSeconds(60)));
            Assert.True(await client.TtlAsync(key2) > 0);

            Assert.True(await client.MSetNxAsync([new(a, "1"), new(b, "2")]));
            Assert.False(await client.MSetNxAsync([new(a, "3"), new(b, "4")]));
            Assert.Equal("1", (await client.GetAsync(a)).ToString());
        }
        finally
        {
            await client.DelAsync(key, key2, a, b);
        }
    }

    [Fact]
    public async Task getdel_and_getex()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("getdel");
        try
        {
            await client.SetAsync(key, "v");
            Assert.Equal("v", (await client.GetExAsync(key, TimeSpan.FromSeconds(60))).ToString());
            Assert.True(await client.TtlAsync(key) > 0);
            Assert.Equal("v", (await client.GetExAsync(key, persist: true)).ToString());
            Assert.Equal(-1, await client.TtlAsync(key));
            Assert.Equal("v", (await client.GetDelAsync(key)).ToString());
            Assert.False(await client.ExistsAsync(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task hash_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("hash");
        try
        {
            Assert.True(await client.HSetNxAsync(key, "f", "1"));
            Assert.False(await client.HSetNxAsync(key, "f", "2"));
            Assert.Equal("1.5", (await client.HIncrByFloatAsync(key, "f", 0.5)).ToString());
            await client.HSetAsync(key, "long", "abcde");
            Assert.Equal(5, await client.HStrLenAsync(key, "long"));

            var seen = new HashSet<string>();
            long cursor = 0;
            do
            {
                (cursor, RedisValue[] items) = await client.HScanAsync(key, cursor, count: 1);
                for (int i = 0; i + 1 < items.Length; i += 2)
                {
                    seen.Add(items[i].ToString());
                }
            }
            while (cursor != 0);
            Assert.Contains("f", seen);
            Assert.Contains("long", seen);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task hrandfield()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("hrand");
        try
        {
            await client.HMSetAsync(key, new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" });
            Assert.Equal(2, (await client.HRandFieldAsync(key, 2)).Length);
            Assert.Equal(4, (await client.HRandFieldAsync(key, 2, withValues: true)).Length);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task list_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("list");
        string dst = K("list:dst");
        string missing = K("list:missing");
        string empty = K("list:empty");
        try
        {
            await client.RPushAsync(key, "a", "b", "c");
            Assert.Equal(4, await client.LInsertAsync(key, true, "b", "x"));
            Assert.Equal(["a", "x", "b", "c"], (await client.LRangeAsync(key, 0, -1)).Select(v => v.ToString()).ToArray());
            Assert.Equal(5, await client.LPushXAsync(key, "head"));
            Assert.Equal(0, await client.LPushXAsync(missing, "nope"));
            Assert.Equal("c", (await client.RPopLPushAsync(key, dst)).ToString());
            Assert.True(await client.LTrimAsync(key, 0, 1));
            Assert.Equal(2, await client.LLenAsync(key));

            // 5.x 的阻塞超时只接受整数秒（小数需 6.0+）。
            Assert.Null(await client.BLPopAsync([empty], 1));
            await client.RPushAsync(key, "tail");
            (string Key, RedisValue Value)? popped = await client.BRPopAsync([empty, key], 2);
            Assert.NotNull(popped);
            Assert.Equal(key, popped.Value.Key);
            Assert.Equal("tail", popped.Value.Value.ToString());
        }
        finally
        {
            await client.DelAsync(key, dst, missing, empty);
        }
    }

    [Fact]
    public async Task lmove_and_lpos()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string src = K("lmove:src");
        string dst = K("lmove:dst");
        try
        {
            await client.RPushAsync(src, "a", "b", "c");
            Assert.Equal("a", (await client.LMoveAsync(src, dst, RedisListSide.Left, RedisListSide.Right)).ToString());
            Assert.Equal(["a"], (await client.LRangeAsync(dst, 0, -1)).Select(v => v.ToString()).ToArray());
            Assert.Equal(1, await client.LPosAsync(src, "c"));
            Assert.Null(await client.LPosAsync(src, "zzz"));
        }
        finally
        {
            await client.DelAsync(src, dst);
        }
    }

    [Fact]
    public async Task set_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string a = K("set:a");
        string b = K("set:b");
        string dst = K("set:dst");
        try
        {
            await client.SAddAsync(a, "1", "2", "3");
            await client.SAddAsync(b, "3", "4");
            Assert.True(await client.SMoveAsync(a, b, "1"));
            Assert.False(await client.SIsMemberAsync(a, "1"));
            Assert.True(await client.SIsMemberAsync(b, "1"));
            Assert.Equal(4, await client.SUnionStoreAsync(dst, a, b));
            Assert.Equal(1, await client.SInterStoreAsync(dst, a, b));
            Assert.Equal(1, await client.SDiffStoreAsync(dst, a, b));

            var seen = new HashSet<string>();
            long cursor = 0;
            do
            {
                (cursor, RedisValue[] items) = await client.SScanAsync(b, cursor, count: 1);
                foreach (RedisValue item in items)
                {
                    seen.Add(item.ToString());
                }
            }
            while (cursor != 0);
            Assert.Equal(["1", "3", "4"], seen.OrderBy(x => x).ToArray());
        }
        finally
        {
            await client.DelAsync(a, b, dst);
        }
    }

    [Fact]
    public async Task smismember_and_sintercard()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string a = K("smis:a");
        string b = K("smis:b");
        try
        {
            await client.SAddAsync(a, "1", "2");
            await client.SAddAsync(b, "2", "3");
            bool[] expected = [true, false];
            Assert.Equal(expected, await client.SMIsMemberAsync(a, ["1", "9"]));
            try
            {
                Assert.Equal(1, await client.SInterCardAsync([a, b]));
            }
            catch (RedisServerException ex) when (ex.RedisMessage.Contains("unknown command", StringComparison.OrdinalIgnoreCase))
            {
                // SINTERCARD 需要 7.0
            }
        }
        finally
        {
            await client.DelAsync(a, b);
        }
    }

    [Fact]
    public async Task sorted_set_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("zset");
        string dst = K("zset:dst");
        try
        {
            await client.ZAddAsync(key, [new(1, "a"), new(2, "b"), new(3, "c")]);
            Assert.Equal(3, await client.ZCountAsync(key, "-inf", "+inf"));
            Assert.Equal(2, await client.ZCountAsync(key, "(1", "3"));
            Assert.Equal(["a", "1", "b", "2"], (await client.ZRangeByScoreAsync(key, "-inf", "+inf", withScores: true, offset: 0, count: 2)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["c", "b", "a"], (await client.ZRevRangeByScoreAsync(key, "+inf", "-inf")).Select(v => v.ToString()).ToArray());
            Assert.Equal(1, await client.ZRevRankAsync(key, "b"));
            Assert.Equal(["a", "1"], (await client.ZPopMinAsync(key)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["c", "3"], (await client.ZPopMaxAsync(key)).Select(v => v.ToString()).ToArray());

            await client.ZAddAsync(key, [new(1, "a"), new(2, "b"), new(3, "c")]);
            Assert.Equal(1, await client.ZRemRangeByScoreAsync(key, "-inf", "1"));
            Assert.Equal(1, await client.ZRemRangeByRankAsync(key, 0, 0));
            Assert.Equal(1, await client.ZCardAsync(key));

            await client.ZAddAsync(key, [new(1, "a"), new(2, "b")]);
            Assert.Equal(3, await client.ZUnionStoreAsync(dst, [key, key], [2, 3]));
            Assert.Equal("10", (await client.ZScoreAsync(dst, "b")).ToString());
            Assert.Equal(3, await client.ZInterStoreAsync(dst, [key, key]));

            var seen = new HashSet<string>();
            long cursor = 0;
            do
            {
                (cursor, RedisValue[] items) = await client.ZScanAsync(key, cursor, count: 1);
                for (int i = 0; i + 1 < items.Length; i += 2)
                {
                    seen.Add(items[i].ToString());
                }
            }
            while (cursor != 0);
            Assert.Equal(["a", "b", "c"], seen.OrderBy(x => x).ToArray());
        }
        finally
        {
            await client.DelAsync(key, dst);
        }
    }

    [Fact]
    public async Task zmscore_and_zrandmember()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("zmscore");
        try
        {
            await client.ZAddAsync(key, [new(1, "a"), new(2, "b")]);
            RedisValue[] scores = await client.ZMScoreAsync(key, ["a", "missing"]);
            Assert.Equal("1", scores[0].ToString());
            Assert.True(scores[1].IsNull);
            Assert.Equal(2, (await client.ZRandMemberAsync(key, 2)).Length);
            Assert.Equal(4, (await client.ZRandMemberAsync(key, 2, withScores: true)).Length);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task key_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("key");
        string renamed = K("key:renamed");
        string restored = K("key:restored");
        try
        {
            await client.SetAsync(key, "v");
            Assert.Equal(1, await client.TouchAsync(key));
            Assert.True(await client.RenameNxAsync(key, renamed));
            Assert.False(await client.RenameNxAsync(renamed, renamed));
            Assert.Equal("v", (await client.GetAsync(renamed)).ToString());

            RedisValue dump = await client.DumpAsync(renamed);
            Assert.False(dump.IsNull);
            Assert.True(await client.RestoreAsync(restored, 0, dump.ToArray()!));
            Assert.Equal("v", (await client.GetAsync(restored)).ToString());

            Assert.Contains(renamed, (await client.KeysAsync(Prefix + "*")).Select(v => v.ToString()).ToArray());
            Assert.False((await client.RandomKeyAsync()).IsNull);
            Assert.Equal(1, await client.ExistsManyAsync([renamed, K("nope")]));
            Assert.Equal(2, await client.UnlinkAsync(renamed, restored));
            Assert.False(await client.ExistsAsync(renamed));
        }
        finally
        {
            await client.DelAsync(key, renamed, restored);
        }
    }

    [Fact]
    public async Task expiretime_and_copy()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("exptime");
        string copy = K("exptime:copy");
        try
        {
            await client.SetAsync(key, "v", TimeSpan.FromSeconds(60));
            Assert.True(await client.CopyAsync(key, copy));
            Assert.Equal("v", (await client.GetAsync(copy)).ToString());
            try
            {
                long at = await client.ExpireTimeAsync(key);
                Assert.True(at > DateTimeOffset.UtcNow.ToUnixTimeSeconds());
            }
            catch (RedisServerException ex) when (ex.RedisMessage.Contains("unknown command", StringComparison.OrdinalIgnoreCase))
            {
                // EXPIRETIME 需要 7.0
            }
        }
        finally
        {
            await client.DelAsync(key, copy);
        }
    }

    [Fact]
    public async Task scan_traverses_all_keys()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string scanPrefix = Prefix + "scan:";
        var keys = Enumerable.Range(0, 50).Select(i => $"{scanPrefix}{i}").ToArray();
        try
        {
            foreach (string key in keys)
            {
                await client.SetAsync(key, "1");
            }

            var seen = new HashSet<string>();
            long cursor = 0;
            do
            {
                (cursor, RedisValue[] items) = await client.ScanAsync(cursor, match: scanPrefix + "*", count: 10);
                foreach (RedisValue item in items)
                {
                    seen.Add(item.ToString());
                }
            }
            while (cursor != 0);

            Assert.Equal(keys.OrderBy(x => x).ToArray(), seen.OrderBy(x => x).ToArray());
        }
        finally
        {
            await client.DelAsync(keys);
        }
    }

    [Fact]
    public async Task bitmap_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bits");
        string key2 = K("bits2");
        string dst = K("bits:dst");
        try
        {
            Assert.False(await client.SetBitAsync(key, 7, true));
            Assert.True(await client.GetBitAsync(key, 7));
            Assert.Equal(1, await client.BitCountAsync(key));
            Assert.Equal(1, await client.BitCountAsync(key, 0, 0));
            Assert.Equal(7, await client.BitPosAsync(key, true));
            await client.SetBitAsync(key2, 7, true);
            Assert.Equal(1, await client.BitOpAsync("AND", dst, key, key2));
            Assert.True(await client.GetBitAsync(dst, 7));
        }
        finally
        {
            await client.DelAsync(key, key2, dst);
        }
    }

    [Fact]
    public async Task hyperloglog_merge()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string a = K("hll:a");
        string b = K("hll:b");
        string dst = K("hll:dst");
        try
        {
            await client.PfAddAsync(a, "x", "y", "z");
            await client.PfAddAsync(b, "y", "z", "w");
            Assert.True(await client.PfMergeAsync(dst, a, b));
            Assert.Equal(4, await client.PfCountAsync(dst));
        }
        finally
        {
            await client.DelAsync(a, b, dst);
        }
    }

    [Fact]
    public async Task geo_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("geo");
        try
        {
            Assert.Equal(2, await client.GeoAddAsync(key, [
                (13.361389, 38.115556, "Palermo"),
                (15.087269, 37.502669, "Catania")
            ]));
            RedisValue dist = await client.GeoDistanceAsync(key, "Palermo", "Catania");
            double distance = double.Parse(dist.ToString(), CultureInfo.InvariantCulture);
            Assert.InRange(distance, 166, 167);

            (double Longitude, double Latitude)?[] positions = await client.GeoPosAsync(key, ["Palermo", "Missing"]);
            Assert.NotNull(positions[0]);
            Assert.InRange(positions[0]!.Value.Longitude, 13.36, 13.37);
            Assert.InRange(positions[0]!.Value.Latitude, 38.11, 38.12);
            Assert.Null(positions[1]);

            RedisValue[] hashes = await client.GeoHashAsync(key, ["Palermo"]);
            Assert.Equal(11, hashes[0].ToString().Length);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task stream_extras_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("stream");
        string groupKey = K("stream:group");
        try
        {
            RedisValue id1 = await client.XAddAsync(key, "sensor", "1");
            Assert.Contains("-", id1.ToString());
            RedisValue id2 = await client.XAddAsync(key, [new("sensor", "2"), new("unit", "c")]);
            Assert.Equal(2, await client.XLenAsync(key));

            RedisResult[] entries = await client.XRangeAsync(key);
            Assert.Equal(2, entries.Length);
            Assert.Equal(id1.ToString(), entries[0].AsArray()[0].AsValue().ToString());
            RedisResult[] rev = await client.XRevRangeAsync(key, count: 1);
            Assert.Equal(id2.ToString(), rev[0].AsArray()[0].AsValue().ToString());

            RedisResult[] read = await client.XReadAsync([new(key, "0")]);
            Assert.Single(read);
            Assert.Equal(key, read[0].AsArray()[0].AsValue().ToString());
            Assert.Equal(2, read[0].AsArray()[1].AsArray().Length);

            Assert.Equal(1, await client.XDelAsync(key, id1.ToString()));
            Assert.Equal(1, await client.XLenAsync(key));
            Assert.Equal(1, await client.XTrimAsync(key, 0, approximate: false));
            Assert.Equal(0, await client.XLenAsync(key));

            Assert.True(await client.XGroupCreateAsync(groupKey, "g1", "0", mkStream: true));
            await client.XAddAsync(groupKey, "f", "v");
            RedisResult[] groupRead = await client.XReadGroupAsync("g1", "c1", [new(groupKey, ">")]);
            Assert.Single(groupRead);
            RedisResult[] groupEntries = groupRead[0].AsArray()[1].AsArray();
            Assert.Single(groupEntries);
            string entryId = groupEntries[0].AsArray()[0].AsValue().ToString();
            Assert.Equal(1, await client.XAckAsync(groupKey, "g1", entryId));
        }
        finally
        {
            await client.DelAsync(key, groupKey);
        }
    }

    [Fact]
    public async Task server_extras()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        (long seconds, long _) = await client.TimeAsync();
        Assert.InRange(seconds, DateTimeOffset.UtcNow.ToUnixTimeSeconds() - 5, DateTimeOffset.UtcNow.ToUnixTimeSeconds() + 5);

        Dictionary<string, string> config = await client.ConfigGetAsync("maxmemory");
        Assert.True(config.ContainsKey("maxmemory"));

        string script = "return 1";
        RedisValue sha = await client.ScriptLoadAsync(script);
        Assert.True((await client.ScriptExistsAsync(sha.ToString()))[0]);

        // 不做 SCRIPT FLUSH：它会清掉共享服务器上所有人的脚本缓存，
        // 并与并行运行的 ScriptingTests 互相打断。用"从未加载过的 sha 必为 false"覆盖同一断言面。
        string neverLoaded = new('a', 40);
        Assert.False((await client.ScriptExistsAsync(neverLoaded))[0]);
        bool[] both = await client.ScriptExistsAsync(CancellationToken.None, sha.ToString(), neverLoaded);
        Assert.Equal(new[] { true, false }, both);
    }

    [Fact]
    public async Task client_name_roundtrip_on_single_connection()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        Assert.True(await client.ClientSetNameAsync("quickredis-test"));
        Assert.Equal("quickredis-test", (await client.ClientGetNameAsync()).ToString());
    }

    [Fact]
    public async Task binary_value_roundtrip()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("binary");
        try
        {
            byte[] payload = [0, 1, 2, 255, 13, 10, 254];
            await client.SetAsync(key, payload);
            Assert.Equal(payload, (await client.GetAsync(key)).ToArray());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task pubsub_channel_and_pattern()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string channel = Prefix + "chan";
        string pattern = Prefix + "news.*";
        string patternChannel = Prefix + "news.tech";

        var channelTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var patternTcs = new TaskCompletionSource<(string Pattern, string Channel, string Body)>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using QuickRedisSubscriber subscriber = await client.SubscribeAsync(
            (ch, body) => channelTcs.TrySetResult(body.ToString()),
            (pat, ch, body) => patternTcs.TrySetResult((pat, ch, body.ToString()))
        );
        await subscriber.SubscribeAsync([channel]);
        await subscriber.PSubscribeAsync([pattern]);

        // 订阅在服务端异步生效：轮询 NUMSUB 直到确认。
        for (int i = 0; i < 100; i++)
        {
            RedisValue[] numsub = await client.PubSubNumSubAsync([channel]);
            if (numsub.Length >= 2 && numsub[1].ToInt64() >= 1)
            {
                break;
            }

            await Task.Delay(20);
        }

        Assert.True(await client.PublishAsync(channel, "hello") >= 1);
        string body = await channelTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("hello", body);

        Assert.True(await client.PublishAsync(patternChannel, "world") >= 1);
        (string pat, string ch, string patternBody) = await patternTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(pattern, pat);
        Assert.Equal(patternChannel, ch);
        Assert.Equal("world", patternBody);

        Assert.Contains(channel, (await client.PubSubChannelsAsync(Prefix + "*")).Select(v => v.ToString()).ToArray());
        Assert.True(subscriber.IsAlive);
        await subscriber.UnsubscribeAsync([channel]);
        await subscriber.PUnsubscribeAsync([pattern]);
    }

    /// <summary>
    /// SSUBSCRIBE / SPUBLISH（Redis 7.0+ 分片频道）：消息必须回到分片订阅者，
    /// SHARDNUMSUB 能看到订阅，SUNSUBSCRIBE 后计数归零。本机 5.0.14 不支持，按版本跳过。
    /// </summary>
    [Fact]
    public async Task shard_pubsub_delivers_to_ssubscribe_and_stops_after_sunsubscribe()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string channel = Prefix + "shard";

        var got = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using QuickRedisSubscriber subscriber = await client.ShardSubscribeAsync(
            channel,
            (ch, body) => got.TrySetResult($"{ch}|{body}")
        );

        for (int i = 0; i < 100 && ShardSubscribers(client, channel) < 1; i++)
        {
            await Task.Delay(20);
        }

        Assert.Equal(1, ShardSubscribers(client, channel));
        Assert.Contains(channel, (await client.PubSubShardChannelsAsync(Prefix + "*")).Select(v => v.ToString()).ToArray());

        Assert.True(await client.SPublishAsync(channel, "sharded") >= 1);
        Assert.Equal($"{channel}|sharded", await got.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(subscriber.IsAlive);

        await subscriber.SUnsubscribeAsync([channel]);
        for (int i = 0; i < 100 && ShardSubscribers(client, channel) > 0; i++)
        {
            await Task.Delay(20);
        }

        Assert.Equal(0, ShardSubscribers(client, channel));
    }

    /// <summary>
    /// 订阅被服务端拒绝时必须当场抛：低版本没有 SSUBSCRIBE 时，接收循环以前会把那条 -ERR
    /// 当成"非数组回复"跳过，调用方拿到一个 IsAlive=True 却永远收不到消息的订阅者。
    /// </summary>
    [Fact]
    public async Task shard_subscribe_reports_rejection_instead_of_running_silent()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string channel = Prefix + "shard.reject";

        try
        {
            await using QuickRedisSubscriber subscriber = await client.ShardSubscribeAsync(
                channel,
                (_, _) => { });
            Assert.True(subscriber.IsAlive);
            Assert.Null(subscriber.LastError);
        }
        catch (RedisServerException ex)
        {
            // Redis < 7.0：报错本身可接受，关键是不能静默
            Assert.Contains("unknown command", ex.Message, StringComparison.OrdinalIgnoreCase);
        }
    }

    /// <summary>SubscribeAndWaitAsync：确认到位才返回，且后续消息照常投递。</summary>
    [Fact]
    public async Task subscribe_and_wait_returns_only_after_confirmation()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string channel = Prefix + "chan.wait";
        var got = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using QuickRedisSubscriber subscriber = await client.SubscribeAndWaitAsync(
            [channel], (ch, body) => got.TrySetResult($"{ch}|{body}"));

        Assert.True(subscriber.IsAlive);
        Assert.Null(subscriber.LastError);
        Assert.True(await client.PublishAsync(channel, "confirmed") >= 1);
        Assert.Equal($"{channel}|confirmed", await got.Task.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    /// <summary>PUBSUB SHARDNUMSUB 返回 频道/数量 交替的扁平数组，这里取该频道的订阅者数。</summary>
    private static long ShardSubscribers(QuickRedisClient client, string channel)
    {
        RedisValue[] flat = client.Sync.Execute(string.Empty, false, "PUBSUB", "SHARDNUMSUB", channel).AsArray()
            .Select(x => x.AsValue()).ToArray();
        return flat.Length >= 2 ? flat[1].ToInt64() : 0;
    }

    [Fact]
    public async Task transaction_exec_returns_queued_results()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("tx");
        string counter = K("tx:counter");
        try
        {
            await using QuickRedisTransaction tx = await client.BeginTransactionAsync();
            tx.QueueSet(key, "1").QueueIncr(counter);
            RedisValue[]? results = await tx.ExecAsync();
            Assert.NotNull(results);
            Assert.Equal(["OK", "1"], results.Select(v => v.ToString()).ToArray());
            Assert.Equal("1", (await client.GetAsync(counter)).ToString());
        }
        finally
        {
            await client.DelAsync(key, counter);
        }
    }

    [Fact]
    public async Task transaction_watch_abort_returns_null()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        await using var other = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("tx:watch");
        try
        {
            await client.SetAsync(key, "0");
            await using QuickRedisTransaction tx = await client.BeginTransactionAsync([key]);
            tx.QueueSet(key, "1");
            await other.SetAsync(key, "2");
            Assert.Null(await tx.ExecAsync());
            Assert.Equal("2", (await client.GetAsync(key)).ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task transaction_watch_success_commits()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("tx:watch:ok");
        try
        {
            await client.SetAsync(key, "0");
            await using QuickRedisTransaction tx = await client.BeginTransactionAsync([key]);
            tx.QueueIncr(key);
            RedisValue[]? results = await tx.ExecAsync();
            Assert.NotNull(results);
            Assert.Equal("1", results[0].ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task transaction_dispose_without_exec_does_not_leak_multi()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        // 单连接池：强制复用同一条连接，验证未 EXEC 的事务不会把 MULTI 状态带回池。
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string key = K("tx:leak");
        try
        {
            await using (QuickRedisTransaction tx = await client.BeginTransactionAsync())
            {
                tx.QueueSet(key, "never");
            }

            Assert.True(await client.PingAsync());
            Assert.False(await client.ExistsAsync(key));
            Assert.True(await client.SetAsync(key, "after"));
            Assert.Equal("after", (await client.GetAsync(key)).ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task transaction_rejects_queue_and_second_exec_after_finish()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string counter = K("tx:once");
        try
        {
            await using QuickRedisTransaction tx = await client.BeginTransactionAsync();
            tx.QueueIncr(counter);
            RedisValue[]? results = await tx.ExecAsync();
            Assert.NotNull(results);
            Assert.Equal("1", results![0].ToString());

            Assert.Throws<InvalidOperationException>(() => { tx.QueueIncr(counter); });
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await tx.ExecAsync());
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await tx.DiscardAsync());

            // 第二次 Exec 若真的重发命令，计数会变成 2。
            Assert.Equal("1", (await client.GetAsync(counter)).ToString());
            Assert.True(await client.PingAsync());
        }
        finally
        {
            await client.DelAsync(counter);
        }
    }

    [Fact]
    public async Task hash_sync_helpers_roundtrip_without_multiplexed_reader()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("hash:sync");
        try
        {
            Assert.Equal(1, client.HSet(key, "a", "1"));
            Assert.Equal(0, client.HSet(key, "a", "2"));

            Dictionary<string, RedisValue> values = client.HGetAll(key);
            Assert.Equal("2", values["a"].ToString());
            Assert.Equal("2", (await client.HGetAsync(key, "a")).ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task eval_preencoded_script_returns_scalars_tables_and_binary_args()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("eval:pre");
        byte[] tableScript = System.Text.Encoding.UTF8.GetBytes("return {KEYS[1], ARGV[2]}");
        byte[] binary = [0xE4, 0xB8, 0xAD];
        try
        {
            // 表回复：RedisResult 保真（AsValue() 路径会丢表）。
            RedisResult table = await client.EvalAsync(tableScript, key, [key, binary]);
            Assert.True(table.IsArray);
            RedisResult[] items = table.AsArray();
            Assert.Equal(2, items.Length);
            Assert.Equal(key, items[0].AsValue().ToString());
            Assert.True(binary.AsSpan().SequenceEqual(items[1].AsValue().AsSpan));

            // 标量回复 + 无 key 调用。
            RedisResult scalar = await client.EvalAsync(
                System.Text.Encoding.UTF8.GetBytes("return 7"),
                string.Empty
            );
            Assert.Equal(7, scalar.AsValue().ToInt64());

            // 同步路径。
            RedisResult synced = client.Eval(tableScript, key, [key, binary]);
            Assert.True(synced.IsArray);
            Assert.True(binary.AsSpan().SequenceEqual(synced.AsArray()[1].AsValue().AsSpan));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}