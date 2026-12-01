using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 流补充命令：XADD 裁剪/NOMKSTREAM、XPENDING 摘要与明细、XCLAIM、XAUTOCLAIM、XINFO、XGROUP 运维动词、XSETID。
/// 流本身 Redis 5.0 起可用；MINID/LIMIT/IDLE/XAUTOCLAIM 需 6.2+，按版本跳过。
/// </summary>
public class StreamTests
{
    private static readonly string Prefix = $"qr:st:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static IEnumerable<KeyValuePair<string, RedisValueInput>> Entry(string field, string value) =>
        new[] { new KeyValuePair<string, RedisValueInput>(field, value) };

    private static Dictionary<string, string> FlatMap(RedisResult result)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        RedisResult[] parts = result.AsArray();
        for (int i = 0; i + 1 < parts.Length; i += 2)
        {
            map[parts[i].AsValue().ToString()] = parts[i + 1].AsValue().ToString();
        }

        return map;
    }

    private static string[] Ids(RedisResult[] entries) =>
        entries.Select(e => e.AsArray()[0].AsValue().ToString()).ToArray();

    [Fact]
    public async Task xadd_maxlen_trim_and_nomkstream()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("trim"), missing = K("missing");
        try
        {
            for (int i = 0; i < 10; i++)
            {
                // 精确裁剪：~ 近似裁剪只按整节点回收，小流上可能一条都不裁
                await client.XAddAsync(key, Entry("i", i.ToString()), null, new StreamTrimOptions(MaxLen: 5, Approximate: false));
            }

            Assert.Equal(5, await client.XLenAsync(key));
            Assert.Equal(5, client.Sync.XLen(key));

            // 同步面裁剪重载（XTRIM 返回被删除条数，不是剩余长度）
            Assert.False(client.Sync.XAdd(key, Entry("i", "x"), null, new StreamTrimOptions(MaxLen: 3, Approximate: false)).IsNull);
            Assert.Equal(3, client.Sync.XLen(key));
            Assert.Equal(1, await client.XTrimAsync(key, new StreamTrimOptions(MaxLen: 2, Approximate: false)));
            Assert.Equal(2, await client.XLenAsync(key));

            // MAXLEN 与 MINID 互斥；LIMIT 只在近似裁剪时有效
            await Assert.ThrowsAsync<ArgumentException>(async () =>
                await client.XAddAsync(key, Entry("f", "v"), null, new StreamTrimOptions(MaxLen: 1, MinId: "0-1")));
            await Assert.ThrowsAsync<ArgumentException>(async () =>
                await client.XTrimAsync(key, new StreamTrimOptions(MaxLen: 1, Approximate: false, Limit: 10)));
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(missing);
        }
    }

    /// <summary>NOMKSTREAM 是 Redis 6.2+ 选项（5.0 会把它当成条目 ID 而报 Invalid stream ID）。</summary>
    [Fact]
    public async Task xadd_nomkstream_does_not_create_missing_stream()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string missing = K("nomk");
        try
        {
            Assert.True((await client.XAddAsync(missing, Entry("f", "v"), null, null, noMkStream: true)).IsNull);
            Assert.False(await client.ExistsAsync(missing));
            Assert.True(client.Sync.XAdd(missing, Entry("f", "v"), null, null, noMkStream: true).IsNull);
            Assert.False(client.Sync.Exists(missing));

            // 不带 NOMKSTREAM 时照常创建
            Assert.False((await client.XAddAsync(missing, Entry("f", "v"), null, null)).IsNull);
            Assert.True(await client.ExistsAsync(missing));
        }
        finally
        {
            await client.DelAsync(missing);
        }
    }

    [Fact]
    public async Task xadd_minid_and_limit()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("minid");
        try
        {
            await client.XAddAsync(key, Entry("i", "0"));
            string second = (await client.XAddAsync(key, Entry("i", "1"))).ToString();
            await client.XAddAsync(key, Entry("i", "2"));

            // MINID 保留 >= 该 ID 的条目：用第二条 ID 才会裁掉首条
            long trimmed = await client.XTrimAsync(key, new StreamTrimOptions(MinId: second, Approximate: false));
            Assert.Equal(1, trimmed);
            Assert.Equal(2, await client.XLenAsync(key));

            // ~ 近似裁剪只按整节点回收，小流上可能一条都不裁，所以这里只钉住"不超过上限+裕度"，
            // 真正可复现的断言交给紧随其后的精确裁剪分支。
            await client.XAddAsync(key, Entry("i", "3"), null, new StreamTrimOptions(MaxLen: 2, Limit: 100));
            long afterApprox = await client.XLenAsync(key);
            Assert.InRange(afterApprox, 2, 4);
            Assert.Equal(afterApprox - 2, client.Sync.XTrim(key, new StreamTrimOptions(MaxLen: 2, Approximate: false)));
            Assert.Equal(2, await client.XLenAsync(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task xpending_summary_detail_and_xclaim_move_ownership()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("pend"), group = "g1";
        try
        {
            await client.XAddAsync(key, Entry("f", "a"));
            await client.XAddAsync(key, Entry("f", "b"));
            await client.XAddAsync(key, Entry("f", "c"));
            string[] ids = Ids(await client.XRangeAsync(key));
            Assert.Equal(3, ids.Length);

            Assert.True(await client.XGroupCreateAsync(key, group, "0"));
            await client.XReadGroupAsync(group, "c1", new[] { new KeyValuePair<string, string>(key, ">") }, count: 10);

            StreamPendingSummary summary = await client.XPendingAsync(key, group);
            Assert.Equal(3, summary.Count);
            Assert.Equal(ids[0], summary.MinId);
            Assert.Equal(ids[2], summary.MaxId);
            Assert.Equal(("c1", 3L), summary.Consumers.Single());

            StreamPendingEntry[] detail = await client.XPendingAsync(key, group, "-", "+", 10);
            Assert.Equal(ids, detail.Select(e => e.Id).ToArray());
            Assert.All(detail, e => Assert.Equal("c1", e.Consumer));
            Assert.All(detail, e => Assert.Equal(1, e.DeliveryCount));
            Assert.Equal(3, (await client.XPendingAsync(key, group, "-", "+", 10, consumer: "c1")).Length);
            Assert.Empty(await client.XPendingAsync(key, group, "-", "+", 10, consumer: "nobody"));

            // 同步面摘要一致
            Assert.Equal(3, client.Sync.XPending(key, group).Count);
            Assert.Equal(3, client.Sync.XPending(key, group, "-", "+", 10).Length);

            // XCLAIM 转给 c2：待确认归属随之变化
            RedisResult[] claimed = await client.XClaimAsync(key, group, "c2", 0, ids);
            Assert.Equal(ids, Ids(claimed));
            StreamPendingSummary after = await client.XPendingAsync(key, group);
            Assert.Equal(("c2", 3L), after.Consumers.Single());

            // JUSTID 只回 ID 标量
            RedisResult[] justIds = await client.XClaimAsync(key, group, "c1", 0, ids, justId: true);
            Assert.Equal(ids, justIds.Select(x => x.AsValue().ToString()).ToArray());
            Assert.Equal(ids, client.Sync.XClaim(key, group, "c2", 0, ids, justId: true).Select(x => x.AsValue().ToString()).ToArray());

            // 认领后 ACK 清空
            Assert.Equal(3, await client.XAckAsync(key, group, ids));
            Assert.Equal(0, (await client.XPendingAsync(key, group)).Count);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task xautoclaim_returns_cursor_and_entries()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("auto"), group = "g1";
        try
        {
            await client.XAddAsync(key, Entry("f", "a"));
            await client.XAddAsync(key, Entry("f", "b"));
            string[] ids = Ids(await client.XRangeAsync(key));
            await client.XGroupCreateAsync(key, group, "0");
            await client.XReadGroupAsync(group, "c1", new[] { new KeyValuePair<string, string>(key, ">") }, count: 10);

            (string NextCursor, RedisResult[] Entries, string[] DeletedIds) got =
                await client.XAutoClaimAsync(key, group, "c2", 0, "0-0", count: 1);
            Assert.Single(got.Entries);
            Assert.Equal(ids[0], Ids(got.Entries)[0]);
            Assert.Equal(ids[1], got.NextCursor);

            (string NextCursor, RedisResult[] Entries, string[] DeletedIds) rest = client.Sync.XAutoClaim(key, group, "c2", 0, got.NextCursor);
            Assert.Single(rest.Entries);
            Assert.Equal("0-0", rest.NextCursor);

            // 再认领一轮：min-idle=0 会把全部条目转给 c3，游标归零
            (string NextCursor, RedisResult[] Entries, string[] DeletedIds) again =
                await client.XAutoClaimAsync(key, group, "c3", 0, "0-0");
            Assert.Equal(2, again.Entries.Length);
            Assert.Equal("0-0", again.NextCursor);
            Assert.Equal(("c3", 2L), (await client.XPendingAsync(key, group)).Consumers.Single());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task xinfo_stream_groups_consumers_shapes()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("info"), group = "g1";
        try
        {
            await client.XAddAsync(key, Entry("f", "a"));
            await client.XGroupCreateAsync(key, group, "0");
            await client.XReadGroupAsync(group, "c1", new[] { new KeyValuePair<string, string>(key, ">") });

            Dictionary<string, string> stream = FlatMap(await client.XInfoStreamAsync(key));
            Assert.Equal("1", stream["length"]);
            Assert.Equal("1", stream["groups"]);
            Assert.Equal("1", FlatMap(client.Sync.XInfoStream(key))["length"]);

            RedisResult[] groups = await client.XInfoGroupsAsync(key);
            Assert.Single(groups);
            Dictionary<string, string> g = FlatMap(groups[0]);
            Assert.Equal(group, g["name"]);
            Assert.Equal("1", g["pending"]);
            Assert.Equal(group, FlatMap(client.Sync.XInfoGroups(key)[0])["name"]);

            RedisResult[] consumers = await client.XInfoConsumersAsync(key, group);
            Assert.Single(consumers);
            Assert.Equal("c1", FlatMap(consumers[0])["name"]);
            Assert.Equal("c1", FlatMap(client.Sync.XInfoConsumers(key, group)[0])["name"]);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task xgroup_operations_and_xsetid()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("grp"), group = "g1";
        try
        {
            await client.XAddAsync(key, Entry("f", "a"));
            string id = Ids(await client.XRangeAsync(key))[0];
            await client.XGroupCreateAsync(key, group, "0");
            await client.XReadGroupAsync(group, "c1", new[] { new KeyValuePair<string, string>(key, ">") });

            Assert.True(await client.XGroupSetIdAsync(key, group, id));
            Assert.Equal(id, FlatMap((await client.XInfoGroupsAsync(key))[0])["last-delivered-id"]);
            Assert.True(client.Sync.XGroupSetId(key, group, "0"));

            // 删除消费者返回其待确认数（c1 有 1 条）；不存在的消费者返回 0
            Assert.Equal(1, await client.XGroupDelConsumerAsync(key, group, "c1"));
            Assert.Equal(0, client.Sync.XGroupDelConsumer(key, group, "nosuch"));

            Assert.True(await client.XSetIdAsync(key, id));
            Assert.Equal(id, FlatMap(await client.XInfoStreamAsync(key))["last-generated-id"]);
            Assert.True(client.Sync.XSetId(key, id));

            Assert.Equal(1, await client.XGroupDestroyAsync(key, group));
            Assert.Equal(0, client.Sync.XGroupDestroy(key, group));
            Assert.Empty(await client.XInfoGroupsAsync(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    /// <summary>XGROUP CREATECONSUMER 是 Redis 6.2+ 子命令（5.0 会报 Unknown subcommand）。</summary>
    [Fact]
    public async Task xgroup_createconsumer_is_idempotent()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("cc"), group = "g1";
        try
        {
            await client.XAddAsync(key, Entry("f", "a"));
            await client.XGroupCreateAsync(key, group, "0");

            Assert.True(await client.XGroupCreateConsumerAsync(key, group, "c2"));
            Assert.False(await client.XGroupCreateConsumerAsync(key, group, "c2"));
            Assert.True(client.Sync.XGroupCreateConsumer(key, group, "c3"));
            Assert.False(client.Sync.XGroupCreateConsumer(key, group, "c3"));
            Assert.Equal(0, await client.XGroupDelConsumerAsync(key, group, "c2"));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}
