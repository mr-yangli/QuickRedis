using System.Text;
using QuickRedis;
using QuickRedis.Internal;

namespace QuickRedis.Tests;

/// <summary>
/// 集群路径集成测试：本机三主集群（7001-7003）在线时执行，否则动态跳过。
/// 覆盖槽位计算与服务器真值对齐、MOVED 跟随、hashtag 同槽、CROSSSLOT 报错、集群只允许 db0。
/// 清理必须逐键 DEL：跨槽多键 DEL 本身就会被服务器拒。
/// </summary>
public class ClusterTests
{
    private static readonly string Prefix = $"qr:cl:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static int SlotOf(string key) => RedisSlot.GetSlot(Encoding.UTF8.GetBytes(key));

    /// <summary>向服务器要真值槽位（CLUSTER KEYSLOT 是节点本地计算，任意节点都可问）。</summary>
    private static int ServerSlot(QuickRedisClient client, string key) =>
        (int)client.Execute("", false, "CLUSTER", "KEYSLOT", key).AsValue().ToInt64();

    [Fact]
    public async Task cluster_routes_keys_across_slots_async_and_sync()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        var keys = Enumerable.Range(0, 24).Select(i => K("slot:" + i)).ToArray();
        try
        {
            // 24 个不同名字必然落在多个槽/多个节点上。
            Assert.True(keys.Select(SlotOf).Distinct().Count() > 3, "用例键应分散在多个槽");

            for (int i = 0; i < keys.Length; i++)
            {
                Assert.True(await client.SetAsync(keys[i], "v" + i));
            }

            for (int i = 0; i < keys.Length; i++)
            {
                Assert.Equal("v" + i, (await client.GetAsync(keys[i])).ToString());
                Assert.Equal("v" + i, client.Sync.Get(keys[i]).ToString());
            }

            Assert.True(client.Sync.Set(K("sync:w"), "ok"));
            Assert.Equal("ok", (await client.GetAsync(K("sync:w"))).ToString());
        }
        finally
        {
            foreach (string key in keys)
            {
                await client.DelAsync(key);
            }

            await client.DelAsync(K("sync:w"));
        }
    }

    [Fact]
    public async Task cluster_slot_computation_matches_server_keyslot()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        // 空标签 "{}" 必须按整键取槽（Redis 规则），非空标签取标签内容，多个标签只认第一个。
        // 多字节键留在列表里：这里是直接向服务器要真值，能钉住"按 UTF-8 字节哈希"这一点
        //（离线断言里的同类真值见 AOT 冒烟，redis-cli 直接传 CJK 会被控制台代码页转码而不可信）。
        string[] keys =
        [
            "foo{}bar", "{}", "a{b}c{d}", "user:{1000}:profile", "foo{bar}",
            "{x}", "a{}b{c}", "abc", "", "{", "a{", "a}", "中文{标签}键",
            "中文键", "emoji-\U0001F600",
        ];

        foreach (string key in keys)
        {
            Assert.Equal(ServerSlot(client, key), SlotOf(key));
        }
    }

    /// <summary>
    /// 逐主节点 SCRIPT LOAD 的真集群证据：每个节点的 SCRIPT EXISTS 都为真，
    /// 且**不带脚本原文**的 EVALSHA 在跨槽键上不会报 NOSCRIPT。
    /// （反向验证过：把 helper 换成单节点 ScriptLoadAsync 后，本用例稳定报 NOSCRIPT。）
    /// </summary>
    [Fact]
    public async Task cluster_script_load_all_masters_primes_every_node()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);
        // 脚本必须每次唯一：共享靶上同名脚本早被前一轮缓存了，固定内容会让本用例永远通过。
        string script = $"return 7 -- {Guid.NewGuid():N}";
        string sha = await client.ScriptLoadAllMastersAsync(script);
        Assert.Equal(40, sha.Length);

        ITopologyRouter router = (ITopologyRouter)client.RouterForDiagnostics;
        IReadOnlyList<RedisConnectionPool> masters = await router.ResolveAllMastersAsync();
        Assert.True(masters.Count >= 2, $"集群应有至少两个主节点，实际 {masters.Count}");
        foreach (RedisConnectionPool pool in masters)
        {
            RedisResult reply = await pool.SendAsync(RespWriter.Encode("SCRIPT", "EXISTS", sha));
            Assert.True(reply.AsArray()[0].AsValue().ToBoolean(), "该主节点未缓存脚本");
        }

        // 脚本只 return 常量，不会创建路由键，因此无需清理
        for (int i = 0; i < 16; i++)
        {
            Assert.Equal(7, (await client.EvalShaAsync(sha, [$"{Prefix}sha:{i}"], [])).ToInt64());
        }
    }

    [Fact]
    public async Task cluster_follows_moved_from_single_seed()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var seedOnly = QuickRedisClient.Cluster(RedisClusterServer.SingleSeed);

        Assert.True(ForeignKey(seedOnly, out string key, out int slot), "应能构造出不由种子节点持有的键");
        try
        {
            // 种子节点不持有该槽：写入必须靠 MOVED 重定向才能成功。
            Assert.True(await seedOnly.SetAsync(key, "moved-ok"));
            Assert.Equal("moved-ok", (await seedOnly.GetAsync(key)).ToString());
            Assert.Equal(slot, SlotOf(key));
        }
        finally
        {
            await seedOnly.DelAsync(key);
        }
    }

    [Fact]
    public async Task cluster_empty_hashtag_key_is_readable_from_any_seed()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var full = QuickRedisClient.Cluster(RedisClusterServer.Nodes);
        await using var seedOnly = QuickRedisClient.Cluster(RedisClusterServer.SingleSeed);

        string key = K("foo{}bar");
        try
        {
            Assert.True(await full.SetAsync(key, "empty-tag"));
            // 空标签若按空串取槽（slot 0），这里会去错节点拿不到值。
            Assert.Equal("empty-tag", (await seedOnly.GetAsync(key)).ToString());
            Assert.Equal(ServerSlot(full, key), SlotOf(key));
        }
        finally
        {
            await full.DelAsync(key);
        }
    }

    [Fact]
    public async Task cluster_hashtag_colocates_multi_key_commands()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        string a = K("{g1}:a"), b = K("{g1}:b"), c = K("{g1}:c");
        Assert.Equal(SlotOf(a), SlotOf(b));
        Assert.Equal(SlotOf(a), SlotOf(c));
        try
        {
            await client.MSetAsync([
                new KeyValuePair<string, RedisValueInput>(a, "1"),
                new KeyValuePair<string, RedisValueInput>(b, "2"),
            ]);

            RedisValue[] got = await client.MGetAsync([a, b, c]);
            Assert.Equal("1", got[0].ToString());
            Assert.Equal("2", got[1].ToString());
            Assert.True(got[2].IsNull);

            Assert.Equal(2, await client.DelAsync(a, b, c));
        }
        finally
        {
            await client.DelAsync(a);
            await client.DelAsync(b);
            await client.DelAsync(c);
        }
    }

    [Fact]
    public async Task cluster_crossslot_multi_key_reports_server_error()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        string a = K("xslot:a"), b = K("xslot:b");
        Assert.NotEqual(SlotOf(a), SlotOf(b));
        try
        {
            RedisServerException error = await Assert.ThrowsAsync<RedisServerException>(
                async () => await client.MGetAsync([a, b]));
            Assert.Contains("CROSSSLOT", error.RedisMessage, StringComparison.OrdinalIgnoreCase);
        }
        finally
        {
            await client.DelAsync(a);
            await client.DelAsync(b);
        }
    }

    [Fact]
    public async Task cluster_info_and_nodes_are_readable()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        string info = (await client.ClusterInfoAsync()).ToString();
        Assert.Contains("cluster_state:ok", info, StringComparison.Ordinal);

        string nodes = (await client.ClusterNodesAsync()).ToString();
        Assert.Contains("myself", nodes, StringComparison.Ordinal);
        Assert.Equal(
            RedisClusterServer.Nodes.Length,
            nodes.Split('\n').Count(line => line.Contains("master", StringComparison.Ordinal)));
    }

    [Fact]
    public void cluster_rejects_nonzero_database()
    {
        // 集群节点直接拒绝 SELECT，带 defaultDatabase 会在握手阶段失败，故入口即报错（无需服务器）。
        ArgumentException fromFactory = Assert.Throws<ArgumentException>(
            () => QuickRedisClient.Cluster("127.0.0.1:7001,defaultDatabase=12")); // 靶无关：构造期即抛，不连服务器
        Assert.Contains("db0", fromFactory.Message, StringComparison.Ordinal);

        var options = new RedisOptions
        {
            Topology = RedisTopology.Cluster,
            Primary = new RedisEndPoint("127.0.0.1", 7001, Database: 3),
        };
        Assert.Throws<ArgumentException>(() => QuickRedisClient.Create(options));
    }

    [Fact]
    public async Task cluster_scan_fanout_covers_keys_on_every_master()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        // 60 个不同名字必然散落在多个节点的槽上；单节点 SCAN 只能看到其中一部分。
        string[] keys = Enumerable.Range(0, 60).Select(i => K($"fan:{i}")).ToArray();
        try
        {
            foreach (string key in keys)
            {
                Assert.True(await client.SetAsync(key, "v"));
            }

            string[] scanned = await client.ScanKeysAllAsync(match: Prefix + "fan:*");
            Assert.Equal(keys.Length, scanned.Length);
            Assert.Equal(keys.OrderBy(k => k, StringComparer.Ordinal), scanned.OrderBy(k => k, StringComparer.Ordinal));

            // 同步面同样扇出
            Assert.Equal(keys.Length, client.Sync.ScanKeys(match: Prefix + "fan:*").Length);

            // 既有 ScanAsync 只打到一个节点：单节点结果必须**少于**全量，否则这条用例根本没在证扇出
            (long _, RedisValue[] singleNode) = await client.ScanAsync(0, Prefix + "fan:", 1000);
            Assert.True(
                singleNode.Length < keys.Length,
                $"单节点 SCAN 拿到 {singleNode.Length} 个、扇出拿到 {scanned.Length} 个——若相等则扇出没被验证");

            // TYPE 过滤（Redis 7.0+ 才有 SCAN TYPE；低版本会忽略还是报错依服务器而定，这里只在 7.0+ 断言）
            if (await ClusterIsAtLeast7Async(client))
            {
                Assert.Equal(keys.Length, (await client.ScanKeysAllAsync(match: Prefix + "fan:*", type: "string")).Length);
                Assert.Empty(await client.ScanKeysAllAsync(match: Prefix + "fan:*", type: "set"));
            }
        }
        finally
        {
            foreach (string key in keys)
            {
                await client.DelAsync(key);
            }
        }
    }

    [Fact]
    public async Task cluster_subcommands_agree_with_client_slot_math()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        string key = K("slotcheck");
        Assert.Equal(await client.ClusterKeySlotAsync(key), SlotOf(key));
        Assert.Equal(client.Sync.ClusterKeySlot(key), SlotOf(key));

        Assert.True((await client.ClusterSlotsAsync()).IsArray);
        Assert.True(client.Sync.ClusterSlots().IsArray);

        int slot = SlotOf(key);
        Assert.True(await client.SetAsync(key, "v"));
        Assert.True(await client.ClusterCountKeysInSlotAsync(slot) >= 1);
        Assert.Contains(key, (await client.ClusterGetKeysInSlotAsync(slot, 100)).Select(v => v.ToString()).ToArray());
        Assert.Contains(key, client.Sync.ClusterGetKeysInSlot(slot, 100).Select(v => v.ToString()).ToArray());
        // 断言"没写过的键不在该槽"，而不是断言整个槽为空——共享靶上随机槽很可能有别人的键
        int emptySlot = SlotOf(K("nobody-here-xyz"));
        Assert.DoesNotContain(K("nobody-here-xyz"), client.Sync.ClusterGetKeysInSlot(emptySlot, 200).Select(v => v.ToString()).ToArray());
        await client.DelAsync(key);

        if (await ClusterIsAtLeast7Async(client))
        {
            Assert.True((await client.ClusterShardsAsync()).IsArray);
            Assert.True(client.Sync.ClusterShards().IsArray);
        }
    }

    /// <summary>本机集群靶是 5.0.14，7.x 专属子命令按版本跳过。</summary>
    private static async Task<bool> ClusterIsAtLeast7Async(QuickRedisClient client)
    {
        string info = (await client.InfoAsync("server")).ToString();
        int at = info.IndexOf("redis_version:", StringComparison.Ordinal);
        if (at < 0)
        {
            return false;
        }

        string text = info[(at + "redis_version:".Length)..];
        int end = text.IndexOfAny(['\r', '\n']);
        if (end > 0)
        {
            text = text[..end];
        }

        return Version.Parse(text.Trim()) >= new Version(7, 0);
    }

    /// <summary>
    /// 回归：EvalSha 的 NOSCRIPT 重载早先是用空键路由发 SCRIPT LOAD，会打到持有槽 0 的节点，
    /// 而 NOSCRIPT 来自持有该键槽的节点——重载在集群里必然失败。现在改成直接 EVAL
    /// （在应答节点执行并顺带缓存脚本），所以脚本必须出现在**该键所属节点**的缓存里。
    /// </summary>
    [Fact]
    public async Task evalsha_noscript_reload_lands_on_the_node_that_answered()
    {
        await RedisClusterServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Cluster(RedisClusterServer.Nodes);

        string key = KeyOutsideSlotZeroOwner(client);
        string script = $"return 'cluster-reload' -- {Guid.NewGuid():N}";
        string sha = Sha1Of(script);

        try
        {
            // 该节点此刻没有这份脚本（新随机注释），第一次 EVALSHA 必回 NOSCRIPT
            Assert.Equal("cluster-reload", (await client.EvalShaAsync(sha, script, [key], [])).ToString());

            // 关键断言：脚本缓存落在**持有该键的节点**上（按 key 路由查询，而不是槽 0）
            RedisResult exists = client.Sync.Execute(key, false, "SCRIPT", "EXISTS", sha);
            Assert.Equal(1, exists.AsArray()[0].AsValue().ToInt64());

            // 第二次按同一键路由，纯 EVALSHA 就命中该节点缓存（只给 sha1 的重载不做重载）
            Assert.Equal("cluster-reload", (await client.EvalShaAsync(sha, [key], [])).ToString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    private static string Sha1Of(string script) =>
        Convert.ToHexString(System.Security.Cryptography.SHA1.HashData(Encoding.UTF8.GetBytes(script))).ToLowerInvariant();

    /// <summary>
    /// 暴力找一个"归属节点 ≠ 槽 0 归属节点"的键，确保重载路由错误一定会暴露。
    /// 槽位表只取一次（每候选键查一次 CLUSTER SLOTS 会是成千上万次往返）。
    /// </summary>
    private static string KeyOutsideSlotZeroOwner(QuickRedisClient client)
    {
        List<(int Start, int End, string Owner)> ranges = SlotRanges(client);
        string ownerOfZero = OwnerOf(ranges, 0);

        for (int i = 0; i < 100000; i++)
        {
            string candidate = K($"sha:{i}");
            if (OwnerOf(ranges, SlotOf(candidate)) != ownerOfZero)
            {
                return candidate;
            }
        }

        throw new InvalidOperationException("找不到跨节点的测试键");
    }

    private static List<(int Start, int End, string Owner)> SlotRanges(QuickRedisClient client)
    {
        var ranges = new List<(int, int, string)>();
        foreach (RedisResult range in client.Execute(string.Empty, false, "CLUSTER", "SLOTS").AsArray())
        {
            RedisResult[] parts = range.AsArray();
            if (parts.Length < 3)
            {
                continue;
            }

            RedisResult[] owner = parts[2].AsArray();
            ranges.Add(((int)parts[0].AsValue().ToInt64(), (int)parts[1].AsValue().ToInt64(), $"{owner[0].AsValue()}:{owner[1].AsValue().ToInt64()}"));
        }

        return ranges;
    }

    private static string OwnerOf(List<(int Start, int End, string Owner)> ranges, int slot) =>
        ranges.First(r => slot >= r.Start && slot <= r.End).Owner;

    /// <summary>
    /// 从 CLUSTER SLOTS 找出不由种子节点持有的槽区间，再暴力搜一个落在该区间的键。
    /// 这样"单种子 +  foreign 槽"是构造出来的确定事实，不靠运气。
    /// </summary>
    private static bool ForeignKey(QuickRedisClient seed, out string key, out int slot)
    {
        string seedHostPort = RedisClusterServer.SingleSeed.Contains(':')
            ? RedisClusterServer.SingleSeed
            : RedisClusterServer.SingleSeed + ":6379";

        var foreign = new List<(int Start, int End)>();
        foreach (RedisResult range in seed.Execute("", false, "CLUSTER", "SLOTS").AsArray())
        {
            RedisResult[] parts = range.AsArray();
            if (parts.Length < 3)
            {
                continue;
            }

            RedisResult[] owner = parts[2].AsArray();
            string ownerHostPort = $"{owner[0].AsValue()}:{owner[1].AsValue().ToInt64()}";
            if (!string.Equals(ownerHostPort, seedHostPort, StringComparison.OrdinalIgnoreCase))
            {
                foreign.Add(((int)parts[0].AsValue().ToInt64(), (int)parts[1].AsValue().ToInt64()));
            }
        }

        for (int i = 0; i < 200000; i++)
        {
            string candidate = K("moved:" + i);
            int candidateSlot = SlotOf(candidate);
            if (foreign.Any(r => candidateSlot >= r.Start && candidateSlot <= r.End))
            {
                key = candidate;
                slot = candidateSlot;
                return true;
            }
        }

        key = string.Empty;
        slot = -1;
        return false;
    }
}
