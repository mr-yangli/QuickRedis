using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 键/过期扩展选项与 OBJECT/MEMORY/SORT/LCS/WAIT。
/// EXPIRE 条件与 SORT_RO/LCS 需 7.0+，SET EXAT/PXAT/GET、GETEX EXAT/PXAT、COPY 需 6.2+。
/// 不做 FLUSHALL/SWAPDB 的活库断言：共享靶上属破坏性操作，只保证 API 存在与参数构造正确。
/// </summary>
public class KeyAdminTests
{
    private static readonly string Prefix = $"qr:ka:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task expire_conditions_nx_xx_gt_lt()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("exp");
        try
        {
            await client.SetAsync(key, "v");
            // 无 TTL 时 NX 成功、XX 失败
            Assert.True(await client.ExpireAsync(key, TimeSpan.FromSeconds(100), ExpireCondition.OnlyIfNoTtl));
            Assert.False(await client.ExpireAsync(key, TimeSpan.FromSeconds(200), ExpireCondition.OnlyIfNoTtl));
            // 已有 TTL：GT 只接受更晚，LT 只接受更早
            Assert.True(await client.ExpireAsync(key, TimeSpan.FromSeconds(300), ExpireCondition.GreaterThan));
            Assert.False(await client.ExpireAsync(key, TimeSpan.FromSeconds(50), ExpireCondition.GreaterThan));
            Assert.True(await client.ExpireAsync(key, TimeSpan.FromSeconds(50), ExpireCondition.LessThan));
            Assert.False(await client.ExpireAsync(key, TimeSpan.FromSeconds(500), ExpireCondition.LessThan));
            Assert.True(client.Sync.Expire(key, TimeSpan.FromSeconds(60), ExpireCondition.OnlyIfHasTtl));

            // 亚秒 TTL 必须按毫秒下发：按秒截断时 500ms 会变成 EXPIRE 0 直接删键。
            Assert.True(await client.ExpireAsync(key, TimeSpan.FromMilliseconds(1500), ExpireCondition.OnlyIfHasTtl));
            long pttlMs = await client.PTtlAsync(key);
            Assert.True(pttlMs is > 0 and <= 1500, $"PTTL 应约 1.5s，实际 {pttlMs}");
            Assert.True(await client.ExistsAsync(key));
            Assert.True(client.Sync.Expire(key, TimeSpan.FromMilliseconds(1500), ExpireCondition.OnlyIfHasTtl));

            long ttl = await client.TtlAsync(key);
            Assert.True(ttl is > 0 and <= 60, $"TTL 应约 60s，实际 {ttl}");

            // PEXPIRE / PEXPIREAT 毫秒口径
            Assert.True(await client.PExpireAsync(key, 90_000));
            Assert.True((await client.PTtlAsync(key)) is > 0 and <= 90_000);
            Assert.True(client.Sync.PExpireAt(key, DateTimeOffset.UtcNow.AddSeconds(120).ToUnixTimeMilliseconds()));
            Assert.True(await client.ExpireAtAsync(key, DateTimeOffset.UtcNow.AddSeconds(150), ExpireCondition.GreaterThan));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task set_options_and_set_get()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("setopt");
        try
        {
            // XX：键不存在时不写
            Assert.False(await client.SetAsync(key, "v", new SetOptions(OnlyIfExists: true)));
            Assert.False(await client.ExistsAsync(key));

            await client.SetAsync(key, "v");
            Assert.True(await client.SetAsync(key, "v2", new SetOptions(OnlyIfExists: true)));

            // EXAT / PXAT
            Assert.True(await client.SetAsync(key, "v3", new SetOptions(ExpireAt: DateTimeOffset.UtcNow.AddSeconds(100))));
            Assert.True(await client.TtlAsync(key) > 0);
            Assert.True(client.Sync.Set(key, "v4", new SetOptions(ExpireAtMs: DateTimeOffset.UtcNow.AddSeconds(100).ToUnixTimeMilliseconds())));
            Assert.True(await client.TtlAsync(key) > 0);

            // KEEPTTL：改值不动过期
            long before = await client.TtlAsync(key);
            Assert.True(await client.SetAsync(key, "v5", new SetOptions(KeepTtl: true)));
            Assert.True(await client.TtlAsync(key) > 0);
            Assert.True(before > 0);

            // SET … GET 返回旧值
            Assert.Equal("v5", (await client.SetGetAsync(key, "v6")).ToString());
            Assert.Equal("v6", (await client.GetAsync(key)).ToString());
            Assert.Equal("v6", client.Sync.SetGet(key, "v7").ToString());
            Assert.True((await client.SetGetAsync(K("setopt-new"), "first")).IsNull);

            // NX + KEEPTTL 是合法组合（KEEPTTL 只与 EX/PX/EXAT/PXAT 互斥）。
            Assert.True(await client.SetAsync(K("setopt-nx-ttl"), "nx", onlyIfNotExists: true, keepTtl: true));

            await Assert.ThrowsAsync<ArgumentException>(async () =>
                await client.SetAsync(key, "x", new SetOptions(ExpireAt: DateTimeOffset.UtcNow, ExpireAtMs: 1)));
            await Assert.ThrowsAsync<ArgumentException>(async () =>
                await client.SetAsync(key, "x", new SetOptions(KeepTtl: true, ExpireAt: DateTimeOffset.UtcNow)));
            await Assert.ThrowsAsync<ArgumentException>(async () =>
                await client.SetGetAsync(key, "x", onlyIfNotExists: true, onlyIfExists: true));
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(K("setopt-new"));
            await client.DelAsync(K("setopt-nx-ttl"));
        }
    }

    [Fact]
    public async Task getex_exat_pxat_and_copy_to_other_db()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        // COPY 的目标库号从测试靶连接串推导，不用字符串替换 defaultDatabase=12——
        // 那样一旦 QUICKREDIS_TEST_CONNECTION 不含这段字面量，目标库和读回库就会分叉。
        int db = RedisEndPoint.Parse(RedisTestServer.Connection).Database;
        int peerDb = db >= 15 ? db - 1 : db + 1;
        await using var other = QuickRedisClient.Standalone(RedisTestServer.With($"defaultDatabase={peerDb}"));
        string key = K("getex"), copied = K("copied");
        try
        {
            await client.SetAsync(key, "v");
            Assert.Equal("v", (await client.GetExAsync(key, DateTimeOffset.UtcNow.AddSeconds(100))).ToString());
            Assert.True(await client.TtlAsync(key) > 0);
            Assert.Equal("v", client.Sync.GetEx(key, DateTimeOffset.UtcNow.AddSeconds(200).ToUnixTimeMilliseconds()).ToString());

            await other.DelAsync(copied);
            Assert.True(await client.CopyAsync(key, copied, peerDb, replace: true));
            Assert.Equal("v", (await other.GetAsync(copied)).ToString());
            Assert.True(client.Sync.Copy(key, copied, peerDb, replace: true));
        }
        finally
        {
            // 断言中途失败也要清干净，别在共享靶上留垃圾键
            await client.DelAsync(key);
            await other.DelAsync(copied);
        }
    }

    [Fact]
    public async Task object_and_memory_introspection()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("obj");
        try
        {
            await client.SetAsync(key, "v");
            Assert.False((await client.ObjectEncodingAsync(key)).IsNull);
            Assert.True(await client.ObjectRefCountAsync(key) >= 1);
            Assert.True(await client.ObjectIdleTimeAsync(key) >= 0);
            Assert.False(client.Sync.ObjectEncoding(key).IsNull);

            long? usage = await client.MemoryUsageAsync(key);
            Assert.True(usage > 0);
            Assert.True(client.Sync.MemoryUsage(key) > 0);
            Assert.Null(await client.MemoryUsageAsync(K("obj-missing")));
            Assert.False((await client.MemoryDoctorAsync()).IsNull);
            Assert.True((await client.MemoryStatsAsync()).IsArray);
            Assert.True(client.Sync.MemoryStats().IsArray);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task sort_with_by_get_limit_alpha_desc_and_store()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("sort"), dest = K("sortdst");
        try
        {
            await client.RPushAsync(key, "3", "1", "2");
            Assert.Equal(["1", "2", "3"], (await client.SortAsync(key)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["3", "2", "1"], (await client.SortAsync(key, desc: true)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["1", "2"], (await client.SortAsync(key, offset: 0, count: 2)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["1", "2", "3"], client.Sync.Sort(key).Select(v => v.ToString()).ToArray());

            // BY 的权重键必须是数值；GET 取另一组模式
            await client.SetAsync(K("w_1"), "30");
            await client.SetAsync(K("w_2"), "10");
            await client.SetAsync(K("w_3"), "20");
            await client.SetAsync(K("v_1"), "a");
            await client.SetAsync(K("v_2"), "b");
            await client.SetAsync(K("v_3"), "c");
            RedisValue[] byWeight = await client.SortAsync(key, by: K("w_*"), get: new[] { K("v_*") });
            Assert.Equal(["b", "c", "a"], byWeight.Select(v => v.ToString()).ToArray());

            Assert.Equal(3, await client.SortStoreAsync(key, dest));
            Assert.Equal(3, await client.LLenAsync(dest));
            Assert.Equal(3, client.Sync.SortStore(key, dest));

            await Assert.ThrowsAsync<ArgumentException>(async () => await client.SortAsync(key, offset: 0));
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(dest);
            await client.DelAsync(K("w_1"));
            await client.DelAsync(K("w_2"));
            await client.DelAsync(K("w_3"));
            await client.DelAsync(K("v_1"));
            await client.DelAsync(K("v_2"));
            await client.DelAsync(K("v_3"));
        }
    }

    /// <summary>
    /// 回归：SORT 的 GET 模式数量没有上界，参数拼装改用 16 槽的栈上参数槽后，
    /// 多 GET（配合 LIMIT/ALPHA/DESC/STORE）会在客户端先抛“栈上参数槽已满”，服务器本身完全支持。
    /// </summary>
    [Fact]
    public async Task sort_with_many_get_patterns_stays_within_parameter_budget()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("sortmany"), dest = K("sortmanydst");
        string[] get5 = ["#", "#", "#", "#", "#"];
        try
        {
            await client.RPushAsync(key, "3", "1", "2");
            string[] expectedDescLimitTwo = ["3", "3", "3", "3", "3", "2", "2", "2", "2", "2"];

            // SORT key LIMIT 0 2 GET # ×5 ALPHA DESC：17 个参数
            RedisValue[] asyncSorted = await client.SortAsync(key, get: get5, offset: 0, count: 2, alpha: true, desc: true);
            Assert.Equal(expectedDescLimitTwo, asyncSorted.Select(v => v.ToString()).ToArray());
            RedisValue[] syncSorted = client.Sync.Sort(key, get: get5, offset: 0, count: 2, alpha: true, desc: true);
            Assert.Equal(expectedDescLimitTwo, syncSorted.Select(v => v.ToString()).ToArray());

            // SORT … STORE 再多一个目标键：4 个 GET 模式同样越过旧的 16 槽上限
            string[] get4 = ["#", "#", "#", "#"];
            Assert.Equal(8, await client.SortStoreAsync(key, dest, get: get4, offset: 0, count: 2, alpha: true, desc: true));
            Assert.Equal(8, client.Sync.SortStore(key, dest, get: get4, offset: 0, count: 2, alpha: true, desc: true));
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(dest);
        }
    }

    /// <summary>
    /// 回归：TtlAsync/Ttl 曾发 PTTL，返回毫秒却叫 TTL（差 1000 倍）。
    /// TTL 必须是秒、PTTL 必须是毫秒，两者比值约 1000。
    /// </summary>
    [Fact]
    public async Task ttl_is_seconds_and_pttl_is_milliseconds()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("unit");
        try
        {
            await client.SetAsync(key, "v", TimeSpan.FromSeconds(100));
            long seconds = await client.TtlAsync(key);
            long millis = await client.PTtlAsync(key);
            Assert.True(seconds is > 90 and <= 100, $"TTL 应为秒（约 100），实际 {seconds}");
            Assert.True(millis is > 90_000 and <= 100_000, $"PTTL 应为毫秒（约 100000），实际 {millis}");
            Assert.True(client.Sync.Ttl(key) is > 90 and <= 100);
            Assert.True(client.Sync.PTtl(key) is > 90_000 and <= 100_000);

            // 无过期 -1、键不存在 -2（两种单位口径一致）
            await client.PersistAsync(key);
            Assert.Equal(-1, await client.TtlAsync(key));
            Assert.Equal(-1, await client.PTtlAsync(key));
            await client.DelAsync(key);
            Assert.Equal(-2, await client.TtlAsync(key));
            Assert.Equal(-2, await client.PTtlAsync(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task sort_ro_lcs_and_wait()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("sro"), a = K("lcsa"), b = K("lcsb");
        try
        {
            await client.RPushAsync(key, "3", "1", "2");
            Assert.Equal(["1", "2", "3"], (await client.SortRoAsync(key)).Select(v => v.ToString()).ToArray());
            Assert.Equal(["3", "2", "1"], client.Sync.SortRo(key, desc: true).Select(v => v.ToString()).ToArray());

            await client.SetAsync(a, "ohmytext");
            await client.SetAsync(b, "mynewtext");
            Assert.Equal("mytext", (await client.LcsAsync(a, b)).ToString());
            Assert.Equal("mytext", client.Sync.Lcs(a, b).ToString());
            RedisResult idx = await client.LcsIdxAsync(a, b, withMatchLen: true);
            Assert.True(idx.IsArray);
            Assert.True(client.Sync.LcsIdx(a, b).IsArray);

            // WAIT 的返回值等于"已确认该写入的副本数"，取决于靶上此刻有没有副本：
            // 只断言可移植的部分（不抛、返回非负），并把连接作用域的行为钉住。
            Assert.True(await client.WaitAsync(0, TimeSpan.FromMilliseconds(100)) >= 0);
            Assert.True(client.Sync.Wait(0, TimeSpan.FromMilliseconds(100)) >= 0);
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(a);
            await client.DelAsync(b);
        }
    }
}
