using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// Geo 与 BITFIELD 补充。GEORADIUS/GEOADD 修饰符/BITFIELD 自 3.2 起可用；
/// GEOSEARCH/GEOSEARCHSTORE/BITFIELD_RO 需 6.2+，BITCOUNT/BITPOS 的 BIT|BYTE 单位需 7.0+。
/// </summary>
public class GeoBitFieldTests
{
    private static readonly string Prefix = $"qr:geo:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static IEnumerable<(double, double, string)> Sicily =>
        new[] { (13.361389, 38.115556, "Palermo"), (15.087269, 37.502669, "Catania") };

    /// <summary>GEOADD 的 NX/XX/CH 是 Redis 6.2+ 选项（5.0 报 syntax error）。</summary>
    [Fact]
    public async Task geoadd_nx_xx_ch_flags()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("add");
        try
        {
            Assert.Equal(2, await client.GeoAddAsync(key, Sicily, nx: false, xx: false));
            // NX 不更新已存在成员
            Assert.Equal(0, await client.GeoAddAsync(key, new[] { (0.0, 0.0, "Palermo") }, nx: true, xx: false));
            Assert.NotEqual("0", (await client.GeoDistanceAsync(key, "Palermo", "Catania")).ToString());
            // XX 只更新已存在成员，不新增
            Assert.Equal(0, await client.GeoAddAsync(key, new[] { (1.0, 1.0, "Ghost") }, nx: false, xx: true));
            // CH 把"更新"也计入返回值
            Assert.Equal(1, await client.GeoAddAsync(key, new[] { (13.0, 38.0, "Palermo") }, nx: false, xx: true, ch: true));
            Assert.Equal(1, client.Sync.GeoAdd(key, new[] { (14.0, 37.0, "Catania") }, nx: false, xx: true, ch: true));
            Assert.Equal(1, client.Sync.GeoAdd(key, new[] { (10.0, 10.0, "New") }, nx: true, xx: false));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task georadius_parses_fixed_reply_order_and_stores()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("radius"), dest = K("rdst");
        try
        {
            await client.GeoAddAsync(key, Sicily, nx: false, xx: false);

            // 请求顺序故意与回复顺序不同：回复恒为 成员→距离→hash→坐标
            var options = new GeoSearchOptions(Order: "ASC", WithCoord: true, WithDist: true, WithHash: true);
            GeoSearchResult[] got = await client.GeoRadiusAsync(key, 15, 37, 200, "km", options);
            Assert.Equal(["Catania", "Palermo"], got.Select(g => g.Member).ToArray());
            Assert.True(got[0].Distance is > 50 and < 60, $"Catania 距离应约 56km，实际 {got[0].Distance}");
            Assert.True(got[0].Hash > 0);
            Assert.NotNull(got[0].Position);
            Assert.True(got[0].Position!.Value.Longitude is > 15 and < 15.1);

            // 只请求 WITHDIST：其余项为 null
            GeoSearchResult[] distOnly = await client.GeoRadiusAsync(key, 15, 37, 200, "km", new GeoSearchOptions(WithDist: true));
            Assert.NotNull(distOnly[0].Distance);
            Assert.Null(distOnly[0].Hash);
            Assert.Null(distOnly[0].Position);

            // 无 WITH*：元素是成员标量
            GeoSearchResult[] plain = await client.GeoRadiusAsync(key, 15, 37, 200);
            Assert.Equal(2, plain.Length);
            Assert.Null(plain[0].Distance);

            // BYMEMBER、STORE
            Assert.Equal(2, (await client.GeoRadiusByMemberAsync(key, "Palermo", 200)).Length);
            Assert.Equal(2, await client.GeoRadiusStoreAsync(dest, key, 15, 37, 200));
            Assert.Equal(2, await client.ZCardAsync(dest));
            Assert.Equal(2, client.Sync.GeoRadiusStore(dest, key, 15, 37, 200));
            Assert.Equal(["Catania", "Palermo"], client.Sync.GeoRadius(key, 15, 37, 200, "km", new GeoSearchOptions(Order: "ASC")).Select(g => g.Member).ToArray());
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(dest);
        }
    }

    [Fact]
    public async Task geosearch_shapes_and_store()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("search"), dest = K("sst");
        try
        {
            await client.GeoAddAsync(key, Sicily, nx: false, xx: false);
            var options = new GeoSearchOptions(Order: "ASC", WithDist: true);

            Assert.Equal(["Catania", "Palermo"], (await client.GeoSearchAsync(key, 15, 37, 200, "km", options)).Select(g => g.Member).ToArray());
            // FROMMEMBER 以该成员自身为圆心：ASC 时它自己（0km）排第一
            Assert.Equal(["Palermo", "Catania"], (await client.GeoSearchFromMemberAsync(key, "Palermo", 200, "km", options)).Select(g => g.Member).ToArray());
            Assert.Equal(2, (await client.GeoSearchByBoxAsync(key, 15, 37, 400, 400, "km", options)).Length);
            Assert.Equal(["Palermo", "Catania"], (await client.GeoSearchAsync(key, 15, 37, 200, "km", new GeoSearchOptions(Order: "DESC"))).Select(g => g.Member).ToArray());

            Assert.Equal(2, await client.GeoSearchStoreAsync(dest, key, 15, 37, 200));
            Assert.Equal(2, await client.ZCardAsync(dest));
            Assert.Equal(2, client.Sync.GeoSearchStore(dest, key, 15, 37, 200));
            Assert.Equal(["Catania", "Palermo"], client.Sync.GeoSearch(key, 15, 37, 200, "km", options).Select(g => g.Member).ToArray());
            Assert.Single(client.Sync.GeoSearchFromMember(key, "Palermo", 200, "km", new GeoSearchOptions(Count: 1)));
        }
        finally
        {
            await client.DelAsync(key);
            await client.DelAsync(dest);
        }
    }

    /// <summary>COUNT … ANY 是 Redis 6.2+ 选项（5.0 报 syntax error）。</summary>
    [Fact]
    public async Task georadius_count_any_limits_work()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("any");
        try
        {
            await client.GeoAddAsync(key, Sicily, nx: false, xx: false);
            Assert.Single(await client.GeoRadiusAsync(key, 15, 37, 200, "km", new GeoSearchOptions(Count: 1, Any: true)));
            Assert.Single(client.Sync.GeoRadius(key, 15, 37, 200, "km", new GeoSearchOptions(Count: 1, Any: true)));
            Assert.Equal(2, (await client.GeoRadiusAsync(key, 15, 37, 200, "km", new GeoSearchOptions(Count: 5))).Length);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task bitfield_get_set_incrby_and_overflow()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bf");
        try
        {
            RedisValue[] set = await client.BitFieldAsync(key, new[]
            {
                new BitFieldOperation("SET", "u8", 0, 255),
                new BitFieldOperation("GET", "u8", 0),
                new BitFieldOperation("INCRBY", "u8", 0, 1),   // 默认 WRAP：255+1 → 0
            });
            Assert.Equal(3, set.Length);
            Assert.Equal("0", set[0].ToString());   // SET 返回旧值
            Assert.Equal("255", set[1].ToString());
            Assert.Equal("0", set[2].ToString());

            // OVERFLOW SAT：饱和到 255；FAIL：溢出返回 nil
            RedisValue[] sat = await client.BitFieldAsync(key, new[]
            {
                new BitFieldOperation("SET", "u8", 0, 250),
                new BitFieldOperation("INCRBY", "u8", 0, 100, Overflow: "SAT"),
            });
            Assert.Equal("255", sat[1].ToString());

            RedisValue[] fail = await client.BitFieldAsync(key, new[]
            {
                new BitFieldOperation("INCRBY", "u8", 0, 100, Overflow: "FAIL"),
            });
            Assert.True(fail[0].IsNull);

            // 有符号与位宽偏移
            RedisValue[] signed = await client.BitFieldAsync(key, new[]
            {
                new BitFieldOperation("SET", "i16", 100, -5),
                new BitFieldOperation("GET", "i16", 100),
            });
            Assert.Equal("-5", signed[1].ToString());

            Assert.Equal("-5", client.Sync.BitField(key, new[] { new BitFieldOperation("GET", "i16", 100) })[0].ToString());
            await Assert.ThrowsAsync<ArgumentException>(async () => await client.BitFieldAsync(key, Array.Empty<BitFieldOperation>()));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task bitfield_ro_rejects_writes()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bfro");
        try
        {
            await client.BitFieldAsync(key, new[] { new BitFieldOperation("SET", "u8", 0, 42) });
            Assert.Equal("42", (await client.BitFieldRoAsync(key, new[] { new BitFieldOperation("GET", "u8", 0) }))[0].ToString());
            Assert.Equal("42", client.Sync.BitFieldRo(key, new[] { new BitFieldOperation("GET", "u8", 0) })[0].ToString());
            await Assert.ThrowsAsync<RedisServerException>(async () =>
                await client.BitFieldRoAsync(key, new[] { new BitFieldOperation("SET", "u8", 0, 1) }));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task bitcount_bitpos_index_unit()
    {
        await RedisTestServer.SkipUnlessVersionAsync("7.0");
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("bc");
        try
        {
            await client.SetAsync(key, "foobar");
            Assert.Equal(4, await client.BitCountAsync(key, 0, 0, bitIndex: false));
            // 'f' = 0x66 = 01100110，前 6 位（0..5）里有 3 个 1
            Assert.Equal(3, await client.BitCountAsync(key, 0, 5, bitIndex: true));
            Assert.Equal(4, client.Sync.BitCount(key, 0, 0, bitIndex: false));
            Assert.True(await client.BitPosAsync(key, true, 0, 5, bitIndex: true) >= 0);
            Assert.True(client.Sync.BitPos(key, true, 0, 5, bitIndex: true) >= 0);
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}
