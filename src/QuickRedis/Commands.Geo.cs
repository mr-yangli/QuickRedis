using System.Globalization;

namespace QuickRedis;

/// <summary>
/// GEOSEARCH / GEORADIUS 的可选子句。Order 取 "ASC"/"DESC"；Any 配合 Count 表示"凑够即可、不保证最近"。
/// STORE 变体不支持 With* 选项（只存成员）。
/// </summary>
public sealed record GeoSearchOptions(
    string? Order = null,
    long? Count = null,
    bool Any = false,
    bool WithCoord = false,
    bool WithDist = false,
    bool WithHash = false
);

/// <summary>
/// 地理查询结果。回复元素顺序固定为 成员 → 距离 → geohash → 坐标（与请求 WITH* 的顺序无关），
/// 未请求的项为 null。
/// </summary>
public sealed record GeoSearchResult(
    string Member,
    double? Distance,
    long? Hash,
    (double Longitude, double Latitude)? Position
);

/// <summary>
/// BITFIELD 子操作。Verb 取 GET/SET/INCRBY；Type 形如 u8/i16（u 无符号、i 有符号 + 位宽）；
/// Overflow 取 WRAP/SAT/FAIL，作用于其后的 SET/INCRBY。
/// </summary>
public sealed record BitFieldOperation(string Verb, string Type, long Offset, long? Value = null, string? Overflow = null);

public sealed partial class QuickRedisClient
{
    // ---- Geo 补充 -------------------------------------------------------------------------

    /// <summary>GEOADD 带 NX/XX/CH（CH 需 Redis 3.2+，NX/XX 互斥由服务器判定）。</summary>
    public async ValueTask<long> GeoAddAsync(
        string key,
        IEnumerable<(double Longitude, double Latitude, string Member)> positions,
        bool nx,
        bool xx,
        bool ch = false,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<string> { "GEOADD", key };
        if (nx)
        {
            args.Add("NX");
        }

        if (xx)
        {
            args.Add("XX");
        }

        if (ch)
        {
            args.Add("CH");
        }

        int header = args.Count;
        foreach ((double longitude, double latitude, string member) in positions)
        {
            args.Add(longitude.ToString("R", CultureInfo.InvariantCulture));
            args.Add(latitude.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member);
        }

        return args.Count == header ? 0 : (await ExecuteAsync([.. args], key, true, cancellationToken)).ToInt64();
    }

    /// <summary>GEOSEARCH（Redis 6.2+）：以经纬度为圆心、半径查询。</summary>
    public ValueTask<GeoSearchResult[]> GeoSearchAsync(
        string key,
        double longitude,
        double latitude,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    ) => GeoQueryAsync("GEOSEARCH", key, ["FROMLONLAT", Fmt(longitude), Fmt(latitude), "BYRADIUS", Fmt(radius), unit], options, cancellationToken);

    /// <summary>GEOSEARCH（Redis 6.2+）：以已有成员为圆心、半径查询。</summary>
    public ValueTask<GeoSearchResult[]> GeoSearchFromMemberAsync(
        string key,
        string member,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    ) => GeoQueryAsync("GEOSEARCH", key, ["FROMMEMBER", member, "BYRADIUS", Fmt(radius), unit], options, cancellationToken);

    /// <summary>GEOSEARCH（Redis 6.2+）：以经纬度为中心的矩形查询。</summary>
    public ValueTask<GeoSearchResult[]> GeoSearchByBoxAsync(
        string key,
        double longitude,
        double latitude,
        double width,
        double height,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    ) => GeoQueryAsync("GEOSEARCH", key, ["FROMLONLAT", Fmt(longitude), Fmt(latitude), "BYBOX", Fmt(width), Fmt(height), unit], options, cancellationToken);

    /// <summary>GEOSEARCHSTORE（Redis 6.2+）：把查询结果写入 destination（排序集），返回成员数。</summary>
    public async ValueTask<long> GeoSearchStoreAsync(
        string destination,
        string source,
        double longitude,
        double latitude,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await GeoQueryCoreAsync(
            "GEOSEARCHSTORE",
            [destination, source, "FROMLONLAT", Fmt(longitude), Fmt(latitude), "BYRADIUS", Fmt(radius), unit],
            options,
            withOptions: false,
            destination,
            cancellationToken
        );
        return result.AsValue().ToInt64();
    }

    /// <summary>GEORADIUS（Redis 3.2+，6.2 起建议改用 GEOSEARCH）：以经纬度为圆心查询。</summary>
    public ValueTask<GeoSearchResult[]> GeoRadiusAsync(
        string key,
        double longitude,
        double latitude,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    ) => GeoQueryAsync("GEORADIUS", key, [Fmt(longitude), Fmt(latitude), Fmt(radius), unit], options, cancellationToken);

    /// <summary>GEORADIUSBYMEMBER：以已有成员为圆心查询。</summary>
    public ValueTask<GeoSearchResult[]> GeoRadiusByMemberAsync(
        string key,
        string member,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    ) => GeoQueryAsync("GEORADIUSBYMEMBER", key, [member, Fmt(radius), unit], options, cancellationToken);

    /// <summary>
    /// GEORADIUS_RO：GEORADIUS 的只读版（Redis 3.4+），服务器侧标记为 readonly，
    /// 因此可以落到副本应答；GEORADIUS 本身因为有 STORE 变体而被标成 write，主从/哨兵下只会走主节点。
    /// </summary>
    public ValueTask<GeoSearchResult[]> GeoRadiusRoAsync(
        string key,
        double longitude,
        double latitude,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    ) => GeoQueryAsync("GEORADIUS_RO", key, [Fmt(longitude), Fmt(latitude), Fmt(radius), unit], options, cancellationToken);

    /// <summary>GEORADIUSBYMEMBER_RO：GEORADIUSBYMEMBER 的只读版（Redis 3.4+），可在副本上执行。</summary>
    public ValueTask<GeoSearchResult[]> GeoRadiusByMemberRoAsync(
        string key,
        string member,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    ) => GeoQueryAsync("GEORADIUSBYMEMBER_RO", key, [member, Fmt(radius), unit], options, cancellationToken);

    /// <summary>GEORADIUS … STORE：结果写入 destination，返回成员数。</summary>
    public async ValueTask<long> GeoRadiusStoreAsync(
        string destination,
        string key,
        double longitude,
        double latitude,
        double radius,
        string unit = "km",
        GeoSearchOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await GeoQueryCoreAsync(
            "GEORADIUS",
            [key, Fmt(longitude), Fmt(latitude), Fmt(radius), unit],
            options,
            withOptions: false,
            // 定槽按**源键**：GEORADIUS 的 keyspec 只声明 argv[1]，destination 不是这条命令的键。
            // 按 destination 定槽会让命令落到不含源键的节点（集群下 CROSSSLOT 或多一次 MOVED）。
            key,
            cancellationToken,
            storeDestination: destination
        );
        return result.AsValue().ToInt64();
    }

    // ---- BITFIELD -------------------------------------------------------------------------

    /// <summary>
    /// BITFIELD：按顺序执行 GET/SET/INCRBY 子操作，返回与操作一一对应的结果数组
    /// （GET 越界返回 nil；OVERFLOW FAIL 时溢出项返回 nil）。
    /// </summary>
    public ValueTask<RedisValue[]> BitFieldAsync(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default) =>
        BitFieldCoreAsync("BITFIELD", key, operations, cancellationToken);

    /// <summary>BITFIELD_RO（Redis 6.2+）：只读副本，只允许 GET 子操作。</summary>
    public ValueTask<RedisValue[]> BitFieldRoAsync(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default) =>
        BitFieldCoreAsync("BITFIELD_RO", key, operations, cancellationToken);

    /// <summary>BITCOUNT 带索引单位：bitIndex=true 时 start/end 按位计（Redis 7.0+），false 时按字节且不写单位词，因此 5.0 也可用。</summary>
    public async ValueTask<long> BitCountAsync(string key, long start, long end, bool bitIndex, CancellationToken cancellationToken = default)
    {
        // BYTE 本来就是服务端默认单位，写出来反而只有 7.0+ 认（5.0.14 直接 ERR syntax error）；
        // 只有按位计才需要显式关键字。
        string[] args = bitIndex
            ? ["BITCOUNT", key, Fmt(start), Fmt(end), "BIT"]
            : ["BITCOUNT", key, Fmt(start), Fmt(end)];
        return (await ExecuteAsync(args, key, cancellationToken: cancellationToken)).ToInt64();
    }

    /// <summary>BITPOS 带索引单位：bitIndex=true 需 Redis 7.0+，false 时省略单位词以兼容低版本。</summary>
    public async ValueTask<long> BitPosAsync(string key, bool bit, long start, long end, bool bitIndex, CancellationToken cancellationToken = default)
    {
        string[] args = bitIndex
            ? ["BITPOS", key, bit ? "1" : "0", Fmt(start), Fmt(end), "BIT"]
            : ["BITPOS", key, bit ? "1" : "0", Fmt(start), Fmt(end)];
        return (await ExecuteAsync(args, key, cancellationToken: cancellationToken)).ToInt64();
    }

    private async ValueTask<RedisValue[]> BitFieldCoreAsync(string command, string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken)
    {
        string[] args = BuildBitFieldArgs(command, key, operations);
        RedisResult result = await ExecuteResultAsync(args, key, command == "BITFIELD", false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    private async ValueTask<GeoSearchResult[]> GeoQueryAsync(
        string command,
        string key,
        string[] shape,
        GeoSearchOptions? options,
        CancellationToken cancellationToken
    )
    {
        RedisResult result = await GeoQueryCoreAsync(command, [key, .. shape], options, withOptions: true, key, cancellationToken);
        return ParseGeoResults(result, options);
    }

    /// <summary>解析 GEOSEARCH/GEORADIUS 回复：无 WITH* 时元素是成员标量，否则顺序固定 成员→距离→hash→坐标。</summary>
    private static GeoSearchResult[] ParseGeoResults(RedisResult result, GeoSearchOptions? options)
    {
        if (!result.IsArray)
        {
            return [];
        }

        bool withDist = options?.WithDist == true;
        bool withHash = options?.WithHash == true;
        bool withCoord = options?.WithCoord == true;

        var results = new List<GeoSearchResult>();
        foreach (RedisResult item in result.AsArray())
        {
            if (!item.IsArray)
            {
                results.Add(new GeoSearchResult(item.AsValue().ToString(), null, null, null));
                continue;
            }

            RedisResult[] parts = item.AsArray();
            int i = 1;
            double? dist = withDist && i < parts.Length ? double.Parse(parts[i++].AsValue().ToString(), CultureInfo.InvariantCulture) : null;
            long? hash = withHash && i < parts.Length ? parts[i++].AsValue().ToInt64() : null;
            (double, double)? coord = null;
            if (withCoord && i < parts.Length && parts[i].IsArray)
            {
                RedisResult[] pair = parts[i].AsArray();
                coord = (
                    double.Parse(pair[0].AsValue().ToString(), CultureInfo.InvariantCulture),
                    double.Parse(pair[1].AsValue().ToString(), CultureInfo.InvariantCulture)
                );
            }

            results.Add(new GeoSearchResult(parts[0].AsValue().ToString(), dist, hash, coord));
        }

        return [.. results];
    }

    private ValueTask<RedisResult> GeoQueryCoreAsync(
        string command,
        string[] head,
        GeoSearchOptions? options,
        bool withOptions,
        string routeKey,
        CancellationToken cancellationToken,
        string? storeDestination = null
    )
    {
        string[] args = BuildGeoArgs(command, head, options, withOptions, storeDestination);
        // GEORADIUS / GEORADIUSBYMEMBER 在服务器侧带 write 标志（因为有 STORE 变体），
        // 标成读会在主从/哨兵拓扑下轮询到只读副本并恒报 -READONLY；只读版是 *_RO 变体。
        bool write = command is "GEOSEARCHSTORE" or "GEORADIUS" or "GEORADIUSBYMEMBER";
        return ExecuteResultAsync(args, routeKey, write, false, cancellationToken);
    }

    /// <summary>构造 GEOSEARCH/GEORADIUS 参数（异步与同步共用）。</summary>
    internal static string[] BuildGeoArgs(
        string command,
        string[] head,
        GeoSearchOptions? options,
        bool withOptions,
        string? storeDestination
    )
    {
        List<string> args = [command, .. head];
        if (storeDestination is not null && command == "GEORADIUS")
        {
            args.Add("STORE");
            args.Add(storeDestination);
        }

        if (options is not null)
        {
            if (!string.IsNullOrEmpty(options.Order))
            {
                args.Add(options.Order);
            }

            if (options.Count.HasValue)
            {
                args.Add("COUNT");
                args.Add(options.Count.Value.ToString(CultureInfo.InvariantCulture));
                if (options.Any)
                {
                    args.Add("ANY");
                }
            }
            else if (options.Any)
            {
                // ANY 只能跟在 COUNT 之后；以前没有 COUNT 时它被静默丢掉，
                // 调用方以为生效了（Redis 自己会报 syntax error，这里提前抛更好定位）。
                throw new ArgumentException("GeoSearchOptions.Any 需要同时给出 Count", nameof(options));
            }

            if (withOptions)
            {
                if (options.WithDist)
                {
                    args.Add("WITHDIST");
                }

                if (options.WithHash)
                {
                    args.Add("WITHHASH");
                }

                if (options.WithCoord)
                {
                    args.Add("WITHCOORD");
                }
            }
        }

        return [.. args];
    }

    /// <summary>构造 BITFIELD 参数（异步与同步共用）。</summary>
    internal static string[] BuildBitFieldArgs(string command, string key, IReadOnlyList<BitFieldOperation> operations)
    {
        if (operations.Count == 0)
        {
            throw new ArgumentException("至少需要一个子操作", nameof(operations));
        }

        var args = new List<string> { command, key };
        foreach (BitFieldOperation op in operations)
        {
            if (!string.IsNullOrEmpty(op.Overflow))
            {
                args.Add("OVERFLOW");
                args.Add(op.Overflow);
            }

            args.Add(op.Verb);
            args.Add(op.Type);
            args.Add(op.Offset.ToString(CultureInfo.InvariantCulture));
            if (op.Value.HasValue)
            {
                args.Add(op.Value.Value.ToString(CultureInfo.InvariantCulture));
            }
        }

        return [.. args];
    }

    private static string Fmt(double value) => value.ToString("R", CultureInfo.InvariantCulture);

    private static string Fmt(long value) => value.ToString(CultureInfo.InvariantCulture);
}
