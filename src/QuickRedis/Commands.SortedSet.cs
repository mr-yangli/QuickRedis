using System.Globalization;

namespace QuickRedis;

/// <summary>
/// ZADD 修饰符。NX 与 XX 互斥、GT 与 LT 互斥、GT/LT 与 NX 互斥（由服务器判定）；
/// <see cref="Increment"/> 只用于 <c>ZAddIncr</c>（返回值是分数而不是计数）。
/// </summary>
[Flags]
public enum ZAddFlags
{
    /// <summary>不带修饰符</summary>
    None = 0,

    /// <summary>NX：只添加新成员，不更新已有成员的分数。</summary>
    OnlyIfNotExists = 1,

    /// <summary>XX：只更新已有成员，不添加新成员。</summary>
    OnlyIfExists = 2,

    /// <summary>GT：仅当新分数大于当前分数时更新（不阻止新增）。</summary>
    GreaterThan = 4,

    /// <summary>LT：仅当新分数小于当前分数时更新（不阻止新增）。</summary>
    LessThan = 8,

    /// <summary>CH：返回值改为"新增 + 更新"的成员数，而不只是新增数。</summary>
    Changed = 16,

    /// <summary>INCR：像 ZINCRBY 一样累加，只能配单个成员；请用 ZAddIncr。</summary>
    Increment = 32,
}

public sealed partial class QuickRedisClient
{
    // ---- Sorted Set 补充 ------------------------------------------------------------------

    /// <summary>带修饰符的 ZADD（NX/XX/GT/LT/CH）。GT/LT 需 Redis 6.2+。</summary>
    public async ValueTask<long> ZAddAsync(
        string key,
        IEnumerable<KeyValuePair<double, string>> members,
        ZAddFlags flags,
        CancellationToken cancellationToken = default
    )
    {
        if ((flags & ZAddFlags.Increment) != 0)
        {
            throw new ArgumentException("INCR 请用 ZAddIncrAsync（返回值是分数而非计数）", nameof(flags));
        }

        var args = new List<string> { "ZADD", key };
        AppendZAddFlags(args, flags);
        int header = args.Count;
        foreach (KeyValuePair<double, string> member in members)
        {
            args.Add(member.Key.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member.Value);
        }

        return args.Count == header ? 0 : (await ExecuteAsync([.. args], key, true, cancellationToken)).ToInt64();
    }

    /// <summary>ZADD INCR：累加单个成员分数，返回新分数；NX/XX 条件不满足时返回 nil。</summary>
    public async ValueTask<RedisValue> ZAddIncrAsync(
        string key,
        double increment,
        string member,
        ZAddFlags flags = ZAddFlags.None,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<string> { "ZADD", key };
        AppendZAddFlags(args, flags | ZAddFlags.Increment);
        args.Add(increment.ToString("R", CultureInfo.InvariantCulture));
        args.Add(member);
        return await ExecuteAsync([.. args], key, true, cancellationToken);
    }

    /// <summary>ZDIFF（Redis 6.2+）：第一个集合减去其余集合；多键需同槽（集群）。</summary>
    public ValueTask<RedisValue[]> ZDiffAsync(IReadOnlyList<string> keys, bool withScores = false, CancellationToken cancellationToken = default) =>
        ZReadSetOpAsync("ZDIFF", keys, null, null, withScores, cancellationToken);

    /// <summary>ZUNION（Redis 6.2+）：并集，可带权重与聚合方式。</summary>
    public ValueTask<RedisValue[]> ZUnionAsync(
        IReadOnlyList<string> keys,
        IReadOnlyList<double>? weights = null,
        string? aggregate = null,
        bool withScores = false,
        CancellationToken cancellationToken = default
    ) => ZReadSetOpAsync("ZUNION", keys, weights, aggregate, withScores, cancellationToken);

    /// <summary>ZINTER（Redis 6.2+）：交集，可带权重与聚合方式。</summary>
    public ValueTask<RedisValue[]> ZInterAsync(
        IReadOnlyList<string> keys,
        IReadOnlyList<double>? weights = null,
        string? aggregate = null,
        bool withScores = false,
        CancellationToken cancellationToken = default
    ) => ZReadSetOpAsync("ZINTER", keys, weights, aggregate, withScores, cancellationToken);

    /// <summary>ZDIFFSTORE（Redis 6.2+）：差集写入 destination，返回成员数。</summary>
    public async ValueTask<long> ZDiffStoreAsync(string destination, IReadOnlyList<string> keys, CancellationToken cancellationToken = default)
    {
        if (keys.Count == 0)
        {
            throw new ArgumentException("至少需要一个源 key", nameof(keys));
        }

        return (await ExecuteAsync(
            ["ZDIFFSTORE", destination, keys.Count.ToString(CultureInfo.InvariantCulture), .. keys],
            destination,
            true,
            cancellationToken)).ToInt64();
    }

    /// <summary>
    /// ZRANGESTORE（Redis 6.2+）：把 ZRANGE 的结果写入 destination。
    /// byScore=true 时 start/stop 是分数边界；rev=true 反向；offset/count 只在 byScore 时有效。
    /// </summary>
    public async ValueTask<long> ZRangeStoreAsync(
        string destination,
        string source,
        string start,
        string stop,
        bool byScore = false,
        bool rev = false,
        long? offset = null,
        long? count = null,
        CancellationToken cancellationToken = default
    )
    {
        if ((offset.HasValue || count.HasValue) && (!byScore || !offset.HasValue || !count.HasValue))
        {
            throw new ArgumentException("LIMIT 需要 byScore=true 且 offset/count 同时给出");
        }

        var args = new List<string> { "ZRANGESTORE", destination, source, start, stop };
        if (byScore)
        {
            args.Add("BYSCORE");
        }

        if (rev)
        {
            args.Add("REV");
        }

        if (offset.HasValue)
        {
            args.Add("LIMIT");
            args.Add(offset.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(count!.Value.ToString(CultureInfo.InvariantCulture));
        }

        return (await ExecuteAsync([.. args], destination, true, cancellationToken)).ToInt64();
    }

    /// <summary>ZRANGEBYLEX：按字典序取成员（要求集合内所有成员分数相同）。</summary>
    public ValueTask<RedisValue[]> ZRangeByLexAsync(string key, string min, string max, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZLexRangeAsync("ZRANGEBYLEX", key, min, max, offset, count, cancellationToken);

    /// <summary>ZREVRANGEBYLEX：字典序反向（max 在前）。</summary>
    public ValueTask<RedisValue[]> ZRevRangeByLexAsync(string key, string max, string min, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZLexRangeAsync("ZREVRANGEBYLEX", key, max, min, offset, count, cancellationToken);

    /// <summary>ZLEXCOUNT：字典序区间内的成员数。</summary>
    public async ValueTask<long> ZLexCountAsync(string key, string min, string max, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["ZLEXCOUNT", key, min, max], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>ZREMRANGEBYLEX：按字典序区间删除，返回删除数。</summary>
    public async ValueTask<long> ZRemRangeByLexAsync(string key, string min, string max, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["ZREMRANGEBYLEX", key, min, max], key, true, cancellationToken)).ToInt64();

    /// <summary>BZPOPMIN：阻塞弹出最小成员；超时返回 null。</summary>
    public ValueTask<(string Key, string Member, double Score)?> BZPopMinAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingZPopAsync("BZPOPMIN", keys, timeoutSeconds, cancellationToken);

    /// <summary>BZPOPMAX：阻塞弹出最大成员；超时返回 null。</summary>
    public ValueTask<(string Key, string Member, double Score)?> BZPopMaxAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingZPopAsync("BZPOPMAX", keys, timeoutSeconds, cancellationToken);

    /// <summary>
    /// BZMPOP（Redis 7.0+）：从第一个非空集合阻塞弹出 count 个成员；min=true 取最小端。超时返回 null。
    /// </summary>
    public async ValueTask<(string Key, (string Member, double Score)[] Items)?> BZMPOPAsync(
        double timeoutSeconds,
        IEnumerable<string> keys,
        bool min,
        int count = 1,
        CancellationToken cancellationToken = default
    )
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = await ExecuteResultAsync(
            [
                "BZMPOP",
                timeoutSeconds.ToString("R", CultureInfo.InvariantCulture),
                keyArray.Length.ToString(CultureInfo.InvariantCulture),
                .. keyArray,
                min ? "MIN" : "MAX",
                "COUNT",
                count.ToString(CultureInfo.InvariantCulture),
            ],
            keyArray[0],
            true,
            true,
            cancellationToken
        );

        if (!result.IsArray)
        {
            return null;
        }

        RedisResult[] parts = result.AsArray();
        if (parts.Length < 2 || !parts[1].IsArray)
        {
            return null;
        }

        return (parts[0].AsValue().ToString(), ParseMemberScorePairs(parts[1].AsArray()));
    }

    // BZMPOP 的第二个元素是"每个成员一个 [member, score] 子数组"，不是扁平数组。
    private static (string Member, double Score)[] ParseMemberScorePairs(RedisResult[] pairs)
    {
        var items = new (string Member, double Score)[pairs.Length];
        for (int i = 0; i < pairs.Length; i++)
        {
            RedisResult[] pair = pairs[i].AsArray();
            items[i] = (pair[0].AsValue().ToString(), double.Parse(pair[1].AsValue().ToString(), CultureInfo.InvariantCulture));
        }

        return items;
    }

    private async ValueTask<(string Key, string Member, double Score)?> BlockingZPopAsync(
        string command,
        IEnumerable<string> keys,
        double timeoutSeconds,
        CancellationToken cancellationToken
    )
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = await ExecuteResultAsync(
            [command, .. keyArray, timeoutSeconds.ToString("R", CultureInfo.InvariantCulture)],
            keyArray[0],
            true,
            true,
            cancellationToken
        );
        if (!result.IsArray)
        {
            return null;
        }

        RedisResult[] parts = result.AsArray();
        return parts.Length >= 3
            ? (parts[0].AsValue().ToString(), parts[1].AsValue().ToString(), double.Parse(parts[2].AsValue().ToString(), CultureInfo.InvariantCulture))
            : null;
    }

    private async ValueTask<RedisValue[]> ZLexRangeAsync(
        string command,
        string key,
        string min,
        string max,
        long? offset,
        long? count,
        CancellationToken cancellationToken
    )
    {
        if ((offset.HasValue || count.HasValue) && (!offset.HasValue || !count.HasValue))
        {
            throw new ArgumentException("LIMIT 需要 offset 与 count 同时给出");
        }

        var args = new List<string> { command, key, min, max };
        if (offset.HasValue)
        {
            args.Add("LIMIT");
            args.Add(offset.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(count!.Value.ToString(CultureInfo.InvariantCulture));
        }

        RedisResult result = await ExecuteResultAsync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    private async ValueTask<RedisValue[]> ZReadSetOpAsync(
        string command,
        IReadOnlyList<string> keys,
        IReadOnlyList<double>? weights,
        string? aggregate,
        bool withScores,
        CancellationToken cancellationToken
    )
    {
        if (keys.Count == 0)
        {
            throw new ArgumentException("至少需要一个源 key", nameof(keys));
        }

        if (weights is not null && weights.Count != keys.Count)
        {
            throw new ArgumentException("weights 数量必须与 keys 一致", nameof(weights));
        }

        List<string> args = [command, keys.Count.ToString(CultureInfo.InvariantCulture), .. keys];
        if (weights is not null)
        {
            args.Add("WEIGHTS");
            foreach (double weight in weights)
            {
                args.Add(weight.ToString("R", CultureInfo.InvariantCulture));
            }
        }

        if (!string.IsNullOrEmpty(aggregate))
        {
            args.Add("AGGREGATE");
            args.Add(aggregate);
        }

        if (withScores)
        {
            args.Add("WITHSCORES");
        }

        RedisResult result = await ExecuteResultAsync([.. args], keys[0], cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    private static void AppendZAddFlags(List<string> args, ZAddFlags flags)
    {
        if ((flags & ZAddFlags.OnlyIfNotExists) != 0)
        {
            args.Add("NX");
        }

        if ((flags & ZAddFlags.OnlyIfExists) != 0)
        {
            args.Add("XX");
        }

        if ((flags & ZAddFlags.GreaterThan) != 0)
        {
            args.Add("GT");
        }

        if ((flags & ZAddFlags.LessThan) != 0)
        {
            args.Add("LT");
        }

        if ((flags & ZAddFlags.Changed) != 0)
        {
            args.Add("CH");
        }

        if ((flags & ZAddFlags.Increment) != 0)
        {
            args.Add("INCR");
        }
    }
}
