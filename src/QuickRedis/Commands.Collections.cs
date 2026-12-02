using System.Globalization;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- List --------------------------------------------------------------------------

    /// <summary>LPUSH：左端入列，返回新长度</summary>
    public async ValueTask<long> LPushAsync(string key, params string[] values) =>
        (await ExecuteAsync(["LPUSH", key, .. values], key, true)).ToInt64();

    /// <summary>RPUSH：右端入列，返回新长度</summary>
    public async ValueTask<long> RPushAsync(string key, params string[] values) =>
        (await ExecuteAsync(["RPUSH", key, .. values], key, true)).ToInt64();

    /// <summary>LPOP：左端弹出</summary>
    public async ValueTask<RedisValue> LPopAsync(string key, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["LPOP", key], key, true, cancellationToken);

    /// <summary>RPOP：右端弹出</summary>
    public async ValueTask<RedisValue> RPopAsync(string key, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["RPOP", key], key, true, cancellationToken);

    /// <summary>LLEN：列表长度</summary>
    public async ValueTask<long> LLenAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["LLEN", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>LRANGE：按下标区间取元素</summary>
    public async ValueTask<RedisValue[]> LRangeAsync(string key, long start, long stop, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(
            ["LRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)],
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>LINDEX：按下标取元素（支持负下标）</summary>
    public async ValueTask<RedisValue> LIndexAsync(string key, long index, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["LINDEX", key, index.ToString(CultureInfo.InvariantCulture)], key, cancellationToken: cancellationToken);

    /// <summary>LREM：按值删除元素，count 控制方向与数量</summary>
    public async ValueTask<long> LRemAsync(string key, long count, string value, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(
            ["LREM", key, count.ToString(CultureInfo.InvariantCulture), value],
            key,
            true,
            cancellationToken
        )).ToInt64();

    /// <summary>LSET：按下标覆写元素</summary>
    public async ValueTask<bool> LSetAsync(string key, long index, string value, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(
            ["LSET", key, index.ToString(CultureInfo.InvariantCulture), value],
            key,
            true,
            cancellationToken
        )).ToString().Equals("OK", StringComparison.OrdinalIgnoreCase);

    /// <summary>LTRIM：裁剪到指定区间</summary>
    public async ValueTask<bool> LTrimAsync(string key, long start, long stop, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(
            ["LTRIM", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        )).ToBoolean();

    // ---- Set ---------------------------------------------------------------------------

    /// <summary>SADD：添加成员，返回新增数</summary>
    public async ValueTask<long> SAddAsync(string key, params string[] members) =>
        (await ExecuteAsync(["SADD", key, .. members], key, true)).ToInt64();

    /// <summary>SREM：删除成员，返回删除数</summary>
    public async ValueTask<long> SRemAsync(string key, params string[] members) =>
        (await ExecuteAsync(["SREM", key, .. members], key, true)).ToInt64();

    /// <summary>SMEMBERS：全部成员</summary>
    public async ValueTask<RedisValue[]> SMembersAsync(string key, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["SMEMBERS", key], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SISMEMBER：成员是否存在</summary>
    public async ValueTask<bool> SIsMemberAsync(string key, string member, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SISMEMBER", key, member], key, cancellationToken: cancellationToken)).ToBoolean();

    /// <summary>SCARD：成员数</summary>
    public async ValueTask<long> SCardAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SCARD", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>SPOP：随机弹出成员</summary>
    public async ValueTask<RedisValue> SPopAsync(string key, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["SPOP", key], key, true, cancellationToken);

    /// <summary>SRANDMEMBER：随机取成员（不删除）</summary>
    public async ValueTask<RedisValue[]> SRandMemberAsync(string key, int count, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(
            ["SRANDMEMBER", key, count.ToString(CultureInfo.InvariantCulture)],
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SUNION：并集</summary>
    public async ValueTask<RedisValue[]> SUnionAsync(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = await ExecuteResultAsync(["SUNION", .. keys], keys[0]);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SINTER：交集</summary>
    public async ValueTask<RedisValue[]> SInterAsync(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = await ExecuteResultAsync(["SINTER", .. keys], keys[0]);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SDIFF：差集</summary>
    public async ValueTask<RedisValue[]> SDiffAsync(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = await ExecuteResultAsync(["SDIFF", .. keys], keys[0]);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    // ---- Sorted Set ---------------------------------------------------------------------

    /// <summary>ZADD：添加/更新成员分数，返回新增数</summary>
    public async ValueTask<long> ZAddAsync(string key, IEnumerable<KeyValuePair<double, string>> members, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "ZADD", key };
        foreach (KeyValuePair<double, string> member in members)
        {
            args.Add(member.Key.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member.Value);
        }

        return args.Count == 2 ? 0 : (await ExecuteAsync([.. args], key, true, cancellationToken)).ToInt64();
    }

    /// <summary>ZREM：删除成员，返回删除数</summary>
    public async ValueTask<long> ZRemAsync(string key, params string[] members) =>
        (await ExecuteAsync(["ZREM", key, .. members], key, true)).ToInt64();

    /// <summary>ZSCORE：取成员分数</summary>
    public async ValueTask<RedisValue> ZScoreAsync(string key, string member, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["ZSCORE", key, member], key, cancellationToken: cancellationToken);

    /// <summary>ZCARD：成员数</summary>
    public async ValueTask<long> ZCardAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["ZCARD", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>ZRANGE：按排名区间取成员</summary>
    public async ValueTask<RedisValue[]> ZRangeAsync(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default)
    {
        string[] args = withScores
            ? ["ZRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture), "WITHSCORES"]
            : ["ZRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)];
        RedisResult result = await ExecuteResultAsync(args, key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZREVRANGE：按排名区间反向取成员</summary>
    public async ValueTask<RedisValue[]> ZRevRangeAsync(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default)
    {
        string[] args = withScores
            ? ["ZREVRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture), "WITHSCORES"]
            : ["ZREVRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)];
        RedisResult result = await ExecuteResultAsync(args, key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZRANK：成员排名（0 起）；成员不存在返回 null，与 <see cref="ZRevRankAsync"/> 对称。</summary>
    public async ValueTask<long?> ZRankAsync(string key, string member, CancellationToken cancellationToken = default)
    {
        RedisValue result = await ExecuteAsync(["ZRANK", key, member], key, cancellationToken: cancellationToken);
        return result.IsNull ? null : result.ToInt64();
    }

    /// <summary>ZINCRBY：累加成员分数并返回新分数</summary>
    public async ValueTask<RedisValue> ZIncrByAsync(string key, double increment, string member, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(
            ["ZINCRBY", key, increment.ToString("R", CultureInfo.InvariantCulture), member],
            key,
            true,
            cancellationToken
        );

    // ---- List 补充 -----------------------------------------------------------------------

    /// <summary>LINSERT：在基准元素前/后插入</summary>
    public async ValueTask<long> LInsertAsync(string key, bool before, string pivot, string value, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["LINSERT", key, before ? "BEFORE" : "AFTER", pivot, value], key, true, cancellationToken)).ToInt64();

    /// <summary>LPUSHX：键存在时才左端入列</summary>
    public async ValueTask<long> LPushXAsync(string key, params string[] values) =>
        (await ExecuteAsync(["LPUSHX", key, .. values], key, true)).ToInt64();

    /// <summary>RPUSHX：键存在时才右端入列</summary>
    public async ValueTask<long> RPushXAsync(string key, params string[] values) =>
        (await ExecuteAsync(["RPUSHX", key, .. values], key, true)).ToInt64();

    /// <summary>LMOVE（6.2+）：在两列表之间原子搬运一个元素</summary>
    public async ValueTask<RedisValue> LMoveAsync(string source, string destination, RedisListSide from, RedisListSide to, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(
            ["LMOVE", source, destination, from == RedisListSide.Left ? "LEFT" : "RIGHT", to == RedisListSide.Left ? "LEFT" : "RIGHT"],
            source,
            true,
            cancellationToken
        );

    /// <summary>RPOPLPUSH：右端弹出并左端压入目标列表</summary>
    public async ValueTask<RedisValue> RPopLPushAsync(string source, string destination, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["RPOPLPUSH", source, destination], source, true, cancellationToken);

    /// <summary>
    /// 元素首次出现的位置；不存在返回 null。rank 为负从尾部查起。
    /// </summary>
    public async ValueTask<long?> LPosAsync(string key, string element, long? rank = null, long? maxLen = null, CancellationToken cancellationToken = default)
    {
        List<string> args = ["LPOS", key, element];
        if (rank.HasValue)
        {
            args.Add("RANK");
            args.Add(rank.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (maxLen.HasValue)
        {
            args.Add("MAXLEN");
            args.Add(maxLen.Value.ToString(CultureInfo.InvariantCulture));
        }

        RedisValue result = await ExecuteAsync([.. args], key, cancellationToken: cancellationToken);
        return result.IsNull ? null : result.ToInt64();
    }

    /// <summary>
    /// 阻塞左弹（timeoutSeconds=0 表示无限阻塞）；超时返回 null。阻塞期间独占一条池化连接。
    /// </summary>
    public ValueTask<(string Key, RedisValue Value)?> BLPopAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingPopAsync("BLPOP", keys, timeoutSeconds, cancellationToken);

    /// <summary>BRPOP：阻塞式右端弹出，超时返回 null</summary>
    public ValueTask<(string Key, RedisValue Value)?> BRPopAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingPopAsync("BRPOP", keys, timeoutSeconds, cancellationToken);

    private async ValueTask<(string Key, RedisValue Value)?> BlockingPopAsync(string command, IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken)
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
        return parts.Length >= 2 ? (parts[0].AsValue().ToString(), parts[1].AsValue()) : null;
    }

    // ---- Set 补充 ------------------------------------------------------------------------

    /// <summary>SMISMEMBER（6.2+）：批量判断成员是否存在</summary>
    public async ValueTask<bool[]> SMIsMemberAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["SMISMEMBER", key, .. members], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue().ToBoolean()).ToArray() : [];
    }

    /// <summary>SMOVE：在两集合间原子移动成员</summary>
    public async ValueTask<bool> SMoveAsync(string source, string destination, string member, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SMOVE", source, destination, member], source, true, cancellationToken)).ToBoolean();

    /// <summary>SUNIONSTORE：并集写入目标键</summary>
    public async ValueTask<long> SUnionStoreAsync(string destination, params string[] keys) =>
        (await ExecuteAsync(["SUNIONSTORE", destination, .. keys], destination, true)).ToInt64();

    /// <summary>SINTERSTORE：交集写入目标键</summary>
    public async ValueTask<long> SInterStoreAsync(string destination, params string[] keys) =>
        (await ExecuteAsync(["SINTERSTORE", destination, .. keys], destination, true)).ToInt64();

    /// <summary>SDIFFSTORE：差集写入目标键</summary>
    public async ValueTask<long> SDiffStoreAsync(string destination, params string[] keys) =>
        (await ExecuteAsync(["SDIFFSTORE", destination, .. keys], destination, true)).ToInt64();

    /// <summary>SINTERCARD（7.0+）：交集基数，可限量</summary>
    public async ValueTask<long> SInterCardAsync(IEnumerable<string> keys, long? limit = null, CancellationToken cancellationToken = default)
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        List<string> args = ["SINTERCARD", keyArray.Length.ToString(CultureInfo.InvariantCulture), .. keyArray];
        if (limit.HasValue)
        {
            args.Add("LIMIT");
            args.Add(limit.Value.ToString(CultureInfo.InvariantCulture));
        }

        return (await ExecuteAsync([.. args], keyArray[0], cancellationToken: cancellationToken)).ToInt64();
    }

    /// <summary>SSCAN：增量遍历集合成员</summary>
    public async ValueTask<(long Cursor, RedisValue[] Items)> SScanAsync(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(BuildScanArgs("SSCAN", key, cursor, match, count), key, cancellationToken: cancellationToken);
        return ParseScanReply(result);
    }

    // ---- Sorted Set 补充 ------------------------------------------------------------------

    /// <summary>ZCOUNT：分数区间内成员数</summary>
    public async ValueTask<long> ZCountAsync(string key, string min, string max, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["ZCOUNT", key, min, max], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>
    /// 按分数区间取成员；min/max 支持 "-inf"/"+inf" 与开区间 "(1.5"。LIMIT 需同时给 offset 与 count。
    /// </summary>
    public ValueTask<RedisValue[]> ZRangeByScoreAsync(string key, string min, string max, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZRangeByScoreCoreAsync("ZRANGEBYSCORE", key, min, max, withScores, offset, count, cancellationToken);

    /// <summary>ZREVRANGEBYSCORE：按分数区间反向取成员</summary>
    public ValueTask<RedisValue[]> ZRevRangeByScoreAsync(string key, string max, string min, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZRangeByScoreCoreAsync("ZREVRANGEBYSCORE", key, max, min, withScores, offset, count, cancellationToken);

    private async ValueTask<RedisValue[]> ZRangeByScoreCoreAsync(string command, string key, string min, string max, bool withScores, long? offset, long? count, CancellationToken cancellationToken)
    {
        if (offset.HasValue != count.HasValue)
        {
            throw new ArgumentException("LIMIT 需要同时提供 offset 与 count");
        }

        List<string> args = [command, key, min, max];
        if (withScores)
        {
            args.Add("WITHSCORES");
        }

        if (offset.HasValue)
        {
            args.Add("LIMIT");
            args.Add(offset.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(count!.Value.ToString(CultureInfo.InvariantCulture));
        }

        RedisResult result = await ExecuteResultAsync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZREMRANGEBYSCORE：按分数区间删除</summary>
    public async ValueTask<long> ZRemRangeByScoreAsync(string key, string min, string max, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["ZREMRANGEBYSCORE", key, min, max], key, true, cancellationToken)).ToInt64();

    /// <summary>ZREMRANGEBYRANK：按排名区间删除</summary>
    public async ValueTask<long> ZRemRangeByRankAsync(string key, long start, long stop, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(
            ["ZREMRANGEBYRANK", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        )).ToInt64();

    /// <summary>
    /// 弹出分数最小的成员，返回 成员/分数 交替的扁平数组。
    /// </summary>
    public ValueTask<RedisValue[]> ZPopMinAsync(string key, int count = 1, CancellationToken cancellationToken = default) =>
        ZPopCoreAsync("ZPOPMIN", key, count, cancellationToken);

    /// <summary>ZPOPMAX：弹出最大成员</summary>
    public ValueTask<RedisValue[]> ZPopMaxAsync(string key, int count = 1, CancellationToken cancellationToken = default) =>
        ZPopCoreAsync("ZPOPMAX", key, count, cancellationToken);

    private async ValueTask<RedisValue[]> ZPopCoreAsync(string command, string key, int count, CancellationToken cancellationToken)
    {
        RedisResult result = await ExecuteResultAsync(
            [command, key, count.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            false,
            cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZMSCORE（6.2+）：批量取分数</summary>
    public async ValueTask<RedisValue[]> ZMScoreAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["ZMSCORE", key, .. members], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZREVRANK：成员反向排名，不存在返回 null</summary>
    public async ValueTask<long?> ZRevRankAsync(string key, string member, CancellationToken cancellationToken = default)
    {
        RedisValue result = await ExecuteAsync(["ZREVRANK", key, member], key, cancellationToken: cancellationToken);
        return result.IsNull ? null : result.ToInt64();
    }

    /// <summary>ZRANDMEMBER（6.2+）：随机取成员</summary>
    public async ValueTask<RedisValue[]> ZRandMemberAsync(string key, int count, bool withScores = false, CancellationToken cancellationToken = default)
    {
        List<string> args = ["ZRANDMEMBER", key, count.ToString(CultureInfo.InvariantCulture)];
        if (withScores)
        {
            args.Add("WITHSCORES");
        }

        RedisResult result = await ExecuteResultAsync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZUNIONSTORE：并集写入目标键</summary>
    public ValueTask<long> ZUnionStoreAsync(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default) =>
        ZStoreAsync("ZUNIONSTORE", destination, keys, weights, aggregate, cancellationToken);

    /// <summary>ZINTERSTORE：交集写入目标键</summary>
    public ValueTask<long> ZInterStoreAsync(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default) =>
        ZStoreAsync("ZINTERSTORE", destination, keys, weights, aggregate, cancellationToken);

    private async ValueTask<long> ZStoreAsync(string command, string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights, string? aggregate, CancellationToken cancellationToken)
    {
        if (keys.Count == 0)
        {
            throw new ArgumentException("至少需要一个源 key", nameof(keys));
        }

        if (weights is not null && weights.Count != keys.Count)
        {
            throw new ArgumentException("weights 数量必须与 keys 一致", nameof(weights));
        }

        List<string> args = [command, destination, keys.Count.ToString(CultureInfo.InvariantCulture), .. keys];
        if (weights is not null)
        {
            args.Add("WEIGHTS");
            foreach (double weight in weights)
            {
                args.Add(weight.ToString("R", CultureInfo.InvariantCulture));
            }
        }

        if (aggregate is not null)
        {
            args.Add("AGGREGATE");
            args.Add(aggregate);
        }

        return (await ExecuteAsync([.. args], destination, true, cancellationToken)).ToInt64();
    }

    /// <summary>
    /// 增量遍历有序集合：返回 成员/分数 交替的扁平数组。
    /// </summary>
    public async ValueTask<(long Cursor, RedisValue[] Items)> ZScanAsync(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(BuildScanArgs("ZSCAN", key, cursor, match, count), key, cancellationToken: cancellationToken);
        return ParseScanReply(result);
    }

    internal static string[] BuildScanArgs(string command, string key, long cursor, string? match, long? count)
    {
        List<string> args = [command, key, cursor.ToString(CultureInfo.InvariantCulture)];
        if (match is not null)
        {
            args.Add("MATCH");
            args.Add(match);
        }

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        return [.. args];
    }
}

/// <summary>
/// 列表端点（LMOVE 等命令的 LEFT/RIGHT）。
/// </summary>
public enum RedisListSide
{
    /// <summary>列表左端（头）</summary>
    Left,
    /// <summary>列表右端（尾）</summary>
    Right
}
