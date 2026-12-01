using System.Globalization;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- List / Set 补充 ------------------------------------------------------------------

    /// <summary>LPOP 带 count（Redis 6.2+）：一次弹出多个，返回数组（键不存在时为空数组）。</summary>
    public ValueTask<RedisValue[]> LPopAsync(string key, int count, CancellationToken cancellationToken = default) =>
        PopManyAsync("LPOP", key, count, cancellationToken);

    /// <summary>RPOP 带 count（Redis 6.2+）。</summary>
    public ValueTask<RedisValue[]> RPopAsync(string key, int count, CancellationToken cancellationToken = default) =>
        PopManyAsync("RPOP", key, count, cancellationToken);

    /// <summary>SPOP 带 count：随机弹出多个成员。</summary>
    public ValueTask<RedisValue[]> SPopAsync(string key, int count, CancellationToken cancellationToken = default) =>
        PopManyAsync("SPOP", key, count, cancellationToken);

    /// <summary>
    /// LPOS COUNT（Redis 6.0.6+）：返回最多 count 个匹配下标；rank 可为负（从后往前），maxLen 限制扫描长度。
    /// 与单值 LPosAsync 分开命名，避免 int 实参在 rank/count 之间产生重载歧义。
    /// </summary>
    public async ValueTask<long[]> LPosCountAsync(
        string key,
        string element,
        int count,
        long? rank = null,
        long? maxLen = null,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<string> { "LPOS", key, element, "COUNT", count.ToString(CultureInfo.InvariantCulture) };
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

        RedisResult result = await ExecuteResultAsync([.. args], key, false, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue().ToInt64()).ToArray() : [];
    }

    /// <summary>BLMOVE（Redis 6.2+）：阻塞版 LMOVE，超时返回 nil。</summary>
    public async ValueTask<RedisValue> BLMoveAsync(
        string source,
        string destination,
        RedisListSide from,
        RedisListSide to,
        double timeoutSeconds,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(
            [
                "BLMOVE", source, destination,
                from == RedisListSide.Left ? "LEFT" : "RIGHT",
                to == RedisListSide.Left ? "LEFT" : "RIGHT",
                timeoutSeconds.ToString("R", CultureInfo.InvariantCulture),
            ],
            source,
            true,
            true,
            cancellationToken
        );
        return result.AsValue();
    }

    /// <summary>LMPOP（Redis 7.0+）：从第一个非空列表弹出 count 个元素；超时/全空返回 null。</summary>
    public ValueTask<(string Key, RedisValue[] Values)?> LMPopAsync(
        IEnumerable<string> keys,
        RedisListSide side,
        int count = 1,
        CancellationToken cancellationToken = default
    ) => MultiPopAsync("LMPOP", null, keys, side == RedisListSide.Left ? "LEFT" : "RIGHT", count, cancellationToken);

    /// <summary>BLMPOP（Redis 7.0+）：阻塞版 LMPOP。</summary>
    public ValueTask<(string Key, RedisValue[] Values)?> BLMPopAsync(
        double timeoutSeconds,
        IEnumerable<string> keys,
        RedisListSide side,
        int count = 1,
        CancellationToken cancellationToken = default
    ) => MultiPopAsync("BLMPOP", timeoutSeconds, keys, side == RedisListSide.Left ? "LEFT" : "RIGHT", count, cancellationToken);

    /// <summary>ZMPOP（Redis 7.0+）：从第一个非空排序集弹出 count 个成员；min=true 取最小端。</summary>
    public ValueTask<(string Key, (string Member, double Score)[] Items)?> ZMPopAsync(
        IEnumerable<string> keys,
        bool min,
        int count = 1,
        CancellationToken cancellationToken = default
    ) => ZMultiPopAsync("ZMPOP", null, keys, min, count, cancellationToken);

    private async ValueTask<RedisValue[]> PopManyAsync(string command, string key, int count, CancellationToken cancellationToken)
    {
        if (count <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(count), "count 必须为正");
        }

        RedisResult result = await ExecuteResultAsync(
            [command, key, count.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            false,
            cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    private async ValueTask<(string Key, RedisValue[] Values)?> MultiPopAsync(
        string command,
        double? timeoutSeconds,
        IEnumerable<string> keys,
        string side,
        int count,
        CancellationToken cancellationToken
    )
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        var args = new List<string>();
        if (timeoutSeconds.HasValue)
        {
            args.Add(timeoutSeconds.Value.ToString("R", CultureInfo.InvariantCulture));
        }

        args.Add(keyArray.Length.ToString(CultureInfo.InvariantCulture));
        args.AddRange(keyArray);
        args.Add(side);
        args.Add("COUNT");
        args.Add(count.ToString(CultureInfo.InvariantCulture));

        RedisResult result = await ExecuteResultAsync(
            [command, .. args],
            keyArray[0],
            true,
            timeoutSeconds.HasValue,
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

        return (parts[0].AsValue().ToString(), parts[1].AsArray().Select(x => x.AsValue()).ToArray());
    }

    private async ValueTask<(string Key, (string Member, double Score)[] Items)?> ZMultiPopAsync(
        string command,
        double? timeoutSeconds,
        IEnumerable<string> keys,
        bool min,
        int count,
        CancellationToken cancellationToken
    )
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        var args = new List<string>();
        if (timeoutSeconds.HasValue)
        {
            args.Add(timeoutSeconds.Value.ToString("R", CultureInfo.InvariantCulture));
        }

        args.Add(keyArray.Length.ToString(CultureInfo.InvariantCulture));
        args.AddRange(keyArray);
        args.Add(min ? "MIN" : "MAX");
        args.Add("COUNT");
        args.Add(count.ToString(CultureInfo.InvariantCulture));

        RedisResult result = await ExecuteResultAsync(
            [command, .. args],
            keyArray[0],
            true,
            timeoutSeconds.HasValue,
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

        // 与 BZMPOP 同形：每个成员是一个 [member, score] 子数组。
        RedisResult[] pairs = parts[1].AsArray();
        var items = new (string Member, double Score)[pairs.Length];
        for (int i = 0; i < pairs.Length; i++)
        {
            RedisResult[] pair = pairs[i].AsArray();
            items[i] = (pair[0].AsValue().ToString(), double.Parse(pair[1].AsValue().ToString(), CultureInfo.InvariantCulture));
        }

        return (parts[0].AsValue().ToString(), items);
    }
}
