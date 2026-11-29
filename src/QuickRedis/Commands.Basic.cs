using System.Globalization;
using System.Text;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- String ------------------------------------------------------------------------

    public ValueTask<RedisValue> GetAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => ExecuteAsync(["GET", key], key, cancellationToken: cancellationToken);

    public async ValueTask<bool> SetAsync(
        string key,
        RedisValueInput value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool keepTtl = false,
        CancellationToken cancellationToken = default
    )
    {
        if (keepTtl && (expiry.HasValue || onlyIfNotExists))
        {
            throw new ArgumentException("KEEPTTL 不能与过期时间或 NX 同时使用", nameof(keepTtl));
        }

        var args = new List<RedisValueInput> { "SET", key, value };
        if (expiry.HasValue)
        {
            args.Add("PX");
            args.Add(((long)expiry.Value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        }

        if (onlyIfNotExists)
        {
            args.Add("NX");
        }

        if (keepTtl)
        {
            args.Add("KEEPTTL");
        }

        RedisValue result = (
            await ExecuteInputsAsync(key, true, cancellationToken, [.. args])
        ).AsValue();
        return result.ToString().Equals("OK", StringComparison.OrdinalIgnoreCase);
    }

    public async ValueTask<bool> SetNxAsync(
        string key,
        RedisValueInput value,
        int expireSeconds,
        CancellationToken cancellationToken = default
    ) =>
        await SetAsync(
            key,
            value,
            TimeSpan.FromSeconds(expireSeconds),
            true,
            false,
            cancellationToken
        );

    public async ValueTask<long> IncrAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["INCR", key], key, true, cancellationToken)).ToInt64();

    public async ValueTask<long> IncrByAsync(
        string key,
        long value,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(
                ["INCRBY", key, value.ToString(CultureInfo.InvariantCulture)],
                key,
                true,
                cancellationToken
            )
        ).ToInt64();

    public async ValueTask<long> DecrAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["DECR", key], key, true, cancellationToken)).ToInt64();

    public async ValueTask<long> AppendAsync(
        string key,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) =>
        (await ExecuteInputsAsync(key, true, cancellationToken, "APPEND", key, value))
            .AsValue()
            .ToInt64();

    public async ValueTask<long> StrLenAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["STRLEN", key], key, cancellationToken: cancellationToken)).ToInt64();

    public async ValueTask<RedisValue> GetSetAsync(
        string key,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) => (await ExecuteInputsAsync(key, true, cancellationToken, "GETSET", key, value)).AsValue();

    public async ValueTask<RedisValue[]> MGetAsync(
        IEnumerable<string> keys,
        CancellationToken cancellationToken = default
    )
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            return [];
        }

        string[] args = new string[keyArray.Length + 1];
        args[0] = "MGET";
        keyArray.CopyTo(args, 1);
        RedisResult result = await ExecuteResultAsync(
            args,
            keyArray[0],
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    public async ValueTask MSetAsync(
        IEnumerable<KeyValuePair<string, RedisValueInput>> items,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<RedisValueInput> { "MSET" };
        string firstKey = string.Empty;
        foreach (KeyValuePair<string, RedisValueInput> item in items)
        {
            if (args.Count == 1)
            {
                firstKey = item.Key;
            }

            args.Add(item.Key);
            args.Add(item.Value);
        }

        if (args.Count == 1)
        {
            return;
        }

        await ExecuteInputsAsync(firstKey, true, cancellationToken, [.. args]);
    }

    // ---- Hash --------------------------------------------------------------------------

    public async ValueTask<RedisValue> HGetAsync(
        string key,
        string field,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["HGET", key, field], key, cancellationToken: cancellationToken);

    public long HSet(
        string key,
        string field,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) => ExecuteInputsSync(key, true, cancellationToken, "HSET", key, field, value).AsValue().ToInt64();

    public ValueTask<long> HSetAsync(
        string key,
        string field,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) => HSetAsyncCore(key, field, value, cancellationToken);

    private async ValueTask<long> HSetAsyncCore(
        string key,
        string field,
        RedisValueInput value,
        CancellationToken cancellationToken
    ) => (await ExecuteInputsAsync(key, true, cancellationToken, "HSET", key, field, value)).AsValue().ToInt64();

    public async ValueTask HMSetAsync(
        string key,
        IReadOnlyDictionary<string, RedisValueInput> fields,
        CancellationToken cancellationToken = default
    )
    {
        if (fields.Count == 0)
        {
            return;
        }

        var args = new List<RedisValueInput> { "HSET", key };
        foreach (KeyValuePair<string, RedisValueInput> field in fields)
        {
            args.Add(field.Key);
            args.Add(field.Value);
        }

        await ExecuteInputsAsync(key, true, cancellationToken, [.. args]);
    }

    public ValueTask HMSetAsync(
        string key,
        IReadOnlyDictionary<string, string> fields,
        CancellationToken cancellationToken = default
    )
    {
        var converted = new Dictionary<string, RedisValueInput>(
            fields.Count,
            StringComparer.Ordinal
        );
        foreach (KeyValuePair<string, string> field in fields)
        {
            converted[field.Key] = field.Value;
        }

        return HMSetAsync(key, converted, cancellationToken);
    }

    public async ValueTask<RedisValue[]> HMGetAsync(
        string key,
        IEnumerable<string> fields,
        CancellationToken cancellationToken = default
    )
    {
        string[] fieldArray = fields.ToArray();
        if (fieldArray.Length == 0)
        {
            return [];
        }

        string[] args = new string[fieldArray.Length + 2];
        args[0] = "HMGET";
        args[1] = key;
        fieldArray.CopyTo(args, 2);
        RedisResult result = await ExecuteResultAsync(
            args,
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    public Dictionary<string, RedisValue> HGetAll(
        string key,
        CancellationToken cancellationToken = default
    ) => ParseHashFields(ExecuteResultSync(["HGETALL", key], key, cancellationToken: cancellationToken));

    public async ValueTask<Dictionary<string, RedisValue>> HGetAllAsync(
        string key,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(["HGETALL", key], key, cancellationToken: cancellationToken);
        return ParseHashFields(result);
    }

    internal static Dictionary<string, RedisValue> ParseHashFields(RedisResult result)
    {
        RedisResult[] fields = result.IsArray ? result.AsArray() : [];
        var dict = new Dictionary<string, RedisValue>(fields.Length / 2, StringComparer.Ordinal);
        for (int i = 0; i + 1 < fields.Length; i += 2)
        {
            dict[fields[i].AsValue().ToString()] = fields[i + 1].AsValue();
        }

        return dict;
    }

    public ValueTask<long> HDelAsync(string key, params string[] fields) =>
        HDelAsync(key, (IEnumerable<string>)fields);

    public async ValueTask<long> HDelAsync(
        string key,
        IEnumerable<string> fields,
        CancellationToken cancellationToken = default
    )
    {
        string[] fieldArray = fields.ToArray();
        if (fieldArray.Length == 0)
        {
            return 0;
        }

        string[] args = new string[fieldArray.Length + 2];
        args[0] = "HDEL";
        args[1] = key;
        fieldArray.CopyTo(args, 2);
        return (await ExecuteAsync(args, key, true, cancellationToken)).ToInt64();
    }

    public async ValueTask<bool> HExistsAsync(
        string key,
        string field,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["HEXISTS", key, field], key, cancellationToken: cancellationToken)
        ).ToBoolean();

    public async ValueTask<long> HLenAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["HLEN", key], key, cancellationToken: cancellationToken)).ToInt64();

    public async ValueTask<RedisValue[]> HKeysAsync(
        string key,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(
            ["HKEYS", key],
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    public async ValueTask<RedisValue[]> HValsAsync(
        string key,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(
            ["HVALS", key],
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    public async ValueTask<long> HIncrByAsync(
        string key,
        string field,
        long value,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(
                ["HINCRBY", key, field, value.ToString(CultureInfo.InvariantCulture)],
                key,
                true,
                cancellationToken
            )
        ).ToInt64();

    // ---- Key ---------------------------------------------------------------------------

    public ValueTask<long> DelAsync(params string[] keys) =>
        DelAsync((IEnumerable<string>)keys, CancellationToken.None);

    public async ValueTask<long> DelAsync(
        IEnumerable<string> keys,
        CancellationToken cancellationToken
    )
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            return 0;
        }

        string[] args = new string[keyArray.Length + 1];
        args[0] = "DEL";
        keyArray.CopyTo(args, 1);
        return (await ExecuteAsync(args, keyArray[0], true, cancellationToken)).ToInt64();
    }

    public async ValueTask<bool> ExistsAsync(
        string key,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["EXISTS", key], key, cancellationToken: cancellationToken)
        ).ToBoolean();

    public async ValueTask<bool> ExpireAsync(
        string key,
        TimeSpan expiry,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(
                [
                    "PEXPIRE",
                    key,
                    ((long)expiry.TotalMilliseconds).ToString(CultureInfo.InvariantCulture),
                ],
                key,
                true,
                cancellationToken
            )
        ).ToBoolean();

    public async ValueTask<bool> ExpireAtAsync(
        string key,
        DateTimeOffset when,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(
                [
                    "PEXPIREAT",
                    key,
                    when.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture),
                ],
                key,
                true,
                cancellationToken
            )
        ).ToBoolean();

    public async ValueTask<long> TtlAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["PTTL", key], key, cancellationToken: cancellationToken)).ToInt64();

    public async ValueTask<bool> PersistAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["PERSIST", key], key, true, cancellationToken)).ToBoolean();

    public async ValueTask<RedisValue> TypeAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["TYPE", key], key, cancellationToken: cancellationToken);

    public async ValueTask<bool> RenameAsync(
        string key,
        string newKey,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue result = await ExecuteAsync(
            ["RENAME", key, newKey],
            key,
            true,
            cancellationToken
        );
        return result.ToString().Equals("OK", StringComparison.OrdinalIgnoreCase);
    }

    // ---- String 补充 ---------------------------------------------------------------------

    public async ValueTask<long> DecrByAsync(
        string key,
        long value,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(
                ["DECRBY", key, value.ToString(CultureInfo.InvariantCulture)],
                key,
                true,
                cancellationToken
            )
        ).ToInt64();

    public async ValueTask<RedisValue> IncrByFloatAsync(
        string key,
        double value,
        CancellationToken cancellationToken = default
    ) =>
        await ExecuteAsync(
            ["INCRBYFLOAT", key, value.ToString("R", CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        );

    public async ValueTask<RedisValue> GetDelAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["GETDEL", key], key, true, cancellationToken);

    public async ValueTask<RedisValue> GetExAsync(
        string key,
        TimeSpan? expiry = null,
        bool persist = false,
        CancellationToken cancellationToken = default
    )
    {
        if (expiry.HasValue && persist)
        {
            throw new ArgumentException("过期时间与 PERSIST 不能同时使用", nameof(persist));
        }

        List<string> args = ["GETEX", key];
        if (expiry.HasValue)
        {
            args.Add("PX");
            args.Add(((long)expiry.Value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        }
        else if (persist)
        {
            args.Add("PERSIST");
        }

        return await ExecuteAsync([.. args], key, true, cancellationToken);
    }

    public async ValueTask<RedisValue> GetRangeAsync(
        string key,
        long start,
        long end,
        CancellationToken cancellationToken = default
    ) =>
        await ExecuteAsync(
            [
                "GETRANGE",
                key,
                start.ToString(CultureInfo.InvariantCulture),
                end.ToString(CultureInfo.InvariantCulture),
            ],
            key,
            cancellationToken: cancellationToken
        );

    public async ValueTask<long> SetRangeAsync(
        string key,
        long offset,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteInputsAsync(
                key,
                true,
                cancellationToken,
                "SETRANGE",
                key,
                offset.ToString(CultureInfo.InvariantCulture),
                value
            )
        )
            .AsValue()
            .ToInt64();

    public ValueTask<bool> SetExAsync(
        string key,
        RedisValueInput value,
        TimeSpan expiry,
        CancellationToken cancellationToken = default
    ) => SetAsync(key, value, expiry, false, false, cancellationToken);

    public async ValueTask<bool> MSetNxAsync(
        IEnumerable<KeyValuePair<string, RedisValueInput>> items,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<RedisValueInput> { "MSETNX" };
        string firstKey = string.Empty;
        foreach (KeyValuePair<string, RedisValueInput> item in items)
        {
            if (args.Count == 1)
            {
                firstKey = item.Key;
            }

            args.Add(item.Key);
            args.Add(item.Value);
        }

        if (args.Count == 1)
        {
            return false;
        }

        return (await ExecuteInputsAsync(firstKey, true, cancellationToken, [.. args]))
            .AsValue()
            .ToBoolean();
    }

    // ---- Hash 补充 -----------------------------------------------------------------------

    public async ValueTask<bool> HSetNxAsync(
        string key,
        string field,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) =>
        (await ExecuteInputsAsync(key, true, cancellationToken, "HSETNX", key, field, value))
            .AsValue()
            .ToBoolean();

    public async ValueTask<RedisValue> HIncrByFloatAsync(
        string key,
        string field,
        double value,
        CancellationToken cancellationToken = default
    ) =>
        await ExecuteAsync(
            ["HINCRBYFLOAT", key, field, value.ToString("R", CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        );

    public async ValueTask<long> HStrLenAsync(
        string key,
        string field,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["HSTRLEN", key, field], key, cancellationToken: cancellationToken)
        ).ToInt64();

    public async ValueTask<RedisValue[]> HRandFieldAsync(
        string key,
        int count,
        bool withValues = false,
        CancellationToken cancellationToken = default
    )
    {
        List<string> args = ["HRANDFIELD", key, count.ToString(CultureInfo.InvariantCulture)];
        if (withValues)
        {
            args.Add("WITHVALUES");
        }

        RedisResult result = await ExecuteResultAsync(
            [.. args],
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>
    /// 增量遍历哈希：返回 field/value 交替的扁平数组。
    /// </summary>
    public async ValueTask<(long Cursor, RedisValue[] Items)> HScanAsync(
        string key,
        long cursor = 0,
        string? match = null,
        long? count = null,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(
            BuildScanArgs("HSCAN", key, cursor, match, count),
            key,
            cancellationToken: cancellationToken
        );
        return ParseScanReply(result);
    }

    // ---- Key 补充 ------------------------------------------------------------------------

    public async ValueTask<long> UnlinkAsync(params string[] keys)
    {
        if (keys.Length == 0)
        {
            return 0;
        }

        return (await ExecuteAsync(["UNLINK", .. keys], keys[0], true)).ToInt64();
    }

    /// <summary>
    /// 列出匹配 key（KEYS 为 O(N)，生产环境优先用 ScanAsync）。
    /// </summary>
    public async ValueTask<RedisValue[]> KeysAsync(
        string pattern,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(
            ["KEYS", pattern],
            string.Empty,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>
    /// 增量遍历 key 空间：返回下一游标与本批 key；游标回到 0 表示遍历结束。
    /// </summary>
    public async ValueTask<(long Cursor, RedisValue[] Items)> ScanAsync(
        long cursor = 0,
        string? match = null,
        long? count = null,
        CancellationToken cancellationToken = default
    )
    {
        List<string> args = ["SCAN", cursor.ToString(CultureInfo.InvariantCulture)];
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

        RedisResult result = await ExecuteResultAsync(
            [.. args],
            string.Empty,
            cancellationToken: cancellationToken
        );
        return ParseScanReply(result);
    }

    internal static (long Cursor, RedisValue[] Items) ParseScanReply(RedisResult result)
    {
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        if (parts.Length < 2)
        {
            return (0, []);
        }

        long next = parts[0].AsValue().ToInt64();
        RedisResult[] items = parts[1].IsArray ? parts[1].AsArray() : [];
        return (next, items.Select(item => item.AsValue()).ToArray());
    }

    public async ValueTask<RedisValue> RandomKeyAsync(
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["RANDOMKEY"], string.Empty, cancellationToken: cancellationToken);

    public async ValueTask<bool> RenameNxAsync(
        string key,
        string newKey,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["RENAMENX", key, newKey], key, true, cancellationToken)).ToBoolean();

    public async ValueTask<long> TouchAsync(params string[] keys)
    {
        if (keys.Length == 0)
        {
            return 0;
        }

        return (await ExecuteAsync(["TOUCH", .. keys], keys[0], true)).ToInt64();
    }

    /// <summary>
    /// key 的过期 Unix 时间戳（秒）；-1 永不过期，-2 不存在。
    /// </summary>
    public async ValueTask<long> ExpireTimeAsync(
        string key,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["EXPIRETIME", key], key, cancellationToken: cancellationToken)
        ).ToInt64();

    public async ValueTask<long> PExpireTimeAsync(
        string key,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["PEXPIRETIME", key], key, cancellationToken: cancellationToken)
        ).ToInt64();

    public async ValueTask<bool> CopyAsync(
        string source,
        string destination,
        bool replace = false,
        CancellationToken cancellationToken = default
    )
    {
        List<string> args = ["COPY", source, destination];
        if (replace)
        {
            args.Add("REPLACE");
        }

        return (await ExecuteAsync([.. args], source, true, cancellationToken)).ToBoolean();
    }

    public async ValueTask<RedisValue> DumpAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["DUMP", key], key, cancellationToken: cancellationToken);

    public async ValueTask<bool> RestoreAsync(
        string key,
        long ttlMilliseconds,
        RedisValueInput payload,
        bool replace = false,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<RedisValueInput>
        {
            "RESTORE",
            key,
            ttlMilliseconds.ToString(CultureInfo.InvariantCulture),
            payload,
        };
        if (replace)
        {
            args.Add("REPLACE");
        }

        return (await ExecuteInputsAsync(key, true, cancellationToken, [.. args]))
            .AsValue()
            .ToBoolean();
    }

    public async ValueTask<long> ExistsManyAsync(
        IEnumerable<string> keys,
        CancellationToken cancellationToken = default
    )
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            return 0;
        }

        return (
            await ExecuteAsync(
                ["EXISTS", .. keyArray],
                keyArray[0],
                cancellationToken: cancellationToken
            )
        ).ToInt64();
    }
}
