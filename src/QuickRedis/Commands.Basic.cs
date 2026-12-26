using System.Globalization;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- String ------------------------------------------------------------------------

    /// <summary>GET：读取字符串值；键不存在返回 nil</summary>
    public ValueTask<RedisValue> GetAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => ExecuteAsync(["GET", key], key, cancellationToken: cancellationToken);

    /// <summary>SET：写入字符串值，可带过期/NX/XX/KEEPTTL；返回是否写入</summary>
    public async ValueTask<bool> SetAsync(
        string key,
        RedisValueInput value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool keepTtl = false,
        CancellationToken cancellationToken = default
    )
    {
        if (keepTtl && expiry.HasValue)
        {
            // Redis 允许 NX/XX 与 KEEPTTL 组合，只拒绝 KEEPTTL 与 EX/PX/EXAT/PXAT 同时出现。
            throw new ArgumentException("KEEPTTL 不能与过期时间同时使用", nameof(keepTtl));
        }

        var args = StackArgs.Of<RedisValueInput>("SET", key, value);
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

        return (
            await ExecuteInputsSpanAsync(key, true, cancellationToken, args.Written)
        ).AsValue().AsSpan.SequenceEqual("OK"u8);
    }

    /// <summary>SETNX：仅在键不存在时写入并设过期</summary>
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

    /// <summary>INCR：整数自增 1</summary>
    public async ValueTask<long> IncrAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["INCR", key], key, true, cancellationToken)).ToInt64();

    /// <summary>INCRBY：整数按增量变化</summary>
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

    /// <summary>DECR：整数自减 1</summary>
    public async ValueTask<long> DecrAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["DECR", key], key, true, cancellationToken)).ToInt64();

    /// <summary>APPEND：追加到字符串尾部，返回新长度</summary>
    public async ValueTask<long> AppendAsync(
        string key,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) =>
        (await ExecuteInputsAsync(key, true, cancellationToken, "APPEND", key, value))
            .AsValue()
            .ToInt64();

    /// <summary>STRLEN：字符串长度（字节）</summary>
    public async ValueTask<long> StrLenAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["STRLEN", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>GETSET：写入新值并返回旧值</summary>
    public async ValueTask<RedisValue> GetSetAsync(
        string key,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) => (await ExecuteInputsAsync(key, true, cancellationToken, "GETSET", key, value)).AsValue();

    /// <summary>MGET：批量取值，缺失位置为 nil（集群下需同槽）</summary>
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
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>MSET：批量写入（集群下需同槽）</summary>
    public async ValueTask MSetAsync(
        IEnumerable<KeyValuePair<string, RedisValueInput>> items,
        CancellationToken cancellationToken = default
    )
    {
        RedisValueInput[] arguments = MSetArguments("MSET", items, out string firstKey);
        if (arguments.Length == 1)
        {
            return;
        }

        await ExecuteInputsAsync(firstKey, true, cancellationToken, arguments);
    }

    // ---- Hash --------------------------------------------------------------------------

    /// <summary>HGET：取哈希字段值</summary>
    public async ValueTask<RedisValue> HGetAsync(
        string key,
        string field,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["HGET", key, field], key, cancellationToken: cancellationToken);

    /// <summary>HSET：设置哈希字段，返回新增字段数</summary>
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

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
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

        RedisValueInput[] args = new RedisValueInput[2 + 2 * fields.Count];
        args[0] = "HSET";
        args[1] = key;
        int count = 2;
        foreach (KeyValuePair<string, RedisValueInput> field in fields)
        {
            args[count++] = field.Key;
            args[count++] = field.Value;
        }

        await ExecuteInputsAsync(key, true, cancellationToken, args);
    }

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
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

    /// <summary>HMGET：批量取字段，缺失为 nil</summary>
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
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>HGETALL：取全部字段与值</summary>
    public async ValueTask<Dictionary<string, RedisValue>> HGetAllAsync(
        string key,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(["HGETALL", key], key, cancellationToken: cancellationToken);
        return ParseHashFields(result);
    }

    /// <summary>
    /// 扁平回复逐元素取值；非数组回复给空数组。此前每处都写 LINQ 的 Select(...).ToArray()，
    /// 每次白送一个迭代器对象。
    /// </summary>
    internal static RedisValue[] ToValues(RedisResult result) => result.IsArray ? ToValues(result.AsArray()) : [];

    /// <summary>数组的每个元素取标量值。</summary>
    internal static RedisValue[] ToValues(RedisResult[] items)
    {
        var values = new RedisValue[items.Length];
        for (int i = 0; i < items.Length; i++)
        {
            values[i] = items[i].AsValue();
        }

        return values;
    }

    /// <summary>扁平回复逐元素按整数/OK 解析成布尔；非数组回复给空数组。</summary>
    internal static bool[] ToBooleans(RedisResult result)
    {
        if (!result.IsArray)
        {
            return [];
        }

        RedisResult[] items = result.AsArray();
        var values = new bool[items.Length];
        for (int i = 0; i < items.Length; i++)
        {
            values[i] = items[i].AsValue().ToBoolean();
        }

        return values;
    }

    /// <summary>扁平回复逐元素解析成整数；非数组回复给空数组。</summary>
    internal static long[] ToInt64s(RedisResult result)
    {
        if (!result.IsArray)
        {
            return [];
        }

        RedisResult[] items = result.AsArray();
        var values = new long[items.Length];
        for (int i = 0; i < items.Length; i++)
        {
            values[i] = items[i].AsValue().ToInt64();
        }

        return values;
    }

    /// <summary>扁平回复逐元素按 UTF-8 解码；非数组回复给空数组。</summary>
    internal static string[] ToStrings(RedisResult result)
    {
        if (!result.IsArray)
        {
            return [];
        }

        RedisResult[] items = result.AsArray();
        var values = new string[items.Length];
        for (int i = 0; i < items.Length; i++)
        {
            values[i] = items[i].AsValue().ToString();
        }

        return values;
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

    /// <summary>HDEL：删除字段，返回删除数</summary>
    public ValueTask<long> HDelAsync(string key, params string[] fields) =>
        HDelAsync(key, (IEnumerable<string>)fields);

    /// <summary>HDEL：删除字段，返回删除数</summary>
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

    /// <summary>HEXISTS：字段是否存在</summary>
    public async ValueTask<bool> HExistsAsync(
        string key,
        string field,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["HEXISTS", key, field], key, cancellationToken: cancellationToken)
        ).ToBoolean();

    /// <summary>HLEN：字段数量</summary>
    public async ValueTask<long> HLenAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["HLEN", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>HKEYS：全部字段名</summary>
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
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>HVALS：全部字段值</summary>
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
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>HINCRBY：哈希字段整数增减</summary>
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

    /// <summary>DEL：删除键，返回删除数</summary>
    public ValueTask<long> DelAsync(params string[] keys) =>
        DelAsync((IEnumerable<string>)keys, CancellationToken.None);

    /// <summary>DEL：删除键，返回删除数</summary>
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

    /// <summary>EXISTS：键是否存在</summary>
    public async ValueTask<bool> ExistsAsync(
        string key,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["EXISTS", key], key, cancellationToken: cancellationToken)
        ).ToBoolean();

    /// <summary>EXPIRE：设置相对过期</summary>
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

    /// <summary>EXPIREAT：设置绝对过期时刻</summary>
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

    /// <summary>TTL：剩余秒数（-1 无过期，-2 键不存在）</summary>
    public async ValueTask<long> TtlAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["TTL", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>PERSIST：移除过期时间</summary>
    public async ValueTask<bool> PersistAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["PERSIST", key], key, true, cancellationToken)).ToBoolean();

    /// <summary>TYPE：键的数据类型</summary>
    public async ValueTask<RedisValue> TypeAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["TYPE", key], key, cancellationToken: cancellationToken);

    /// <summary>RENAME：重命名（覆盖已有目标键）</summary>
    public async ValueTask<bool> RenameAsync(
        string key,
        string newKey,
        CancellationToken cancellationToken = default
    )
    {
        return (
            await ExecuteAsync(["RENAME", key, newKey], key, true, cancellationToken)
        ).AsSpan.SequenceEqual("OK"u8);
    }

    // ---- String 补充 ---------------------------------------------------------------------

    /// <summary>DECRBY：整数按减量变化</summary>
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

    /// <summary>INCRBYFLOAT：浮点增量变化</summary>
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

    /// <summary>GETDEL（6.2+）：取值并删除键</summary>
    public async ValueTask<RedisValue> GetDelAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["GETDEL", key], key, true, cancellationToken);

    /// <summary>GETEX：取值并按需设置过期</summary>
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

        var args = StackArgs.Of<string>("GETEX", key);
        if (expiry.HasValue)
        {
            args.Add("PX");
            args.Add(((long)expiry.Value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        }
        else if (persist)
        {
            args.Add("PERSIST");
        }

        return await ExecuteSpanAsync(args.Written, key, true, cancellationToken);
    }

    /// <summary>GETRANGE：取子串（含端点，支持负下标）</summary>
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

    /// <summary>SETRANGE：从偏移处覆写子串</summary>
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

    /// <summary>SETEX：写入并设置过期秒数</summary>
    public ValueTask<bool> SetExAsync(
        string key,
        RedisValueInput value,
        TimeSpan expiry,
        CancellationToken cancellationToken = default
    ) => SetAsync(key, value, expiry, false, false, cancellationToken);

    /// <summary>MSETNX：批量写入，任一键已存在则整批不写</summary>
    public async ValueTask<bool> MSetNxAsync(
        IEnumerable<KeyValuePair<string, RedisValueInput>> items,
        CancellationToken cancellationToken = default
    )
    {
        RedisValueInput[] arguments = MSetArguments("MSETNX", items, out string firstKey);
        if (arguments.Length == 1)
        {
            return false;
        }

        return (await ExecuteInputsAsync(firstKey, true, cancellationToken, arguments))
            .AsValue()
            .ToBoolean();
    }

    // ---- Hash 补充 -----------------------------------------------------------------------

    /// <summary>HSETNX：字段已存在时不覆盖</summary>
    public async ValueTask<bool> HSetNxAsync(
        string key,
        string field,
        RedisValueInput value,
        CancellationToken cancellationToken = default
    ) =>
        (await ExecuteInputsAsync(key, true, cancellationToken, "HSETNX", key, field, value))
            .AsValue()
            .ToBoolean();

    /// <summary>HINCRBYFLOAT：哈希字段浮点增减</summary>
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

    /// <summary>HSTRLEN：字段值的长度</summary>
    public async ValueTask<long> HStrLenAsync(
        string key,
        string field,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["HSTRLEN", key, field], key, cancellationToken: cancellationToken)
        ).ToInt64();

    /// <summary>HRANDFIELD（6.2+）：随机取字段</summary>
    public async ValueTask<RedisValue[]> HRandFieldAsync(
        string key,
        int count,
        bool withValues = false,
        CancellationToken cancellationToken = default
    )
    {
        var args = StackArgs.Of<string>("HRANDFIELD", key, count.ToString(CultureInfo.InvariantCulture));
        if (withValues)
        {
            args.Add("WITHVALUES");
        }

        RedisResult result = await ExecuteResultSpanAsync(
            args.Written,
            key,
            cancellationToken: cancellationToken
        );
        return QuickRedisClient.ToValues(result);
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

    /// <summary>UNLINK：异步删除（后台回收），返回删除数</summary>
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
        return QuickRedisClient.ToValues(result);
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
        var args = StackArgs.Of<string>("SCAN", cursor.ToString(CultureInfo.InvariantCulture));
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

        RedisResult result = await ExecuteResultSpanAsync(
            args.Written,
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
        return (next, QuickRedisClient.ToValues(items));
    }

    /// <summary>RANDOMKEY：随机取一个键</summary>
    public async ValueTask<RedisValue> RandomKeyAsync(
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["RANDOMKEY"], string.Empty, cancellationToken: cancellationToken);

    /// <summary>RENAMENX：目标键不存在时才重命名</summary>
    public async ValueTask<bool> RenameNxAsync(
        string key,
        string newKey,
        CancellationToken cancellationToken = default
    ) => (await ExecuteAsync(["RENAMENX", key, newKey], key, true, cancellationToken)).ToBoolean();

    /// <summary>TOUCH：批量刷新访问时长（LFU/LRU 语义）</summary>
    public async ValueTask<long> TouchAsync(params string[] keys)
    {
        if (keys.Length == 0)
        {
            return 0;
        }

        // TOUCH 在服务器侧是 readonly fast，标成写会白占主节点
        return (await ExecuteAsync(["TOUCH", .. keys], keys[0], false)).ToInt64();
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

    /// <summary>PEXPIRETIME（7.0+）：过期时刻的 Unix 毫秒</summary>
    public async ValueTask<long> PExpireTimeAsync(
        string key,
        CancellationToken cancellationToken = default
    ) =>
        (
            await ExecuteAsync(["PEXPIRETIME", key], key, cancellationToken: cancellationToken)
        ).ToInt64();

    /// <summary>COPY（6.2+）：复制键到目标名/目标库</summary>
    public async ValueTask<bool> CopyAsync(
        string source,
        string destination,
        bool replace = false,
        CancellationToken cancellationToken = default
    )
    {
        var args = StackArgs.Of<string>("COPY", source, destination);
        if (replace)
        {
            args.Add("REPLACE");
        }

        return (await ExecuteSpanAsync(args.Written, source, true, cancellationToken)).ToBoolean();
    }

    /// <summary>DUMP：导出键的二进制序列化表示</summary>
    public async ValueTask<RedisValue> DumpAsync(
        string key,
        CancellationToken cancellationToken = default
    ) => await ExecuteAsync(["DUMP", key], key, cancellationToken: cancellationToken);

    /// <summary>RESTORE：从 DUMP 载荷重建键</summary>
    public async ValueTask<bool> RestoreAsync(
        string key,
        long ttlMilliseconds,
        RedisValueInput payload,
        bool replace = false,
        CancellationToken cancellationToken = default
    )
    {
        var args = StackArgs.Of<RedisValueInput>(
            "RESTORE",
            key,
            ttlMilliseconds.ToString(CultureInfo.InvariantCulture),
            payload
        );
        if (replace)
        {
            args.Add("REPLACE");
        }

        return (await ExecuteInputsSpanAsync(key, true, cancellationToken, args.Written))
            .AsValue()
            .ToBoolean();
    }

    /// <summary>EXISTS：批量统计存在的键数</summary>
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
