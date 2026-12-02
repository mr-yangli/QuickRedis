using System.Globalization;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

/// <summary>
/// 同步命令面（ISyncRedisClient 实现）：全部走独占连接真同步 I/O（直接 socket 读写，
/// 零 Task/状态机/线程池跳转），与异步视图共用连接池与拓扑。多线程并发调用时连接由池串行化。
/// 高并发 Web 场景建议用异步接口（多路复用合并写的吞吐天花板更高）。
/// </summary>
public sealed partial class QuickRedisClient
{
    // ---- String ------------------------------------------------------------------------

    /// <summary>GET：读取字符串值；键不存在返回 nil</summary>
    public RedisValue Get(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["GET", key], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>SET：写入字符串值，可带过期/NX/XX/KEEPTTL；返回是否写入</summary>
    public bool Set(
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

        RedisValue result = ExecuteInputsSync(key, true, cancellationToken, [.. args]).AsValue();
        return result.ToString().Equals("OK", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>SETNX：仅在键不存在时写入并设过期</summary>
    public bool SetNx(string key, RedisValueInput value, int expireSeconds, CancellationToken cancellationToken = default) =>
        Set(key, value, TimeSpan.FromSeconds(expireSeconds), true, false, cancellationToken);

    /// <summary>SETEX：写入并设置过期秒数</summary>
    public bool SetEx(string key, RedisValueInput value, TimeSpan expiry, CancellationToken cancellationToken = default) =>
        Set(key, value, expiry, false, false, cancellationToken);

    /// <summary>INCR：整数自增 1</summary>
    public long Incr(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["INCR", key], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>INCRBY：整数按增量变化</summary>
    public long IncrBy(string key, long value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["INCRBY", key, value.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue().ToInt64();

    /// <summary>INCRBYFLOAT：浮点增量变化</summary>
    public RedisValue IncrByFloat(string key, double value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["INCRBYFLOAT", key, value.ToString("R", CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue();

    /// <summary>DECR：整数自减 1</summary>
    public long Decr(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["DECR", key], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>DECRBY：整数按减量变化</summary>
    public long DecrBy(string key, long value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["DECRBY", key, value.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue().ToInt64();

    /// <summary>APPEND：追加到字符串尾部，返回新长度</summary>
    public long Append(string key, RedisValueInput value, CancellationToken cancellationToken = default) =>
        ExecuteInputsSync(key, true, cancellationToken, "APPEND", key, value).AsValue().ToInt64();

    /// <summary>STRLEN：字符串长度（字节）</summary>
    public long StrLen(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["STRLEN", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>GETSET：写入新值并返回旧值</summary>
    public RedisValue GetSet(string key, RedisValueInput value, CancellationToken cancellationToken = default) =>
        ExecuteInputsSync(key, true, cancellationToken, "GETSET", key, value).AsValue();

    /// <summary>GETDEL（6.2+）：取值并删除键</summary>
    public RedisValue GetDel(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["GETDEL", key], key, true, cancellationToken).AsValue();

    /// <summary>GETEX：取值并按需设置过期</summary>
    public RedisValue GetEx(string key, TimeSpan? expiry = null, bool persist = false, CancellationToken cancellationToken = default)
    {
        if (expiry.HasValue && persist)
        {
            throw new ArgumentException("GETEX 的过期时间与 PERSIST 不能同时使用", nameof(persist));
        }

        var args = new List<string> { "GETEX", key };
        if (expiry.HasValue)
        {
            args.Add("PX");
            args.Add(((long)expiry.Value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        }

        if (persist)
        {
            args.Add("PERSIST");
        }

        return ExecuteResultSync([.. args], key, true, cancellationToken).AsValue();
    }

    /// <summary>GETRANGE：取子串（含端点，支持负下标）</summary>
    public RedisValue GetRange(string key, long start, long end, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["GETRANGE", key, start.ToString(CultureInfo.InvariantCulture), end.ToString(CultureInfo.InvariantCulture)],
            key,
            cancellationToken: cancellationToken
        ).AsValue();

    /// <summary>SETRANGE：从偏移处覆写子串</summary>
    public long SetRange(string key, long offset, RedisValueInput value, CancellationToken cancellationToken = default) =>
        ExecuteInputsSync(
            key,
            true,
            cancellationToken,
            "SETRANGE",
            key,
            offset.ToString(CultureInfo.InvariantCulture),
            value
        ).AsValue().ToInt64();

    /// <summary>MGET：批量取值，缺失位置为 nil（集群下需同槽）</summary>
    public RedisValue[] MGet(IEnumerable<string> keys, CancellationToken cancellationToken = default)
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            return [];
        }

        string[] args = new string[keyArray.Length + 1];
        args[0] = "MGET";
        keyArray.CopyTo(args, 1);
        RedisResult result = ExecuteResultSync(args, keyArray[0], cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>MSET：批量写入（集群下需同槽）</summary>
    public void MSet(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default)
    {
        var args = new List<RedisValueInput> { "MSET" };
        string firstKey = string.Empty;
        foreach (KeyValuePair<string, RedisValueInput> item in items)
        {
            if (firstKey.Length == 0)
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

        ExecuteInputsSync(firstKey, true, cancellationToken, [.. args]);
    }

    /// <summary>MSETNX：批量写入，任一键已存在则整批不写</summary>
    public bool MSetNx(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default)
    {
        var args = new List<RedisValueInput> { "MSETNX" };
        string firstKey = string.Empty;
        foreach (KeyValuePair<string, RedisValueInput> item in items)
        {
            if (firstKey.Length == 0)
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

        return ExecuteInputsSync(firstKey, true, cancellationToken, [.. args]).AsValue().ToBoolean();
    }

    // ---- Hash --------------------------------------------------------------------------

    /// <summary>HSET：设置哈希字段，返回新增字段数</summary>
    public long HSet(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default) =>
        ExecuteInputsSync(key, true, cancellationToken, "HSET", key, field, value).AsValue().ToInt64();

    /// <summary>HGET：取哈希字段值</summary>
    public RedisValue HGet(string key, string field, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["HGET", key, field], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>HSETNX：字段已存在时不覆盖</summary>
    public bool HSetNx(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default) =>
        ExecuteInputsSync(key, true, cancellationToken, "HSETNX", key, field, value).AsValue().ToBoolean();

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
    public void HMSet(string key, IReadOnlyDictionary<string, RedisValueInput> fields, CancellationToken cancellationToken = default)
    {
        if (fields.Count == 0)
        {
            return;
        }

        // 与异步面一致发 HSET：HMSET 自 Redis 4.0 起废弃（精简发行版会移除），
        // 且回复是 +OK 而非新增字段数，同名 API 两面发不同命令只会埋坑。
        var args = new List<RedisValueInput> { "HSET", key };
        foreach (KeyValuePair<string, RedisValueInput> field in fields)
        {
            args.Add(field.Key);
            args.Add(field.Value);
        }

        ExecuteInputsSync(key, true, cancellationToken, [.. args]);
    }

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
    public void HMSet(string key, IReadOnlyDictionary<string, string> fields, CancellationToken cancellationToken = default)
    {
        var converted = new Dictionary<string, RedisValueInput>(fields.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, string> field in fields)
        {
            converted[field.Key] = field.Value;
        }

        HMSet(key, converted, cancellationToken);
    }

    /// <summary>HMGET：批量取字段，缺失为 nil</summary>
    public RedisValue[] HMGet(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default)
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
        RedisResult result = ExecuteResultSync(args, key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>HGETALL：取全部字段与值</summary>
    public Dictionary<string, RedisValue> HGetAll(string key, CancellationToken cancellationToken = default) =>
        ParseHashFields(ExecuteResultSync(["HGETALL", key], key, cancellationToken: cancellationToken));

    /// <summary>HDEL：删除字段，返回删除数</summary>
    public long HDel(string key, params string[] fields) => HDel(key, (IEnumerable<string>)fields, CancellationToken.None);

    /// <summary>HDEL：删除字段，返回删除数</summary>
    public long HDel(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default)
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
        return ExecuteResultSync(args, key, true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>HEXISTS：字段是否存在</summary>
    public bool HExists(string key, string field, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["HEXISTS", key, field], key, cancellationToken: cancellationToken).AsValue().ToBoolean();

    /// <summary>HLEN：字段数量</summary>
    public long HLen(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["HLEN", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>HKEYS：全部字段名</summary>
    public RedisValue[] HKeys(string key, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["HKEYS", key], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>HVALS：全部字段值</summary>
    public RedisValue[] HVals(string key, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["HVALS", key], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>HINCRBY：哈希字段整数增减</summary>
    public long HIncrBy(string key, string field, long value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["HINCRBY", key, field, value.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue().ToInt64();

    /// <summary>HINCRBYFLOAT：哈希字段浮点增减</summary>
    public RedisValue HIncrByFloat(string key, string field, double value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["HINCRBYFLOAT", key, field, value.ToString("R", CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue();

    /// <summary>HSTRLEN：字段值的长度</summary>
    public long HStrLen(string key, string field, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["HSTRLEN", key, field], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>HRANDFIELD（6.2+）：随机取字段</summary>
    public RedisValue[] HRandField(string key, int count, bool withValues = false, CancellationToken cancellationToken = default)
    {
        List<string> args = ["HRANDFIELD", key, count.ToString(CultureInfo.InvariantCulture)];
        if (withValues)
        {
            args.Add("WITHVALUES");
        }

        RedisResult result = ExecuteResultSync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>HSCAN：增量遍历哈希字段</summary>
    public (long Cursor, RedisValue[] Items) HScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            QuickRedisClient.BuildScanArgs("HSCAN", key, cursor, match, count),
            key,
            cancellationToken: cancellationToken
        );
        return QuickRedisClient.ParseScanReply(result);
    }

    // ---- Key ---------------------------------------------------------------------------

    /// <summary>DEL：删除键，返回删除数</summary>
    public long Del(params string[] keys) => Del((IEnumerable<string>)keys, CancellationToken.None);

    /// <summary>DEL：删除键，返回删除数</summary>
    public long Del(IEnumerable<string> keys, CancellationToken cancellationToken)
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            return 0;
        }

        string[] args = new string[keyArray.Length + 1];
        args[0] = "DEL";
        keyArray.CopyTo(args, 1);
        return ExecuteResultSync(args, keyArray[0], true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>UNLINK：异步删除（后台回收），返回删除数</summary>
    public long Unlink(params string[] keys)
    {
        if (keys.Length == 0)
        {
            return 0;
        }

        return ExecuteResultSync(["UNLINK", .. keys], keys[0], true).AsValue().ToInt64();
    }

    /// <summary>EXISTS：键是否存在</summary>
    public bool Exists(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["EXISTS", key], key, cancellationToken: cancellationToken).AsValue().ToBoolean();

    /// <summary>EXISTS：批量统计存在的键数</summary>
    public long ExistsMany(IEnumerable<string> keys, CancellationToken cancellationToken = default)
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            return 0;
        }

        return ExecuteResultSync(["EXISTS", .. keyArray], keyArray[0], cancellationToken: cancellationToken).AsValue().ToInt64();
    }

    /// <summary>EXPIRE：设置相对过期</summary>
    public bool Expire(string key, TimeSpan expiry, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["PEXPIRE", key, ((long)expiry.TotalMilliseconds).ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue().ToBoolean();

    /// <summary>EXPIREAT：设置绝对过期时刻</summary>
    public bool ExpireAt(string key, DateTimeOffset when, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["PEXPIREAT", key, when.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue().ToBoolean();

    /// <summary>EXPIRETIME（7.0+）：过期时刻的 Unix 秒</summary>
    public long ExpireTime(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["EXPIRETIME", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>PEXPIRETIME（7.0+）：过期时刻的 Unix 毫秒</summary>
    public long PExpireTime(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["PEXPIRETIME", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>PERSIST：移除过期时间</summary>
    public bool Persist(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["PERSIST", key], key, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>TTL：剩余秒数（-1 无过期，-2 键不存在）</summary>
    public long Ttl(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["TTL", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>TYPE：键的数据类型</summary>
    public RedisValue Type(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["TYPE", key], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>RENAME：重命名（覆盖已有目标键）</summary>
    public bool Rename(string key, string newKey, CancellationToken cancellationToken = default)
    {
        RedisValue result = ExecuteResultSync(["RENAME", key, newKey], key, true, cancellationToken).AsValue();
        return result.ToString().Equals("OK", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>RENAMENX：目标键不存在时才重命名</summary>
    public bool RenameNx(string key, string newKey, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["RENAMENX", key, newKey], key, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>KEYS：按模式列出键（阻塞式，生产慎用；集群下只打到路由节点）</summary>
    public RedisValue[] Keys(string pattern, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["KEYS", pattern], string.Empty, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SCAN：增量遍历当前节点的键空间</summary>
    public (long Cursor, RedisValue[] Items) Scan(long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            QuickRedisClient.BuildScanArgs("SCAN", string.Empty, cursor, match, count),
            string.Empty,
            cancellationToken: cancellationToken
        );
        return QuickRedisClient.ParseScanReply(result);
    }

    /// <summary>RANDOMKEY：随机取一个键</summary>
    public RedisValue RandomKey(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["RANDOMKEY"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>TOUCH：批量刷新访问时长（LFU/LRU 语义）</summary>
    public long Touch(params string[] keys)
    {
        if (keys.Length == 0)
        {
            return 0;
        }

        return ExecuteResultSync(["TOUCH", .. keys], keys[0], false).AsValue().ToInt64();
    }

    /// <summary>COPY（6.2+）：复制键到目标名/目标库</summary>
    public bool Copy(string source, string destination, bool replace = false, CancellationToken cancellationToken = default)
    {
        List<string> args = ["COPY", source, destination];
        if (replace)
        {
            args.Add("REPLACE");
        }

        return ExecuteResultSync([.. args], source, true, cancellationToken).AsValue().ToBoolean();
    }

    /// <summary>DUMP：导出键的二进制序列化表示</summary>
    public RedisValue Dump(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["DUMP", key], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>RESTORE：从 DUMP 载荷重建键</summary>
    public bool Restore(string key, long ttlMilliseconds, RedisValueInput payload, bool replace = false, CancellationToken cancellationToken = default)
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

        return ExecuteInputsSync(key, true, cancellationToken, [.. args]).AsValue().ToBoolean();
    }

    // ---- List --------------------------------------------------------------------------

    /// <summary>LPUSH：左端入列，返回新长度</summary>
    public long LPush(string key, params string[] values) =>
        ExecuteResultSync(["LPUSH", key, .. values], key, true).AsValue().ToInt64();

    /// <summary>RPUSH：右端入列，返回新长度</summary>
    public long RPush(string key, params string[] values) =>
        ExecuteResultSync(["RPUSH", key, .. values], key, true).AsValue().ToInt64();

    /// <summary>LPUSHX：键存在时才左端入列</summary>
    public long LPushX(string key, params string[] values) =>
        ExecuteResultSync(["LPUSHX", key, .. values], key, true).AsValue().ToInt64();

    /// <summary>RPUSHX：键存在时才右端入列</summary>
    public long RPushX(string key, params string[] values) =>
        ExecuteResultSync(["RPUSHX", key, .. values], key, true).AsValue().ToInt64();

    /// <summary>LPOP：左端弹出</summary>
    public RedisValue LPop(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LPOP", key], key, true, cancellationToken).AsValue();

    /// <summary>RPOP：右端弹出</summary>
    public RedisValue RPop(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["RPOP", key], key, true, cancellationToken).AsValue();

    /// <summary>BLPOP：阻塞式左端弹出，超时返回 null</summary>
    public (string Key, RedisValue Value)? BLPop(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingPop("BLPOP", keys, timeoutSeconds, cancellationToken);

    /// <summary>BRPOP：阻塞式右端弹出，超时返回 null</summary>
    public (string Key, RedisValue Value)? BRPop(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingPop("BRPOP", keys, timeoutSeconds, cancellationToken);

    private (string Key, RedisValue Value)? BlockingPop(string command, IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken)
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = ExecuteResultSync(
            [command, .. keyArray, timeoutSeconds.ToString("R", CultureInfo.InvariantCulture)],
            keyArray[0],
            true,
            cancellationToken,
            blocking: true
        );
        if (!result.IsArray)
        {
            return null;
        }

        RedisResult[] parts = result.AsArray();
        return parts.Length >= 2 ? (parts[0].AsValue().ToString(), parts[1].AsValue()) : null;
    }

    /// <summary>LLEN：列表长度</summary>
    public long LLen(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LLEN", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>LRANGE：按下标区间取元素</summary>
    public RedisValue[] LRange(string key, long start, long stop, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            ["LRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)],
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>LINDEX：按下标取元素（支持负下标）</summary>
    public RedisValue LIndex(string key, long index, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LINDEX", key, index.ToString(CultureInfo.InvariantCulture)], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>LREM：按值删除元素，count 控制方向与数量</summary>
    public long LRem(string key, long count, string value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LREM", key, count.ToString(CultureInfo.InvariantCulture), value], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>LSET：按下标覆写元素</summary>
    public bool LSet(string key, long index, string value, CancellationToken cancellationToken = default)
    {
        RedisValue result = ExecuteResultSync(
            ["LSET", key, index.ToString(CultureInfo.InvariantCulture), value],
            key,
            true,
            cancellationToken
        ).AsValue();
        return result.ToString().Equals("OK", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>LTRIM：裁剪到指定区间</summary>
    public bool LTrim(string key, long start, long stop, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["LTRIM", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue().ToBoolean();

    /// <summary>LINSERT：在基准元素前/后插入</summary>
    public long LInsert(string key, bool before, string pivot, string value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LINSERT", key, before ? "BEFORE" : "AFTER", pivot, value], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>LMOVE（6.2+）：在两列表之间原子搬运一个元素</summary>
    public RedisValue LMove(string source, string destination, RedisListSide from, RedisListSide to, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["LMOVE", source, destination, from == RedisListSide.Left ? "LEFT" : "RIGHT", to == RedisListSide.Left ? "LEFT" : "RIGHT"],
            source,
            true,
            cancellationToken
        ).AsValue();

    /// <summary>RPOPLPUSH：右端弹出并左端压入目标列表</summary>
    public RedisValue RPopLPush(string source, string destination, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["RPOPLPUSH", source, destination], source, true, cancellationToken).AsValue();

    /// <summary>LPOS（6.0.6+）：查元素下标</summary>
    public long? LPos(string key, string element, long? rank = null, long? maxLen = null, CancellationToken cancellationToken = default)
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

        RedisValue result = ExecuteResultSync([.. args], key, cancellationToken: cancellationToken).AsValue();
        return result.IsNull ? null : result.ToInt64();
    }

    // ---- Set ---------------------------------------------------------------------------

    /// <summary>SADD：添加成员，返回新增数</summary>
    public long SAdd(string key, params string[] members) =>
        ExecuteResultSync(["SADD", key, .. members], key, true).AsValue().ToInt64();

    /// <summary>SREM：删除成员，返回删除数</summary>
    public long SRem(string key, params string[] members) =>
        ExecuteResultSync(["SREM", key, .. members], key, true).AsValue().ToInt64();

    /// <summary>SMEMBERS：全部成员</summary>
    public RedisValue[] SMembers(string key, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["SMEMBERS", key], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SISMEMBER：成员是否存在</summary>
    public bool SIsMember(string key, string member, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SISMEMBER", key, member], key, cancellationToken: cancellationToken).AsValue().ToBoolean();

    /// <summary>SMISMEMBER（6.2+）：批量判断成员是否存在</summary>
    public bool[] SMIsMember(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["SMISMEMBER", key, .. members], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue().ToBoolean()).ToArray() : [];
    }

    /// <summary>SCARD：成员数</summary>
    public long SCard(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SCARD", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>SPOP：随机弹出成员</summary>
    public RedisValue SPop(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SPOP", key], key, true, cancellationToken).AsValue();

    /// <summary>SRANDMEMBER：随机取成员（不删除）</summary>
    public RedisValue[] SRandMember(string key, int count, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            ["SRANDMEMBER", key, count.ToString(CultureInfo.InvariantCulture)],
            key,
            cancellationToken: cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SUNION：并集</summary>
    public RedisValue[] SUnion(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = ExecuteResultSync(["SUNION", .. keys], keys[0]);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SINTER：交集</summary>
    public RedisValue[] SInter(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = ExecuteResultSync(["SINTER", .. keys], keys[0]);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SDIFF：差集</summary>
    public RedisValue[] SDiff(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = ExecuteResultSync(["SDIFF", .. keys], keys[0]);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>SMOVE：在两集合间原子移动成员</summary>
    public bool SMove(string source, string destination, string member, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SMOVE", source, destination, member], source, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>SUNIONSTORE：并集写入目标键</summary>
    public long SUnionStore(string destination, params string[] keys) =>
        ExecuteResultSync(["SUNIONSTORE", destination, .. keys], destination, true).AsValue().ToInt64();

    /// <summary>SINTERSTORE：交集写入目标键</summary>
    public long SInterStore(string destination, params string[] keys) =>
        ExecuteResultSync(["SINTERSTORE", destination, .. keys], destination, true).AsValue().ToInt64();

    /// <summary>SDIFFSTORE：差集写入目标键</summary>
    public long SDiffStore(string destination, params string[] keys) =>
        ExecuteResultSync(["SDIFFSTORE", destination, .. keys], destination, true).AsValue().ToInt64();

    /// <summary>SINTERCARD（7.0+）：交集基数，可限量</summary>
    public long SInterCard(IEnumerable<string> keys, long? limit = null, CancellationToken cancellationToken = default)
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

        return ExecuteResultSync([.. args], keyArray[0], cancellationToken: cancellationToken).AsValue().ToInt64();
    }

    /// <summary>SSCAN：增量遍历集合成员</summary>
    public (long Cursor, RedisValue[] Items) SScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            QuickRedisClient.BuildScanArgs("SSCAN", key, cursor, match, count),
            key,
            cancellationToken: cancellationToken
        );
        return QuickRedisClient.ParseScanReply(result);
    }

    // ---- Sorted Set ---------------------------------------------------------------------

    /// <summary>ZADD：添加/更新成员分数，返回新增数</summary>
    public long ZAdd(string key, IEnumerable<KeyValuePair<double, string>> members, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "ZADD", key };
        foreach (KeyValuePair<double, string> member in members)
        {
            args.Add(member.Key.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member.Value);
        }

        return args.Count == 2 ? 0 : ExecuteResultSync([.. args], key, true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>ZREM：删除成员，返回删除数</summary>
    public long ZRem(string key, params string[] members) =>
        ExecuteResultSync(["ZREM", key, .. members], key, true).AsValue().ToInt64();

    /// <summary>ZSCORE：取成员分数</summary>
    public RedisValue ZScore(string key, string member, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ZSCORE", key, member], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>ZMSCORE（6.2+）：批量取分数</summary>
    public RedisValue[] ZMScore(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["ZMSCORE", key, .. members], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZCARD：成员数</summary>
    public long ZCard(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ZCARD", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>ZCOUNT：分数区间内成员数</summary>
    public long ZCount(string key, string min, string max, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ZCOUNT", key, min, max], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>ZRANGE：按排名区间取成员</summary>
    public RedisValue[] ZRange(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default)
    {
        string[] args = withScores
            ? ["ZRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture), "WITHSCORES"]
            : ["ZRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)];
        RedisResult result = ExecuteResultSync(args, key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZREVRANGE：按排名区间反向取成员</summary>
    public RedisValue[] ZRevRange(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default)
    {
        string[] args = withScores
            ? ["ZREVRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture), "WITHSCORES"]
            : ["ZREVRANGE", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)];
        RedisResult result = ExecuteResultSync(args, key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZRANGEBYSCORE：按分数区间取成员</summary>
    public RedisValue[] ZRangeByScore(string key, string min, string max, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZRangeByScoreCore("ZRANGEBYSCORE", key, min, max, withScores, offset, count, cancellationToken);

    /// <summary>ZREVRANGEBYSCORE：按分数区间反向取成员</summary>
    public RedisValue[] ZRevRangeByScore(string key, string max, string min, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZRangeByScoreCore("ZREVRANGEBYSCORE", key, max, min, withScores, offset, count, cancellationToken);

    private RedisValue[] ZRangeByScoreCore(string command, string key, string min, string max, bool withScores, long? offset, long? count, CancellationToken cancellationToken)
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

        RedisResult result = ExecuteResultSync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZRANK：成员排名（0 起）；成员不存在返回 null。</summary>
    public long? ZRank(string key, string member, CancellationToken cancellationToken = default)
    {
        RedisValue result = ExecuteResultSync(["ZRANK", key, member], key, cancellationToken: cancellationToken).AsValue();
        return result.IsNull ? null : result.ToInt64();
    }

    /// <summary>ZREVRANK：成员反向排名，不存在返回 null</summary>
    public long? ZRevRank(string key, string member, CancellationToken cancellationToken = default)
    {
        RedisValue result = ExecuteResultSync(["ZREVRANK", key, member], key, cancellationToken: cancellationToken).AsValue();
        return result.IsNull ? null : result.ToInt64();
    }

    /// <summary>ZINCRBY：累加成员分数并返回新分数</summary>
    public RedisValue ZIncrBy(string key, double increment, string member, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["ZINCRBY", key, increment.ToString("R", CultureInfo.InvariantCulture), member],
            key,
            true,
            cancellationToken
        ).AsValue();

    /// <summary>ZPOPMIN：弹出最小成员</summary>
    public RedisValue[] ZPopMin(string key, int count = 1, CancellationToken cancellationToken = default) =>
        ZPopCore("ZPOPMIN", key, count, cancellationToken);

    /// <summary>ZPOPMAX：弹出最大成员</summary>
    public RedisValue[] ZPopMax(string key, int count = 1, CancellationToken cancellationToken = default) =>
        ZPopCore("ZPOPMAX", key, count, cancellationToken);

    private RedisValue[] ZPopCore(string command, string key, int count, CancellationToken cancellationToken)
    {
        RedisResult result = ExecuteResultSync(
            [command, key, count.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        );
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZRANDMEMBER（6.2+）：随机取成员</summary>
    public RedisValue[] ZRandMember(string key, int count, bool withScores = false, CancellationToken cancellationToken = default)
    {
        List<string> args = ["ZRANDMEMBER", key, count.ToString(CultureInfo.InvariantCulture)];
        if (withScores)
        {
            args.Add("WITHSCORES");
        }

        RedisResult result = ExecuteResultSync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>ZREMRANGEBYSCORE：按分数区间删除</summary>
    public long ZRemRangeByScore(string key, string min, string max, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ZREMRANGEBYSCORE", key, min, max], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>ZREMRANGEBYRANK：按排名区间删除</summary>
    public long ZRemRangeByRank(string key, long start, long stop, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["ZREMRANGEBYRANK", key, start.ToString(CultureInfo.InvariantCulture), stop.ToString(CultureInfo.InvariantCulture)],
            key,
            true,
            cancellationToken
        ).AsValue().ToInt64();

    /// <summary>ZUNIONSTORE：并集写入目标键</summary>
    public long ZUnionStore(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default) =>
        ZStore("ZUNIONSTORE", destination, keys, weights, aggregate, cancellationToken);

    /// <summary>ZINTERSTORE：交集写入目标键</summary>
    public long ZInterStore(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default) =>
        ZStore("ZINTERSTORE", destination, keys, weights, aggregate, cancellationToken);

    private long ZStore(string command, string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights, string? aggregate, CancellationToken cancellationToken)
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

        return ExecuteResultSync([.. args], destination, true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>ZSCAN：增量遍历排序集成员</summary>
    public (long Cursor, RedisValue[] Items) ZScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            QuickRedisClient.BuildScanArgs("ZSCAN", key, cursor, match, count),
            key,
            cancellationToken: cancellationToken
        );
        return QuickRedisClient.ParseScanReply(result);
    }

    // ---- List / Set 补充 ------------------------------------------------------------------

    /// <summary>LPOP 带 count（Redis 6.2+）。</summary>
    public RedisValue[] LPop(string key, int count, CancellationToken cancellationToken = default) =>
        PopMany("LPOP", key, count, cancellationToken);

    /// <summary>RPOP 带 count（Redis 6.2+）。</summary>
    public RedisValue[] RPop(string key, int count, CancellationToken cancellationToken = default) =>
        PopMany("RPOP", key, count, cancellationToken);

    /// <summary>SPOP 带 count。</summary>
    public RedisValue[] SPop(string key, int count, CancellationToken cancellationToken = default) =>
        PopMany("SPOP", key, count, cancellationToken);

    /// <summary>LPOS COUNT（Redis 6.0.6+）：返回最多 count 个匹配下标。</summary>
    public long[] LPosCount(string key, string element, int count, long? rank = null, long? maxLen = null, CancellationToken cancellationToken = default)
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

        RedisResult result = ExecuteResultSync([.. args], key, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue().ToInt64()).ToArray() : [];
    }

    /// <summary>BLMOVE（Redis 6.2+）：阻塞版 LMOVE，超时返回 nil。</summary>
    public RedisValue BLMove(string source, string destination, RedisListSide from, RedisListSide to, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            [
                "BLMOVE", source, destination,
                from == RedisListSide.Left ? "LEFT" : "RIGHT",
                to == RedisListSide.Left ? "LEFT" : "RIGHT",
                timeoutSeconds.ToString("R", CultureInfo.InvariantCulture),
            ],
            source,
            true,
            cancellationToken,
            blocking: true).AsValue();

    /// <summary>LMPOP（Redis 7.0+）：从第一个非空列表弹出 count 个元素。</summary>
    public (string Key, RedisValue[] Values)? LMPop(IEnumerable<string> keys, RedisListSide side, int count = 1, CancellationToken cancellationToken = default) =>
        MultiPop("LMPOP", null, keys, side == RedisListSide.Left ? "LEFT" : "RIGHT", count, cancellationToken);

    /// <summary>BLMPOP（Redis 7.0+）：阻塞版 LMPOP。</summary>
    public (string Key, RedisValue[] Values)? BLMPop(double timeoutSeconds, IEnumerable<string> keys, RedisListSide side, int count = 1, CancellationToken cancellationToken = default) =>
        MultiPop("BLMPOP", timeoutSeconds, keys, side == RedisListSide.Left ? "LEFT" : "RIGHT", count, cancellationToken);

    /// <summary>ZMPOP（Redis 7.0+）：从第一个非空排序集弹出 count 个成员。</summary>
    public (string Key, (string Member, double Score)[] Items)? ZMPop(IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default) =>
        ZMultiPop("ZMPOP", null, keys, min, count, cancellationToken);

    private RedisValue[] PopMany(string command, string key, int count, CancellationToken cancellationToken)
    {
        if (count <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(count), "count 必须为正");
        }

        RedisResult result = ExecuteResultSync([command, key, count.ToString(CultureInfo.InvariantCulture)], key, true, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    private (string Key, RedisValue[] Values)? MultiPop(string command, double? timeoutSeconds, IEnumerable<string> keys, string side, int count, CancellationToken cancellationToken)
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

        RedisResult result = ExecuteResultSync([command, .. args], keyArray[0], true, cancellationToken, blocking: timeoutSeconds.HasValue);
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

    private (string Key, (string Member, double Score)[] Items)? ZMultiPop(string command, double? timeoutSeconds, IEnumerable<string> keys, bool min, int count, CancellationToken cancellationToken)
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

        RedisResult result = ExecuteResultSync([command, .. args], keyArray[0], true, cancellationToken, blocking: timeoutSeconds.HasValue);
        if (!result.IsArray)
        {
            return null;
        }

        RedisResult[] parts = result.AsArray();
        if (parts.Length < 2 || !parts[1].IsArray)
        {
            return null;
        }

        RedisResult[] pairs = parts[1].AsArray();
        var items = new (string Member, double Score)[pairs.Length];
        for (int i = 0; i < pairs.Length; i++)
        {
            RedisResult[] pair = pairs[i].AsArray();
            items[i] = (pair[0].AsValue().ToString(), double.Parse(pair[1].AsValue().ToString(), CultureInfo.InvariantCulture));
        }

        return (parts[0].AsValue().ToString(), items);
    }

    // ---- Sorted Set 补充 ------------------------------------------------------------------

    /// <summary>带修饰符的 ZADD（NX/XX/GT/LT/CH）；GT/LT 需 Redis 6.2+。</summary>
    public long ZAdd(string key, IEnumerable<KeyValuePair<double, string>> members, ZAddFlags flags, CancellationToken cancellationToken = default)
    {
        if ((flags & ZAddFlags.Increment) != 0)
        {
            throw new ArgumentException("INCR 请用 ZAddIncr（返回值是分数而非计数）", nameof(flags));
        }

        var args = new List<string> { "ZADD", key };
        AppendZAddFlagsSync(args, flags);
        int header = args.Count;
        foreach (KeyValuePair<double, string> member in members)
        {
            args.Add(member.Key.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member.Value);
        }

        return args.Count == header ? 0 : ExecuteResultSync([.. args], key, true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>ZADD INCR：累加单个成员分数；NX/XX 条件不满足时返回 nil。</summary>
    public RedisValue ZAddIncr(string key, double increment, string member, ZAddFlags flags = ZAddFlags.None, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "ZADD", key };
        AppendZAddFlagsSync(args, flags | ZAddFlags.Increment);
        args.Add(increment.ToString("R", CultureInfo.InvariantCulture));
        args.Add(member);
        return ExecuteResultSync([.. args], key, true, cancellationToken).AsValue();
    }

    /// <summary>ZDIFF（Redis 6.2+）。</summary>
    public RedisValue[] ZDiff(IReadOnlyList<string> keys, bool withScores = false, CancellationToken cancellationToken = default) =>
        ZReadSetOp("ZDIFF", keys, null, null, withScores, cancellationToken);

    /// <summary>ZUNION（Redis 6.2+）。</summary>
    public RedisValue[] ZUnion(IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, bool withScores = false, CancellationToken cancellationToken = default) =>
        ZReadSetOp("ZUNION", keys, weights, aggregate, withScores, cancellationToken);

    /// <summary>ZINTER（Redis 6.2+）。</summary>
    public RedisValue[] ZInter(IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, bool withScores = false, CancellationToken cancellationToken = default) =>
        ZReadSetOp("ZINTER", keys, weights, aggregate, withScores, cancellationToken);

    /// <summary>ZDIFFSTORE（Redis 6.2+）。</summary>
    public long ZDiffStore(string destination, IReadOnlyList<string> keys, CancellationToken cancellationToken = default)
    {
        if (keys.Count == 0)
        {
            throw new ArgumentException("至少需要一个源 key", nameof(keys));
        }

        return ExecuteResultSync(
            ["ZDIFFSTORE", destination, keys.Count.ToString(CultureInfo.InvariantCulture), .. keys],
            destination,
            true,
            cancellationToken).AsValue().ToInt64();
    }

    /// <summary>ZRANGESTORE（Redis 6.2+）：LIMIT 只在 byScore 时有效且需成对给出。</summary>
    public long ZRangeStore(string destination, string source, string start, string stop, bool byScore = false, bool rev = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default)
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

        return ExecuteResultSync([.. args], destination, true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>ZRANGEBYLEX：字典序区间（要求成员分数相同）。</summary>
    public RedisValue[] ZRangeByLex(string key, string min, string max, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZLexRange("ZRANGEBYLEX", key, min, max, offset, count, cancellationToken);

    /// <summary>ZREVRANGEBYLEX：字典序反向（max 在前）。</summary>
    public RedisValue[] ZRevRangeByLex(string key, string max, string min, long? offset = null, long? count = null, CancellationToken cancellationToken = default) =>
        ZLexRange("ZREVRANGEBYLEX", key, max, min, offset, count, cancellationToken);

    /// <summary>ZLEXCOUNT。</summary>
    public long ZLexCount(string key, string min, string max, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ZLEXCOUNT", key, min, max], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>ZREMRANGEBYLEX。</summary>
    public long ZRemRangeByLex(string key, string min, string max, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ZREMRANGEBYLEX", key, min, max], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>BZPOPMIN：阻塞弹出最小成员，超时返回 null。</summary>
    public (string Key, string Member, double Score)? BZPopMin(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingZPop("BZPOPMIN", keys, timeoutSeconds, cancellationToken);

    /// <summary>BZPOPMAX：阻塞弹出最大成员，超时返回 null。</summary>
    public (string Key, string Member, double Score)? BZPopMax(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default) =>
        BlockingZPop("BZPOPMAX", keys, timeoutSeconds, cancellationToken);

    /// <summary>BZMPOP（Redis 7.0+）：从第一个非空集合阻塞弹出 count 个成员。</summary>
    public (string Key, (string Member, double Score)[] Items)? BZMPOP(double timeoutSeconds, IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default)
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = ExecuteResultSync(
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
            cancellationToken,
            blocking: true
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

        // 每个成员是一个 [member, score] 子数组（非扁平）。
        RedisResult[] pairs = parts[1].AsArray();
        var items = new (string Member, double Score)[pairs.Length];
        for (int i = 0; i < items.Length; i++)
        {
            RedisResult[] pair = pairs[i].AsArray();
            items[i] = (pair[0].AsValue().ToString(), double.Parse(pair[1].AsValue().ToString(), CultureInfo.InvariantCulture));
        }

        return (parts[0].AsValue().ToString(), items);
    }

    private (string Key, string Member, double Score)? BlockingZPop(string command, IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken)
    {
        string[] keyArray = keys.ToArray();
        if (keyArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        RedisResult result = ExecuteResultSync(
            [command, .. keyArray, timeoutSeconds.ToString("R", CultureInfo.InvariantCulture)],
            keyArray[0],
            true,
            cancellationToken,
            blocking: true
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

    private RedisValue[] ZLexRange(string command, string key, string min, string max, long? offset, long? count, CancellationToken cancellationToken)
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

        RedisResult result = ExecuteResultSync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    private RedisValue[] ZReadSetOp(string command, IReadOnlyList<string> keys, IReadOnlyList<double>? weights, string? aggregate, bool withScores, CancellationToken cancellationToken)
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

        RedisResult result = ExecuteResultSync([.. args], keys[0], cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    private static void AppendZAddFlagsSync(List<string> args, ZAddFlags flags)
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

    // ---- Bitmap / HyperLogLog / Geo -------------------------------------------------------

    /// <summary>SETBIT：置指定位，返回旧值</summary>
    public bool SetBit(string key, long offset, bool value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SETBIT", key, offset.ToString(CultureInfo.InvariantCulture), value ? "1" : "0"], key, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>GETBIT：读取指定位</summary>
    public bool GetBit(string key, long offset, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["GETBIT", key, offset.ToString(CultureInfo.InvariantCulture)], key, cancellationToken: cancellationToken).AsValue().ToBoolean();

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
    public long BitCount(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["BITCOUNT", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
    public long BitCount(string key, long start, long end, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["BITCOUNT", key, start.ToString(CultureInfo.InvariantCulture), end.ToString(CultureInfo.InvariantCulture)],
            key,
            cancellationToken: cancellationToken
        ).AsValue().ToInt64();

    /// <summary>BITPOS：查第一个指定位的下标，未找到返回 -1</summary>
    public long BitPos(string key, bool bit, long? start = null, long? end = null, CancellationToken cancellationToken = default)
    {
        if (start.HasValue != end.HasValue)
        {
            throw new ArgumentException("start 与 end 需同时提供");
        }

        List<string> args = ["BITPOS", key, bit ? "1" : "0"];
        if (start.HasValue)
        {
            args.Add(start.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(end!.Value.ToString(CultureInfo.InvariantCulture));
        }

        return ExecuteResultSync([.. args], key, cancellationToken: cancellationToken).AsValue().ToInt64();
    }

    /// <summary>BITOP：AND/OR/XOR/NOT 位运算写入目标键</summary>
    public long BitOp(string operation, string destination, params string[] keys) =>
        ExecuteResultSync(["BITOP", operation, destination, .. keys], destination, true).AsValue().ToInt64();

    /// <summary>PFADD：向 HyperLogLog 添加元素</summary>
    public long PfAdd(string key, params string[] elements) =>
        ExecuteResultSync(["PFADD", key, .. elements], key, true).AsValue().ToInt64();

    /// <summary>PFCOUNT：估算基数</summary>
    public long PfCount(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        return ExecuteResultSync(["PFCOUNT", .. keys], keys[0]).AsValue().ToInt64();
    }

    /// <summary>PFMERGE：合并多个 HyperLogLog</summary>
    public bool PfMerge(string destination, params string[] sources) =>
        ExecuteResultSync(["PFMERGE", destination, .. sources], destination, true).AsValue().ToBoolean();

    /// <summary>GEOADD：添加地理坐标，可带 NX/XX/CH</summary>
    public long GeoAdd(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "GEOADD", key };
        foreach ((double lon, double lat, string member) in positions)
        {
            args.Add(lon.ToString("R", CultureInfo.InvariantCulture));
            args.Add(lat.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member);
        }

        return args.Count == 2 ? 0 : ExecuteResultSync([.. args], key, true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>GEODIST：两点间距离</summary>
    public RedisValue GeoDistance(string key, string member1, string member2, string unit = "km", CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["GEODIST", key, member1, member2, unit], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>GEOPOS：取成员经纬度</summary>
    public (double Longitude, double Latitude)?[] GeoPos(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["GEOPOS", key, .. members], key, cancellationToken: cancellationToken);
        if (!result.IsArray)
        {
            return [];
        }

        return result.AsArray().Select(item =>
        {
            RedisResult[] pair = item.IsArray ? item.AsArray() : [];
            if (pair.Length < 2)
            {
                return ((double, double)?)null;
            }

            double lon = double.Parse(pair[0].AsValue().ToString(), CultureInfo.InvariantCulture);
            double lat = double.Parse(pair[1].AsValue().ToString(), CultureInfo.InvariantCulture);
            return (lon, lat);
        }).ToArray();
    }

    /// <summary>GEOHASH：取成员的 geohash 字符串</summary>
    public RedisValue[] GeoHash(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["GEOHASH", key, .. members], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    // ---- Stream ---------------------------------------------------------------------------

    /// <summary>XADD：追加流条目，返回条目 ID</summary>
    public RedisValue XAdd(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string? id = null,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<RedisValueInput> { "XADD", key, id ?? "*" };
        foreach (KeyValuePair<string, RedisValueInput> entry in entries)
        {
            args.Add(entry.Key);
            args.Add(entry.Value);
        }

        if (args.Count == 3)
        {
            throw new ArgumentException("XADD 至少需要一个 field/value 对", nameof(entries));
        }

        return ExecuteInputsSync(key, true, cancellationToken, [.. args]).AsValue();
    }

    /// <summary>XADD：追加流条目，返回条目 ID</summary>
    public RedisValue XAdd(string key, string field, string value, CancellationToken cancellationToken = default) =>
        XAdd(key, [new KeyValuePair<string, RedisValueInput>(field, value)], null, cancellationToken);

    /// <summary>XLEN：流长度</summary>
    public long XLen(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["XLEN", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>XRANGE：按 ID 区间正序读取条目</summary>
    public RedisResult[] XRange(string key, string start = "-", string end = "+", long? count = null, CancellationToken cancellationToken = default) =>
        XRangeCore("XRANGE", key, start, end, count, cancellationToken);

    /// <summary>XREVRANGE：按 ID 区间反向读取条目</summary>
    public RedisResult[] XRevRange(string key, string end = "+", string start = "-", long? count = null, CancellationToken cancellationToken = default) =>
        XRangeCore("XREVRANGE", key, end, start, count, cancellationToken);

    private RedisResult[] XRangeCore(string command, string key, string start, string end, long? count, CancellationToken cancellationToken)
    {
        List<string> args = [command, key, start, end];
        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        RedisResult result = ExecuteResultSync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XREAD：读取新条目，可阻塞</summary>
    public RedisResult[] XRead(IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, CancellationToken cancellationToken = default) =>
        XReadCore("XREAD", null, null, streams, count, blockMs, false, cancellationToken);

    /// <summary>XREADGROUP：以消费者组身份读取</summary>
    public RedisResult[] XReadGroup(string group, string consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, bool noAck = false, CancellationToken cancellationToken = default) =>
        XReadCore("XREADGROUP", group, consumer, streams, count, blockMs, noAck, cancellationToken);

    private RedisResult[] XReadCore(string command, string? group, string? consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count, long? blockMs, bool noAck, CancellationToken cancellationToken)
    {
        KeyValuePair<string, string>[] streamArray = streams.ToArray();
        if (streamArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个流", nameof(streams));
        }

        List<string> args = [command];
        if (group is not null)
        {
            args.Add("GROUP");
            args.Add(group);
            args.Add(consumer ?? throw new ArgumentNullException(nameof(consumer)));
        }

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (blockMs.HasValue)
        {
            args.Add("BLOCK");
            args.Add(blockMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (noAck)
        {
            args.Add("NOACK");
        }

        args.Add("STREAMS");
        foreach (KeyValuePair<string, string> stream in streamArray)
        {
            args.Add(stream.Key);
        }

        foreach (KeyValuePair<string, string> stream in streamArray)
        {
            args.Add(stream.Value);
        }

        // XREADGROUP 在服务器侧记为 write（会推进组的 PEL），标成读会被路由到副本并报 READONLY。
        RedisResult result = ExecuteResultSync(
            [.. args],
            streamArray[0].Key,
            command == "XREADGROUP",
            cancellationToken,
            blocking: blockMs.HasValue);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XGROUP CREATE：创建消费者组</summary>
    public bool XGroupCreate(string key, string group, string id = "$", bool mkStream = false, CancellationToken cancellationToken = default)
    {
        List<string> args = ["XGROUP", "CREATE", key, group, id];
        if (mkStream)
        {
            args.Add("MKSTREAM");
        }

        return ExecuteResultSync([.. args], key, true, cancellationToken).AsValue().ToBoolean();
    }

    /// <summary>XACK：确认条目，返回确认数</summary>
    public long XAck(string key, string group, params string[] ids) =>
        ExecuteResultSync(["XACK", key, group, .. ids], key, true).AsValue().ToInt64();

    /// <summary>XDEL：删除条目，返回删除数</summary>
    public long XDel(string key, params string[] ids) =>
        ExecuteResultSync(["XDEL", key, .. ids], key, true).AsValue().ToInt64();

    /// <summary>XTRIM：按 MAXLEN/MINID 裁剪流</summary>
    public long XTrim(string key, long maxLen, bool approximate = true, CancellationToken cancellationToken = default)
    {
        List<string> args = ["XTRIM", key, "MAXLEN"];
        if (approximate)
        {
            args.Add("~");
        }

        args.Add(maxLen.ToString(CultureInfo.InvariantCulture));
        return ExecuteResultSync([.. args], key, true, cancellationToken).AsValue().ToInt64();
    }

    // ---- Key / 过期 / OBJECT / MEMORY / SORT 补充 -------------------------------------------

    /// <summary>EXPIRE 带条件（Redis 7.0+）。</summary>
    public bool Expire(string key, TimeSpan expiry, ExpireCondition condition, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            // 与不带条件的 Expire 一致使用毫秒，避免亚秒 TTL 被截断为 0 后立即删键。
            ["PEXPIRE", key, ((long)expiry.TotalMilliseconds).ToString(CultureInfo.InvariantCulture), .. QuickRedisClient.ConditionArgs(condition)],
            key,
            true,
            cancellationToken).AsValue().ToBoolean();

    /// <summary>PEXPIRE（毫秒）带条件（Redis 7.0+）。</summary>
    public bool PExpire(string key, long milliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["PEXPIRE", key, milliseconds.ToString(CultureInfo.InvariantCulture), .. QuickRedisClient.ConditionArgs(condition)],
            key,
            true,
            cancellationToken).AsValue().ToBoolean();

    /// <summary>EXPIREAT 带条件（Redis 7.0+）。</summary>
    public bool ExpireAt(string key, DateTimeOffset when, ExpireCondition condition, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["EXPIREAT", key, when.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture), .. QuickRedisClient.ConditionArgs(condition)],
            key,
            true,
            cancellationToken).AsValue().ToBoolean();

    /// <summary>PEXPIREAT（Unix 毫秒）带条件（Redis 7.0+）。</summary>
    public bool PExpireAt(string key, long unixMilliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["PEXPIREAT", key, unixMilliseconds.ToString(CultureInfo.InvariantCulture), .. QuickRedisClient.ConditionArgs(condition)],
            key,
            true,
            cancellationToken).AsValue().ToBoolean();

    /// <summary>SET 扩展选项：XX / EXAT / PXAT / KEEPTTL。</summary>
    public bool Set(string key, RedisValueInput value, SetOptions options, CancellationToken cancellationToken = default)
    {
        if (options.ExpireAt.HasValue && options.ExpireAtMs.HasValue)
        {
            throw new ArgumentException("EXAT 与 PXAT 不能同时使用", nameof(options));
        }

        if (options.KeepTtl && (options.ExpireAt.HasValue || options.ExpireAtMs.HasValue))
        {
            throw new ArgumentException("KEEPTTL 不能与 EXAT/PXAT 同时使用", nameof(options));
        }

        var args = new List<RedisValueInput> { "SET", key, value };
        if (options.OnlyIfExists)
        {
            args.Add("XX");
        }

        if (options.ExpireAt.HasValue)
        {
            args.Add("EXAT");
            args.Add(options.ExpireAt.Value.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture));
        }
        else if (options.ExpireAtMs.HasValue)
        {
            args.Add("PXAT");
            args.Add(options.ExpireAtMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (options.KeepTtl)
        {
            args.Add("KEEPTTL");
        }

        return ExecuteInputsSync(key, true, cancellationToken, [.. args]).AsValue().ToBoolean();
    }

    /// <summary>SET … GET（Redis 6.2+）：写入并返回旧值。</summary>
    public RedisValue SetGet(string key, RedisValueInput value, TimeSpan? expiry = null, bool onlyIfNotExists = false, bool onlyIfExists = false, CancellationToken cancellationToken = default)
    {
        if (onlyIfNotExists && onlyIfExists)
        {
            throw new ArgumentException("NX 与 XX 不能同时使用", nameof(onlyIfExists));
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

        if (onlyIfExists)
        {
            args.Add("XX");
        }

        args.Add("GET");
        return ExecuteInputsSync(key, true, cancellationToken, [.. args]).AsValue();
    }

    /// <summary>GETEX … EXAT（Unix 秒）。</summary>
    public RedisValue GetEx(string key, DateTimeOffset expireAt, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["GETEX", key, "EXAT", expireAt.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture)], key, true, cancellationToken).AsValue();

    /// <summary>GETEX … PXAT（Unix 毫秒）。</summary>
    public RedisValue GetEx(string key, long expireAtUnixMilliseconds, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["GETEX", key, "PXAT", expireAtUnixMilliseconds.ToString(CultureInfo.InvariantCulture)], key, true, cancellationToken).AsValue();

    /// <summary>COPY 到指定 db。</summary>
    public bool Copy(string source, string destination, int database, bool replace = false, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "COPY", source, destination, "DB", database.ToString(CultureInfo.InvariantCulture) };
        if (replace)
        {
            args.Add("REPLACE");
        }

        return ExecuteResultSync([.. args], source, true, cancellationToken).AsValue().ToBoolean();
    }

    /// <summary>OBJECT ENCODING。</summary>
    public RedisValue ObjectEncoding(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["OBJECT", "ENCODING", key], key, cancellationToken: cancellationToken).AsValue();

    /// <summary>OBJECT IDLETIME。</summary>
    public long ObjectIdleTime(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["OBJECT", "IDLETIME", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>OBJECT REFCOUNT。</summary>
    public long ObjectRefCount(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["OBJECT", "REFCOUNT", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>OBJECT FREQ（需 LFU 策略）。</summary>
    public long ObjectFreq(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["OBJECT", "FREQ", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>MEMORY USAGE：键不存在时返回 null。</summary>
    public long? MemoryUsage(string key, long? samples = null, CancellationToken cancellationToken = default)
    {
        string[] args = samples.HasValue
            ? ["MEMORY", "USAGE", key, "SAMPLES", samples.Value.ToString(CultureInfo.InvariantCulture)]
            : ["MEMORY", "USAGE", key];
        RedisValue value = ExecuteResultSync(args, key, cancellationToken: cancellationToken).AsValue();
        return value.IsNull ? null : value.ToInt64();
    }

    /// <summary>MEMORY DOCTOR。</summary>
    public RedisValue MemoryDoctor(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["MEMORY", "DOCTOR"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>MEMORY STATS。</summary>
    public RedisResult MemoryStats(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["MEMORY", "STATS"], string.Empty, false, cancellationToken);

    /// <summary>SORT：写入目标键请用 SortStore。</summary>
    public RedisValue[] Sort(string key, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            QuickRedisClient.BuildSortArgs("SORT", key, by, get, offset, count, alpha, desc, null),
            key,
            // 与异步面一致：SORT 在服务器侧是 write 命令，标读会在主从/哨兵下打到只读副本
            true,
            cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>SORT … STORE：返回写入元素数。</summary>
    public long SortStore(string key, string destination, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            QuickRedisClient.BuildSortArgs("SORT", key, by, get, offset, count, alpha, desc, destination),
            key,
            true,
            cancellationToken).AsValue().ToInt64();

    /// <summary>PTTL：剩余毫秒（-1 无过期，-2 键不存在）。</summary>
    public long PTtl(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["PTTL", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>SORT_RO（Redis 7.0+）。</summary>
    public RedisValue[] SortRo(string key, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            QuickRedisClient.BuildSortArgs("SORT_RO", key, by, get, offset, count, alpha, desc, null),
            key,
            false,
            cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>LCS（Redis 7.0+）。</summary>
    public RedisValue Lcs(string key1, string key2, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LCS", key1, key2], key1, cancellationToken: cancellationToken).AsValue();

    /// <summary>LCS IDX（Redis 7.0+）。</summary>
    public RedisResult LcsIdx(string key1, string key2, long? minMatchLen = null, bool withMatchLen = false, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "LCS", key1, key2, "IDX" };
        if (minMatchLen.HasValue)
        {
            args.Add("MINMATCHLEN");
            args.Add(minMatchLen.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (withMatchLen)
        {
            args.Add("WITHMATCHLEN");
        }

        return ExecuteResultSync([.. args], key1, false, cancellationToken);
    }

    /// <summary>WAIT：返回已确认副本数（连接作用域，走独占连接并放开 socket 超时）。</summary>
    public long Wait(long numReplicas, TimeSpan timeout, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["WAIT", numReplicas.ToString(CultureInfo.InvariantCulture), ((long)timeout.TotalMilliseconds).ToString(CultureInfo.InvariantCulture)],
            string.Empty,
            true,
            cancellationToken,
            blocking: true).AsValue().ToInt64();

    /// <summary>FLUSHALL。</summary>
    public bool FlushAll(bool async = false, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(async ? ["FLUSHALL", "ASYNC"] : ["FLUSHALL"], string.Empty, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>SWAPDB。</summary>
    public bool SwapDb(int database1, int database2, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["SWAPDB", database1.ToString(CultureInfo.InvariantCulture), database2.ToString(CultureInfo.InvariantCulture)],
            string.Empty,
            true,
            cancellationToken).AsValue().ToBoolean();

    // ---- Geo / BITFIELD 补充 ---------------------------------------------------------------

    /// <summary>GEOADD 带 NX/XX/CH。</summary>
    public long GeoAdd(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, bool nx, bool xx, bool ch = false, CancellationToken cancellationToken = default)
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

        return args.Count == header ? 0 : ExecuteResultSync([.. args], key, true, cancellationToken).AsValue().ToInt64();
    }

    /// <summary>GEOSEARCH（6.2+）：经纬度圆心 + 半径。</summary>
    public GeoSearchResult[] GeoSearch(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        GeoQuery("GEOSEARCH", key, ["FROMLONLAT", GeoFmt(longitude), GeoFmt(latitude), "BYRADIUS", GeoFmt(radius), unit], options, cancellationToken);

    /// <summary>GEOSEARCH（6.2+）：成员圆心 + 半径。</summary>
    public GeoSearchResult[] GeoSearchFromMember(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        GeoQuery("GEOSEARCH", key, ["FROMMEMBER", member, "BYRADIUS", GeoFmt(radius), unit], options, cancellationToken);

    /// <summary>GEOSEARCH（6.2+）：经纬度中心 + 矩形。</summary>
    public GeoSearchResult[] GeoSearchByBox(string key, double longitude, double latitude, double width, double height, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        GeoQuery("GEOSEARCH", key, ["FROMLONLAT", GeoFmt(longitude), GeoFmt(latitude), "BYBOX", GeoFmt(width), GeoFmt(height), unit], options, cancellationToken);

    /// <summary>GEOSEARCHSTORE（6.2+）：结果写入 destination，返回成员数。</summary>
    public long GeoSearchStore(string destination, string source, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            QuickRedisClient.BuildGeoArgs("GEOSEARCHSTORE", [destination, source, "FROMLONLAT", GeoFmt(longitude), GeoFmt(latitude), "BYRADIUS", GeoFmt(radius), unit], options, false, null),
            destination,
            true,
            cancellationToken).AsValue().ToInt64();

    /// <summary>GEORADIUS（3.2+）。</summary>
    public GeoSearchResult[] GeoRadius(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        GeoQuery("GEORADIUS", key, [GeoFmt(longitude), GeoFmt(latitude), GeoFmt(radius), unit], options, cancellationToken);

    /// <summary>GEORADIUSBYMEMBER。</summary>
    public GeoSearchResult[] GeoRadiusByMember(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        GeoQuery("GEORADIUSBYMEMBER", key, [member, GeoFmt(radius), unit], options, cancellationToken);

    /// <summary>GEORADIUS … STORE：结果写入 destination，返回成员数。</summary>
    public long GeoRadiusStore(string destination, string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            QuickRedisClient.BuildGeoArgs("GEORADIUS", [key, GeoFmt(longitude), GeoFmt(latitude), GeoFmt(radius), unit], options, false, destination),
            key,
            true,
            cancellationToken).AsValue().ToInt64();

    /// <summary>BITFIELD：GET/SET/INCRBY 子操作序列。</summary>
    public RedisValue[] BitField(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(QuickRedisClient.BuildBitFieldArgs("BITFIELD", key, operations), key, true, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>BITFIELD_RO（6.2+）：只允许 GET。</summary>
    public RedisValue[] BitFieldRo(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(QuickRedisClient.BuildBitFieldArgs("BITFIELD_RO", key, operations), key, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>BITCOUNT 带索引单位：bitIndex=true 需 7.0+；false 时省略单位词，低版本同样可用。</summary>
    public long BitCount(string key, long start, long end, bool bitIndex, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            bitIndex
                ? ["BITCOUNT", key, GeoFmt(start), GeoFmt(end), "BIT"]
                : ["BITCOUNT", key, GeoFmt(start), GeoFmt(end)],
            key,
            cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>BITPOS 带索引单位：bitIndex=true 需 7.0+；false 时省略单位词，低版本同样可用。</summary>
    public long BitPos(string key, bool bit, long start, long end, bool bitIndex, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            bitIndex
                ? ["BITPOS", key, bit ? "1" : "0", GeoFmt(start), GeoFmt(end), "BIT"]
                : ["BITPOS", key, bit ? "1" : "0", GeoFmt(start), GeoFmt(end)],
            key,
            cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>GEORADIUS_RO：只读版，可在副本上执行（与异步面成对）。</summary>
    public GeoSearchResult[] GeoRadiusRo(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        GeoQuery("GEORADIUS_RO", key, [GeoFmt(longitude), GeoFmt(latitude), GeoFmt(radius), unit], options, cancellationToken);

    /// <summary>GEORADIUSBYMEMBER_RO：只读版，可在副本上执行。</summary>
    public GeoSearchResult[] GeoRadiusByMemberRo(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default) =>
        GeoQuery("GEORADIUSBYMEMBER_RO", key, [member, GeoFmt(radius), unit], options, cancellationToken);

    private GeoSearchResult[] GeoQuery(string command, string key, string[] shape, GeoSearchOptions? options, CancellationToken cancellationToken)
    {
        RedisResult result = ExecuteResultSync(
            QuickRedisClient.BuildGeoArgs(command, [key, .. shape], options, true, null),
            key,
            // 与异步面一致：GEORADIUS/GEORADIUSBYMEMBER 在服务器侧带 write 标志，
            // 只有 GEOSEARCH（以及 *_RO 变体）才是真读命令，可以落到副本。
            command is "GEORADIUS" or "GEORADIUSBYMEMBER",
            cancellationToken);
        return QuickRedisClient.ParseGeoResults(result, options);
    }

    private static string GeoFmt(double value) => value.ToString("R", CultureInfo.InvariantCulture);

    private static string GeoFmt(long value) => value.ToString(CultureInfo.InvariantCulture);

    // ---- Stream 补充 ----------------------------------------------------------------------

    /// <summary>XADD 带裁剪与 NOMKSTREAM；流不存在且 noMkStream=true 时返回 nil。</summary>
    public RedisValue XAdd(string key, IEnumerable<KeyValuePair<string, RedisValueInput>> entries, string? id, StreamTrimOptions? trim, bool noMkStream = false, CancellationToken cancellationToken = default)
    {
        var args = new List<RedisValueInput> { "XADD", key };
        if (noMkStream)
        {
            args.Add("NOMKSTREAM");
        }

        AppendTrimArgsSync(args, trim);
        args.Add(id ?? "*");
        int header = args.Count;
        foreach (KeyValuePair<string, RedisValueInput> entry in entries)
        {
            args.Add(entry.Key);
            args.Add(entry.Value);
        }

        if (args.Count == header)
        {
            throw new ArgumentException("XADD 至少需要一个 field/value 对", nameof(entries));
        }

        return ExecuteInputsSync(key, true, cancellationToken, [.. args]).AsValue();
    }

    /// <summary>XTRIM 按 MAXLEN/MINID 裁剪（MINID/LIMIT 需 Redis 6.2+）。</summary>
    public long XTrim(string key, StreamTrimOptions trim, CancellationToken cancellationToken = default)
    {
        var args = new List<RedisValueInput> { "XTRIM", key };
        AppendTrimArgsSync(args, trim);
        return ExecuteInputsSync(key, true, cancellationToken, [.. args]).AsValue().ToInt64();
    }

    /// <summary>XPENDING 摘要。</summary>
    public StreamPendingSummary XPending(string key, string group, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["XPENDING", key, group], key, false, cancellationToken);
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        if (parts.Length < 4)
        {
            // 与异步面一致：结构异常必须抛，返回 Count=0 会让调用方误判"没有待确认"。
            throw new RedisException($"XPENDING 摘要回复结构异常（期望 4 段，实际 {parts.Length} 段）");
        }

        var consumers = new List<(string Consumer, long Count)>();
        if (parts[3].IsArray)
        {
            foreach (RedisResult pair in parts[3].AsArray())
            {
                RedisResult[] kv = pair.AsArray();
                if (kv.Length >= 2)
                {
                    consumers.Add((kv[0].AsValue().ToString(), kv[1].AsValue().ToInt64()));
                }
            }
        }

        return new StreamPendingSummary(
            parts[0].AsValue().ToInt64(),
            parts[1].IsArray ? null : parts[1].AsValue().ToNullableString(),
            parts[2].IsArray ? null : parts[2].AsValue().ToNullableString(),
            [.. consumers]
        );
    }

    /// <summary>XPENDING 明细（IDLE 需 Redis 6.2+）。</summary>
    public StreamPendingEntry[] XPending(string key, string group, string start, string end, long count, string? consumer = null, long? idleMs = null, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "XPENDING", key, group };
        if (idleMs.HasValue)
        {
            args.Add("IDLE");
            args.Add(idleMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        args.Add(start);
        args.Add(end);
        args.Add(count.ToString(CultureInfo.InvariantCulture));
        if (!string.IsNullOrEmpty(consumer))
        {
            args.Add(consumer);
        }

        RedisResult result = ExecuteResultSync([.. args], key, false, cancellationToken);
        if (!result.IsArray)
        {
            return [];
        }

        var entries = new List<StreamPendingEntry>();
        foreach (RedisResult item in result.AsArray())
        {
            RedisResult[] parts = item.AsArray();
            if (parts.Length >= 4)
            {
                entries.Add(new StreamPendingEntry(
                    parts[0].AsValue().ToString(),
                    parts[1].AsValue().ToString(),
                    parts[2].AsValue().ToInt64(),
                    parts[3].AsValue().ToInt64()));
            }
        }

        return [.. entries];
    }

    /// <summary>XCLAIM：转交待确认条目；justId=true 时回复元素是 ID 标量。</summary>
    public RedisResult[] XClaim(string key, string group, string consumer, long minIdleMs, IEnumerable<string> ids, long? idleMs = null, long? timeUnixMs = null, long? retryCount = null, bool force = false, bool justId = false, CancellationToken cancellationToken = default)
    {
        string[] idArray = ids.ToArray();
        if (idArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个条目 ID", nameof(ids));
        }

        List<string> args =
        [
            "XCLAIM", key, group, consumer, minIdleMs.ToString(CultureInfo.InvariantCulture), .. idArray,
        ];
        if (idleMs.HasValue)
        {
            args.Add("IDLE");
            args.Add(idleMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (timeUnixMs.HasValue)
        {
            args.Add("TIME");
            args.Add(timeUnixMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (retryCount.HasValue)
        {
            args.Add("RETRYCOUNT");
            args.Add(retryCount.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (force)
        {
            args.Add("FORCE");
        }

        if (justId)
        {
            args.Add("JUSTID");
        }

        RedisResult result = ExecuteResultSync([.. args], key, true, cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XAUTOCLAIM（Redis 6.2+）：返回下一轮游标、条目与已删除 ID（7.0+）。</summary>
    public (string NextCursor, RedisResult[] Entries, string[] DeletedIds) XAutoClaim(string key, string group, string consumer, long minIdleMs, string start = "0-0", long? count = null, bool justId = false, CancellationToken cancellationToken = default)
    {
        var args = new List<string>
        {
            "XAUTOCLAIM", key, group, consumer, minIdleMs.ToString(CultureInfo.InvariantCulture), start,
        };
        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (justId)
        {
            args.Add("JUSTID");
        }

        RedisResult result = ExecuteResultSync([.. args], key, true, cancellationToken);
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        if (parts.Length < 2 || !parts[1].IsArray)
        {
            // 与异步面一致：当成"已扫完"会让消费循环静默丢消息。
            throw new RedisException($"XAUTOCLAIM 回复结构异常（期望至少 2 段且第二段为数组，实际 {parts.Length} 段）");
        }

        string[] deleted = parts.Length >= 3 && parts[2].IsArray
            ? parts[2].AsArray().Select(x => x.AsValue().ToString()).ToArray()
            : [];
        return (parts[0].AsValue().ToString(), parts[1].IsArray ? parts[1].AsArray() : [], deleted);
    }

    /// <summary>XINFO STREAM。</summary>
    public RedisResult XInfoStream(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["XINFO", "STREAM", key], key, false, cancellationToken);

    /// <summary>XINFO GROUPS。</summary>
    public RedisResult[] XInfoGroups(string key, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["XINFO", "GROUPS", key], key, false, cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XINFO CONSUMERS。</summary>
    public RedisResult[] XInfoConsumers(string key, string group, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["XINFO", "CONSUMERS", key, group], key, false, cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XGROUP SETID。</summary>
    public bool XGroupSetId(string key, string group, string id, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["XGROUP", "SETID", key, group, id], key, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>XGROUP CREATECONSUMER。</summary>
    public bool XGroupCreateConsumer(string key, string group, string consumer, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["XGROUP", "CREATECONSUMER", key, group, consumer], key, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>XGROUP DELCONSUMER：返回该消费者被丢弃的待确认条目数。</summary>
    public long XGroupDelConsumer(string key, string group, string consumer, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["XGROUP", "DELCONSUMER", key, group, consumer], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>XGROUP DESTROY。</summary>
    public long XGroupDestroy(string key, string group, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["XGROUP", "DESTROY", key, group], key, true, cancellationToken).AsValue().ToInt64();

    /// <summary>XSETID：重设流的最后 ID。</summary>
    public bool XSetId(string key, string lastId, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["XSETID", key, lastId], key, true, cancellationToken).AsValue().ToBoolean();

    private static void AppendTrimArgsSync(List<RedisValueInput> args, StreamTrimOptions? trim)
    {
        if (trim is null)
        {
            return;
        }

        bool hasMaxLen = trim.MaxLen.HasValue;
        bool hasMinId = trim.MinId is not null;
        if (hasMaxLen == hasMinId)
        {
            throw new ArgumentException("MAXLEN 与 MINID 必须二选一", nameof(trim));
        }

        args.Add(hasMaxLen ? "MAXLEN" : "MINID");
        if (trim.Approximate)
        {
            args.Add("~");
        }

        args.Add(hasMaxLen ? trim.MaxLen!.Value.ToString(CultureInfo.InvariantCulture) : trim.MinId!);
        if (trim.Limit.HasValue)
        {
            if (!trim.Approximate)
            {
                throw new ArgumentException("LIMIT 只在近似裁剪（~）时有效", nameof(trim));
            }

            args.Add("LIMIT");
            args.Add(trim.Limit.Value.ToString(CultureInfo.InvariantCulture));
        }
    }

    // ---- CLUSTER 子命令 / 分片 PubSub --------------------------------------------------------

    /// <summary>CLUSTER SLOTS。</summary>
    public RedisResult ClusterSlots(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLUSTER", "SLOTS"], string.Empty, false, cancellationToken);

    /// <summary>CLUSTER SHARDS（Redis 7.0+）。</summary>
    public RedisResult ClusterShards(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLUSTER", "SHARDS"], string.Empty, false, cancellationToken);

    /// <summary>CLUSTER KEYSLOT：服务器真值槽位。</summary>
    public long ClusterKeySlot(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLUSTER", "KEYSLOT", key], key, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>CLUSTER COUNTKEYSINSLOT：按槽路由到持有该槽的节点。</summary>
    public long ClusterCountKeysInSlot(int slot, CancellationToken cancellationToken = default) =>
        ExecuteBySlotSync(["CLUSTER", "COUNTKEYSINSLOT", slot.ToString(CultureInfo.InvariantCulture)], slot, false, cancellationToken).AsValue().ToInt64();

    /// <summary>CLUSTER GETKEYSINSLOT：按槽路由到持有该槽的节点。</summary>
    public RedisValue[] ClusterGetKeysInSlot(int slot, long count, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteBySlotSync(
            ["CLUSTER", "GETKEYSINSLOT", slot.ToString(CultureInfo.InvariantCulture), count.ToString(CultureInfo.InvariantCulture)],
            slot,
            false,
            cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>CLUSTER REPLICAS。</summary>
    public RedisValue[] ClusterReplicas(string nodeId, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["CLUSTER", "REPLICAS", nodeId], string.Empty, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>CLUSTER MYID。</summary>
    public RedisValue ClusterMyId(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLUSTER", "MYID"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>SPUBLISH（Redis 7.0+）：按 channel 定槽。</summary>
    public long SPublish(string channel, string message, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SPUBLISH", channel, message], channel, true, cancellationToken).AsValue().ToInt64();

    /// <summary>PUBSUB SHARDCHANNELS（Redis 7.0+）。</summary>
    public RedisValue[] PubSubShardChannels(string? pattern = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(
            pattern is null ? ["PUBSUB", "SHARDCHANNELS"] : ["PUBSUB", "SHARDCHANNELS", pattern],
            string.Empty,
            false,
            cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>PUBSUB SHARDNUMSUB（Redis 7.0+）。</summary>
    public RedisResult PubSubShardNumSub(IEnumerable<string> channels, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["PUBSUB", "SHARDNUMSUB", .. channels], string.Empty, false, cancellationToken);

    /// <summary>PUBSUB NUMPAT。</summary>
    public long PubSubNumPat(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["PUBSUB", "NUMPAT"], string.Empty, cancellationToken: cancellationToken).AsValue().ToInt64();

    // ---- SLOWLOG / ACL / CLIENT / COMMAND / LATENCY ------------------------------------------

    /// <summary>SLOWLOG GET。</summary>
    public RedisResult SlowLogGet(long? count = null, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            count.HasValue ? ["SLOWLOG", "GET", count.Value.ToString(CultureInfo.InvariantCulture)] : ["SLOWLOG", "GET"],
            string.Empty,
            false,
            cancellationToken);

    /// <summary>SLOWLOG LEN。</summary>
    public long SlowLogLen(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SLOWLOG", "LEN"], string.Empty, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>SLOWLOG RESET。</summary>
    public bool SlowLogReset(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SLOWLOG", "RESET"], string.Empty, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>ACL WHOAMI（Redis 6.0+）。</summary>
    public RedisValue AclWhoAmI(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ACL", "WHOAMI"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>ACL LIST。</summary>
    public RedisValue[] AclList(CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["ACL", "LIST"], string.Empty, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>ACL GETUSER。</summary>
    public RedisResult AclGetUser(string username, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["ACL", "GETUSER", username], string.Empty, false, cancellationToken);

    /// <summary>ACL CAT。</summary>
    public RedisValue[] AclCat(string? category = null, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(category is null ? ["ACL", "CAT"] : ["ACL", "CAT", category], string.Empty, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : [];
    }

    /// <summary>CLIENT LIST。</summary>
    public RedisValue ClientList(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLIENT", "LIST"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>CLIENT ID。</summary>
    public long ClientId(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLIENT", "ID"], string.Empty, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>CLIENT INFO。</summary>
    public RedisValue ClientInfo(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLIENT", "INFO"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>CLIENT GETREDIR。</summary>
    public long ClientGetRedir(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLIENT", "GETREDIR"], string.Empty, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>CLIENT UNBLOCK。</summary>
    public bool ClientUnblock(long clientId, bool timeout = false, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            ["CLIENT", "UNBLOCK", clientId.ToString(CultureInfo.InvariantCulture), timeout ? "TIMEOUT" : "ERROR"],
            string.Empty,
            true,
            cancellationToken).AsValue().ToBoolean();

    /// <summary>COMMAND COUNT。</summary>
    public long CommandCount(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["COMMAND", "COUNT"], string.Empty, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>COMMAND INFO。</summary>
    public RedisResult CommandInfo(IEnumerable<string> commands, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["COMMAND", "INFO", .. commands.ToArray()], string.Empty, false, cancellationToken);

    /// <summary>LATENCY LATEST。</summary>
    public RedisResult LatencyLatest(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LATENCY", "LATEST"], string.Empty, false, cancellationToken);

    /// <summary>LATENCY HISTORY。</summary>
    public RedisResult LatencyHistory(string eventName, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["LATENCY", "HISTORY", eventName], string.Empty, false, cancellationToken);

    /// <summary>LATENCY RESET。</summary>
    public long LatencyReset(IEnumerable<string>? eventNames = null, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            eventNames is null ? ["LATENCY", "RESET"] : ["LATENCY", "RESET", .. eventNames],
            string.Empty,
            true,
            cancellationToken).AsValue().ToInt64();

    // ---- Script ---------------------------------------------------------------------------

    /// <summary>EVAL：执行 Lua 脚本</summary>
    public RedisValue Eval(string script, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default)
    {
        var cmd = new List<string> { "EVAL", script, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        return ExecuteResultSync([.. cmd], keys.Count > 0 ? keys[0] : string.Empty, true, cancellationToken).AsValue();
    }

    /// <summary>EVAL：执行 Lua 脚本</summary>
    public RedisValue Eval(string script, CancellationToken cancellationToken = default) =>
        Eval(script, [], [], cancellationToken);

    /// <summary>预编码脚本字节的 EVAL（热路径只编码一次）</summary>
    public RedisResult EvalScript(byte[] script, string key, IReadOnlyList<RedisValueInput>? arguments = null, CancellationToken cancellationToken = default) =>
        Eval(script, key, arguments, cancellationToken);

    /// <summary>EVALSHA：按脚本摘要执行</summary>
    public RedisValue EvalSha(string sha1, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default)
    {
        var cmd = new List<string> { "EVALSHA", sha1, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        return ExecuteResultSync([.. cmd], keys.Count > 0 ? keys[0] : string.Empty, true, cancellationToken).AsValue();
    }

    /// <summary>SCRIPT LOAD：把脚本载入服务器缓存，返回 sha1</summary>
    public RedisValue ScriptLoad(string script, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SCRIPT", "LOAD", script], string.Empty, true, cancellationToken).AsValue();

    /// <summary>同步版逐主节点 SCRIPT LOAD（集群下脚本缓存是节点本地状态，只 LOAD 一处会在别的节点报 NOSCRIPT）。</summary>
    public string ScriptLoadAllMasters(string script, CancellationToken cancellationToken = default) =>
        LoadOnAllMasters("SCRIPT", script, replace: false, cancellationToken);

    /// <summary>同步版逐主节点 FUNCTION LOAD，返回库名。</summary>
    public string FunctionLoadAllMasters(string libraryCode, bool replace = false, CancellationToken cancellationToken = default) =>
        LoadOnAllMasters("FUNCTION", libraryCode, replace, cancellationToken);

    /// <summary>
    /// 逐主节点同步执行 SCRIPT LOAD / FUNCTION LOAD：每个节点各占一条独占连接，
    /// 返回值必须在各节点一致（sha1 由内容决定、库名由代码决定），否则说明下发途中被改动。
    /// </summary>
    private string LoadOnAllMasters(string kind, string payload, bool replace, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        ArgumentException.ThrowIfNullOrEmpty(payload);
        string[] command = kind == "SCRIPT"
            ? ["SCRIPT", "LOAD", payload]
            : replace ? ["FUNCTION", "LOAD", "REPLACE", payload] : ["FUNCTION", "LOAD", payload];
        byte[] encoded = RespWriter.Encode(command);
        IReadOnlyList<RedisConnectionPool> masters = Task.Run(
            async () => await _router.ResolveAllMastersAsync(cancellationToken)).GetAwaiter().GetResult();

        string? result = null;
        foreach (RedisConnectionPool pool in masters)
        {
            RedisConnection connection = pool.RentSync(cancellationToken);
            string current;
            try
            {
                current = connection.SendResultSync(encoded, cancellationToken).AsValue().ToString();
            }
            finally
            {
                pool.ReturnSync(connection);
            }

            if (result is null)
            {
                result = current;
            }
            else if (!string.Equals(result, current, kind == "SCRIPT" ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
            {
                throw new RedisException($"节点间 {command[0]} LOAD 返回值不一致：{result} vs {current}");
            }
        }

        return result ?? throw new RedisException("拓扑未发现任何主节点");
    }

    /// <summary>SCRIPT EXISTS：查询脚本是否已在缓存</summary>
    public bool[] ScriptExists(params string[] sha1s)
    {
        RedisResult result = ExecuteResultSync(["SCRIPT", "EXISTS", .. sha1s], string.Empty);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue().ToBoolean()).ToArray() : [];
    }

    /// <summary>SCRIPT FLUSH：清空脚本缓存</summary>
    public bool ScriptFlush(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SCRIPT", "FLUSH"], string.Empty, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>
    /// EVALSHA + NOSCRIPT 自动重载（同步面）：服务器回 NOSCRIPT 时用脚本原文 SCRIPT LOAD 一次再重试。
    /// 只给 sha1 的重载无法重载，故另给带 script 的入口。
    /// </summary>
    public RedisValue EvalSha(
        string sha1,
        string script,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrEmpty(script);
        string routeKey = keys.Count > 0 ? keys[0] : string.Empty;
        var cmd = new List<string> { "EVALSHA", sha1, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        string[] encoded = [.. cmd];
        try
        {
            return ExecuteResultSync(encoded, routeKey, true, cancellationToken).AsValue();
        }
        catch (RedisServerException ex) when (ex.RedisMessage.StartsWith("NOSCRIPT", StringComparison.OrdinalIgnoreCase))
        {
            // 同异步面：直接 EVAL，在回 NOSCRIPT 的那台节点上执行并缓存脚本；
            // SCRIPT LOAD 是节点本地状态，按空键路由会 LOAD 到别的节点，集群下重载必然失效。
            return Eval(script, keys, arguments, cancellationToken);
        }
    }

    /// <summary>FCALL（Redis 7.0+）：按第一个 key 定槽，保留完整回复结构。</summary>
    public RedisResult Fcall(string function, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(FcallCommand("FCALL", function, keys, arguments), keys.Count > 0 ? keys[0] : string.Empty, true, cancellationToken);

    /// <summary>FCALL_RO：只读函数副本。</summary>
    public RedisResult FcallRo(string function, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(FcallCommand("FCALL_RO", function, keys, arguments), keys.Count > 0 ? keys[0] : string.Empty, false, cancellationToken);

    /// <summary>FUNCTION LOAD：载入函数库并返回库名；节点本地状态，集群需逐主节点执行。</summary>
    public RedisValue FunctionLoad(string libraryCode, bool replace = false, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            replace ? ["FUNCTION", "LOAD", "REPLACE", libraryCode] : ["FUNCTION", "LOAD", libraryCode],
            string.Empty,
            true,
            cancellationToken).AsValue();

    /// <summary>FUNCTION DELETE：删除函数库。</summary>
    public bool FunctionDelete(string libraryName, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["FUNCTION", "DELETE", libraryName], string.Empty, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>FUNCTION LIST：嵌套数组，用 AsArray 逐层取。</summary>
    public RedisResult FunctionList(string? libraryName = null, bool withCode = false, CancellationToken cancellationToken = default)
    {
        var cmd = new List<string> { "FUNCTION", "LIST" };
        if (!string.IsNullOrEmpty(libraryName))
        {
            cmd.Add("LIBRARYNAME");
            cmd.Add(libraryName);
        }

        if (withCode)
        {
            cmd.Add("WITHCODE");
        }

        return ExecuteResultSync([.. cmd], string.Empty, false, cancellationToken);
    }

    /// <summary>FUNCTION DUMP：导出函数库二进制载荷。</summary>
    public RedisValue FunctionDump(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["FUNCTION", "DUMP"], string.Empty, false, cancellationToken).AsValue();

    /// <summary>FUNCTION RESTORE：policy 取 FLUSH / APPEND / REPLACE。</summary>
    public bool FunctionRestore(RedisValueInput payload, string? policy = null, CancellationToken cancellationToken = default)
    {
        var cmd = new List<RedisValueInput> { "FUNCTION", "RESTORE", payload };
        if (!string.IsNullOrEmpty(policy))
        {
            cmd.Add(policy);
        }

        return ExecuteInputsSync(string.Empty, true, cancellationToken, [.. cmd]).AsValue().ToBoolean();
    }

    /// <summary>FUNCTION FLUSH：清空函数库。</summary>
    public bool FunctionFlush(bool async = false, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(
            async ? ["FUNCTION", "FLUSH", "ASYNC"] : ["FUNCTION", "FLUSH"],
            string.Empty,
            true,
            cancellationToken).AsValue().ToBoolean();

    /// <summary>FUNCTION STATS：运行中函数与引擎统计。</summary>
    public RedisResult FunctionStats(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["FUNCTION", "STATS"], string.Empty, false, cancellationToken);

    /// <summary>SCRIPT KILL：终止当前只读脚本。</summary>
    public bool ScriptKill(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["SCRIPT", "KILL"], string.Empty, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>带取消令牌的 SCRIPT EXISTS（params 必须是尾参，故 ct 位于其前）。</summary>
    public bool[] ScriptExists(CancellationToken cancellationToken, params string[] sha1s)
    {
        RedisResult result = ExecuteResultSync(["SCRIPT", "EXISTS", .. sha1s], string.Empty, false, cancellationToken);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue().ToBoolean()).ToArray() : [];
    }

    private static string[] FcallCommand(string verb, string function, IReadOnlyList<string> keys, IReadOnlyList<string> arguments)
    {
        var cmd = new List<string> { verb, function, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        return [.. cmd];
    }

    // ---- Server ---------------------------------------------------------------------------

    /// <summary>PING：连通性探测</summary>
    public bool Ping(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["PING"], string.Empty, cancellationToken: cancellationToken).AsValue().ToString()
            .Equals("PONG", StringComparison.OrdinalIgnoreCase);

    /// <summary>INFO：服务器信息（分节返回，节点本地）</summary>
    public RedisValue Info(string section = "server", CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["INFO", section], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>DBSIZE：当前库键数（节点本地）</summary>
    public long DbSize(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["DBSIZE"], string.Empty, cancellationToken: cancellationToken).AsValue().ToInt64();

    /// <summary>FLUSHDB：清空当前库</summary>
    public void FlushDb(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["FLUSHDB"], string.Empty, true, cancellationToken);

    /// <summary>TIME：服务器 Unix 秒 + 微秒</summary>
    public (long Seconds, long Microseconds) Time(CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["TIME"], string.Empty, cancellationToken: cancellationToken);
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        return parts.Length >= 2 ? (parts[0].AsValue().ToInt64(), parts[1].AsValue().ToInt64()) : (0, 0);
    }

    /// <summary>CONFIG GET：读服务器配置项</summary>
    public Dictionary<string, string> ConfigGet(string parameter, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["CONFIG", "GET", parameter], string.Empty, cancellationToken: cancellationToken);
        RedisResult[] fields = result.IsArray ? result.AsArray() : [];
        var dict = new Dictionary<string, string>(fields.Length / 2, StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i + 1 < fields.Length; i += 2)
        {
            dict[fields[i].AsValue().ToString()] = fields[i + 1].AsValue().ToString();
        }

        return dict;
    }

    /// <summary>CONFIG SET：改服务器配置项</summary>
    public bool ConfigSet(string parameter, string value, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CONFIG", "SET", parameter, value], string.Empty, true, cancellationToken).AsValue().ToBoolean();

    /// <summary>CLIENT SETNAME：给本连接命名</summary>
    /// <summary>CLIENT SETNAME：设置池级连接名（当前连接 + 此后每条新建连接），与异步面同义。</summary>
    public bool ClientSetName(string name, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (name.Length > 128 || name.Any(char.IsWhiteSpace) || name.Any(char.IsControl))
        {
            throw new ArgumentException("客户端名不能含空白或控制字符且长度需 ≤128（服务端会拒绝这类名字）", nameof(name));
        }

        // 与异步面同口径：服务端确认接受之后才落地池级覆盖
        bool applied = ExecuteResultSync(["CLIENT", "SETNAME", name], string.Empty, true, cancellationToken).AsValue().ToBoolean();
        if (applied)
        {
            _router.SetClientName(name);
        }

        return applied;
    }

    /// <summary>CLIENT GETNAME：读本连接名</summary>
    public RedisValue ClientGetName(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLIENT", "GETNAME"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>CLUSTER INFO：集群状态（节点本地）</summary>
    public RedisValue ClusterInfo(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLUSTER", "INFO"], string.Empty, cancellationToken: cancellationToken).AsValue();

    /// <summary>CLUSTER NODES：节点表</summary>
    public RedisValue ClusterNodes(CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["CLUSTER", "NODES"], string.Empty, cancellationToken: cancellationToken).AsValue();

    // ---- Pub/Sub ---------------------------------------------------------------------------

    /// <summary>PUBLISH：向频道投递消息，返回收到消息的订阅者数</summary>
    public long Publish(string channel, string message, CancellationToken cancellationToken = default) =>
        ExecuteResultSync(["PUBLISH", channel, message], channel, true, cancellationToken).AsValue().ToInt64();

    /// <summary>PUBSUB CHANNELS：活跃频道（节点本地）</summary>
    public RedisValue[] PubSubChannels(string? pattern = null, CancellationToken cancellationToken = default)
    {
        string[] args = pattern is null ? ["PUBSUB", "CHANNELS"] : ["PUBSUB", "CHANNELS", pattern];
        RedisResult result = ExecuteResultSync(args, string.Empty, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>PUBSUB NUMSUB：频道的订阅者数</summary>
    public RedisValue[] PubSubNumSub(IEnumerable<string> channels, CancellationToken cancellationToken = default)
    {
        RedisResult result = ExecuteResultSync(["PUBSUB", "NUMSUB", .. channels], string.Empty, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    // ---- Transaction / Pipeline -------------------------------------------------------------

    /// <summary>开启事务（独占连接，可选 WATCH）</summary>
    public QuickRedisTransactionSync BeginTransaction(CancellationToken cancellationToken = default) =>
        BeginTransaction([], cancellationToken);

    /// <summary>开启事务（独占连接，可选 WATCH）</summary>
    public QuickRedisTransactionSync BeginTransaction(IEnumerable<string> watchKeys, CancellationToken cancellationToken = default)
    {
        string[] keys = watchKeys.ToArray();
        int slot = keys.Length > 0 ? SlotOf(keys[0]) : 0;
        RedisConnectionPool pool = ResolvePoolSync(true, slot, cancellationToken);
        RedisConnection connection = pool.RentSync(cancellationToken);
        try
        {
            if (keys.Length > 0)
            {
                RedisResult watch = connection.SendResultSync(RespWriter.Encode(["WATCH", .. keys]), cancellationToken);
                if (!watch.AsValue().ToBoolean())
                {
                    throw new RedisException("WATCH 失败");
                }
            }

            connection.SendResultSync(RespWriter.Encode("MULTI"), cancellationToken);
            return new QuickRedisTransactionSync(connection, pool);
        }
        catch
        {
            connection.DisposeSync();
            pool.ReturnSync(connection);
            throw;
        }
    }

    /// <summary>管道：一次写出多条命令并按序读回</summary>
    public RedisResult[] Pipeline(IReadOnlyList<string[]> commands, CancellationToken cancellationToken = default) =>
        PipelineSync(commands, cancellationToken);

    /// <summary>原始命令直通：保留完整回复结构</summary>
    public RedisResult Execute(string key, bool write, params string[] arguments) =>
        ExecuteResultSync(arguments, key, write);

    /// <summary>带取消令牌的重载（params 必须是尾参，故 ct 位于其前）。</summary>
    public RedisResult Execute(string key, bool write, CancellationToken cancellationToken, params string[] arguments) =>
        ExecuteResultSync(arguments, key, write, cancellationToken);

    /// <summary>二进制安全的原始命令直通</summary>
    public RedisResult ExecuteInputs(string key, bool write, params RedisValueInput[] arguments) =>
        ExecuteInputsSync(key, write, CancellationToken.None, arguments);

    /// <summary>带取消令牌的重载（params 必须是尾参，故 ct 位于其前）。</summary>
    public RedisResult ExecuteInputs(string key, bool write, CancellationToken cancellationToken, params RedisValueInput[] arguments) =>
        ExecuteInputsSync(key, write, cancellationToken, arguments);

    private static int SlotOf(string key)
    {
        Span<byte> buffer = stackalloc byte[Encoding.UTF8.GetMaxByteCount(key.Length)];
        int written = Encoding.UTF8.GetBytes(key, buffer);
        return RedisSlot.GetSlot(buffer[..written]);
    }
}

/// <summary>
/// 同步事务：命令入队后一次性执行（独占连接）。未 Exec/Discard 就 Dispose 会自动 DISCARD，
/// 避免 MULTI 状态泄漏回连接池。
/// </summary>
public sealed class QuickRedisTransactionSync : IDisposable
{
    private readonly RedisConnection _connection;
    private readonly RedisConnectionPool _pool;
    private readonly List<byte[]> _commands = [];
    private int _disposed;
    private int _finished;
    private int _execAttempted;

    internal QuickRedisTransactionSync(RedisConnection connection, RedisConnectionPool pool)
    {
        _connection = connection;
        _pool = pool;
    }

    /// <summary>事务已 Exec/Discard 后禁止继续入队或重试执行。</summary>
    private void ThrowIfFinished()
    {
        if (Volatile.Read(ref _finished) != 0)
        {
            throw new InvalidOperationException("事务已结束，不能再入队或执行；请重新开启事务。");
        }

        if (Volatile.Read(ref _execAttempted) != 0)
        {
            throw new InvalidOperationException("事务已执行过，请重新开启事务。");
        }
    }

    /// <summary>把命令入队到已开启的事务</summary>
    public QuickRedisTransactionSync Queue(string[] arguments)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ThrowIfFinished();
        _commands.Add(RespWriter.Encode(arguments));
        return this;
    }

    /// <summary>入队 SET</summary>
    public QuickRedisTransactionSync QueueSet(string key, string value) => Queue(["SET", key, value]);

    /// <summary>入队 INCR</summary>
    public QuickRedisTransactionSync QueueIncr(string key) => Queue(["INCR", key]);

    /// <summary>入队 HSET</summary>
    public QuickRedisTransactionSync QueueHSet(string key, string field, string value) => Queue(["HSET", key, field, value]);

    /// <summary>入队 DEL</summary>
    public QuickRedisTransactionSync QueueDel(params string[] keys) => Queue(["DEL", .. keys]);

    /// <summary>执行事务，返回每个入队命令的结果；被 WATCH 中止时返回 null。</summary>
    public RedisValue[]? Exec(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ThrowIfFinished();
        if (_commands.Count == 0)
        {
            Discard(cancellationToken);
            return [];
        }

        // 原子抢占"已尝试执行"闩锁（判读与置位一步完成，并发双 Exec 只有一个能进）：
        // 失败后允许 Discard/Dispose 清场，但禁止重试 Exec。
        if (Interlocked.CompareExchange(ref _execAttempted, 1, 0) != 0)
        {
            throw new InvalidOperationException("事务已执行过，请重新开启事务。");
        }

        RedisResult[] queued = _connection.SendPipelineResultsSync(_commands, cancellationToken);
        foreach (RedisResult item in queued)
        {
            if (!item.AsValue().ToString().Equals("QUEUED", StringComparison.OrdinalIgnoreCase))
            {
                // 入队失败：清掉 MULTI 状态再抛，连接才能安全归还。
                TryDiscard(cancellationToken);
                throw new RedisException("事务命令入队失败");
            }
        }

        RedisResult result = _connection.SendResultSync(RespWriter.Encode("EXEC"), cancellationToken);
        Volatile.Write(ref _finished, 1);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue()).ToArray() : null;
    }

    /// <summary>DISCARD：放弃事务并归还连接</summary>
    public void Discard(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _finished) != 0)
        {
            throw new InvalidOperationException("事务已结束，不能重复 DISCARD。");
        }

        _connection.SendResultSync(RespWriter.Encode("DISCARD"), cancellationToken);
        Volatile.Write(ref _finished, 1);
    }

    private void TryDiscard(CancellationToken cancellationToken)
    {
        try
        {
            Discard(cancellationToken);
        }
        catch
        {
            _connection.DisposeSync();
        }
    }

    /// <summary>未提交则 DISCARD，随后归还独占连接（同步）</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (Volatile.Read(ref _finished) == 0)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            TryDiscard(cts.Token);
        }

        _pool.ReturnSync(_connection);
    }
}
