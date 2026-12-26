using System.Buffers.Text;
using System.Globalization;
using System.Text;

namespace QuickRedis;

/// <summary>
/// 把对象编码为 Redis 值的字节。由调用方提供实现（System.Text.Json / MessagePack / 自定义），
/// QuickRedis 核心不引入任何序列化依赖，也不使用反射。
/// </summary>
public delegate byte[] RedisSerializeDelegate(object? value, Type type);

/// <summary>
/// 把 Redis 值的字节解码为对象。与 <see cref="RedisSerializeDelegate"/> 配对使用。
/// </summary>
public delegate object? RedisDeserializeDelegate(ReadOnlyMemory<byte> payload, Type type);

/// <summary>
/// 客户端序列化配置入口。<see cref="IRedisClient"/> 与 <see cref="ISyncRedisClient"/> 均继承此接口，
/// 因此所有客户端实现都必须提供 Serialize / Deserialize；自定义替身同样可以直接使用泛型序列化扩展方法。
/// </summary>
public interface IRedisSerializationProvider
{
    /// <summary>对象→字节的序列化委托</summary>
    RedisSerializeDelegate Serialize { get; }

    /// <summary>字节→对象的反序列化委托</summary>
    RedisDeserializeDelegate Deserialize { get; }
}

/// <summary>
/// 默认序列化器：只覆盖无反射的基本类型（string / byte[] / 数值 / bool / Guid / 时间）。
/// 复杂对象需要显式配置 <see cref="RedisOptions.Serialize"/> 与 <see cref="RedisOptions.Deserialize"/>。
/// </summary>
internal static class DefaultRedisSerializer
{
    internal static byte[] Serialize(object? value, Type type)
    {
        if (value is null)
        {
            return [];
        }

        if (value is byte[] bytes)
        {
            return bytes;
        }

        if (value is ReadOnlyMemory<byte> memory)
        {
            return memory.ToArray();
        }

        if (value is string text)
        {
            return Encoding.UTF8.GetBytes(text);
        }

        if (value is bool flag)
        {
            return flag ? TrueBytes : FalseBytes;
        }

        // DateTime/DateTimeOffset 的 IFormattable 默认格式（"G"）不含毫秒与 Kind：
        // 往返会丢失亚秒精度与 UTC 标记，必须用 "O"（round-trip）格式。
        if (value is DateTime dateTime)
        {
            return Encoding.UTF8.GetBytes(dateTime.ToString("O", CultureInfo.InvariantCulture));
        }

        if (value is DateTimeOffset dateTimeOffset)
        {
            return Encoding.UTF8.GetBytes(
                dateTimeOffset.ToString("O", CultureInfo.InvariantCulture)
            );
        }

        // Nullable<T> 拆到底层类型处理：装箱后值本身就是底层类型，只需按有效类型选分支。
        Type effective = Nullable.GetUnderlyingType(type) ?? type;

        // 枚举按其底层整数编解码：IConvertible 是枚举的隐式接口，零反射零依赖。
        // 用整数而不是名字，避免枚举重排/改名时把已存数据变成无效值——需要按名存储请自配委托。
        if (effective.IsEnum && value is IConvertible convertibleEnum)
        {
            return Encoding.UTF8.GetBytes(convertibleEnum.ToInt64(null).ToString(CultureInfo.InvariantCulture));
        }

        if (IsPrimitiveLike(effective) && value is IFormattable formattable)
        {
            return Encoding.UTF8.GetBytes(formattable.ToString(null, CultureInfo.InvariantCulture));
        }

        throw new NotSupportedException(
            $"类型 {type} 未配置序列化器：请设置 RedisOptions.Serialize / Deserialize。"
        );
    }

    internal static object? Deserialize(ReadOnlyMemory<byte> payload, Type type)
    {
        ReadOnlySpan<byte> span = payload.Span;
        Type effective = Nullable.GetUnderlyingType(type) ?? type;

        // Redis 的 SET 无法区分 nil 与空 bulk（SET k "" 存的就是空 bulk），
        // 因此约定空载荷视作"缺失"：null 能原样往返，代价是写入的空调和读回是 null。
        // 需要严格区分空串与缺失的调用方请走非泛型的字节级 API 或自配委托。
        if (span.IsEmpty)
        {
            return null;
        }

        if (effective.IsEnum)
        {
            return Utf8Parser.TryParse(span, out long enumValue, out int consumed) && consumed == span.Length ? Enum.ToObject(effective, enumValue) : null;
        }

        if (effective == typeof(string))
        {
            return Encoding.UTF8.GetString(span);
        }

        if (effective == typeof(byte[]))
        {
            return payload.ToArray();
        }

        if (effective == typeof(bool))
        {
            string booleanText = Encoding.UTF8.GetString(span);
            return booleanText is "1" or "true" or "True" or "TRUE" or "ok" or "OK";
        }

        if (effective == typeof(char))
        {
            return span.Length > 0 ? (char)span[0] : '\0';
        }

        if (effective == typeof(int))
        {
            // 必须整段都是数字：Utf8Parser 默认只看前缀（"12abc" 会被读成 12），残缺数据不该悄悄变成看似合法的值。
            return Utf8Parser.TryParse(span, out int value, out int consumed) && consumed == span.Length ? value : 0;
        }

        if (effective == typeof(long))
        {
            return Utf8Parser.TryParse(span, out long value, out int consumed) && consumed == span.Length ? value : 0L;
        }

        if (effective == typeof(short))
        {
            return Utf8Parser.TryParse(span, out short value, out int consumed) && consumed == span.Length ? value : (short)0;
        }

        if (effective == typeof(ushort))
        {
            return Utf8Parser.TryParse(span, out ushort value, out int consumed) && consumed == span.Length ? value : (ushort)0;
        }

        if (effective == typeof(byte))
        {
            return Utf8Parser.TryParse(span, out byte value, out int consumed) && consumed == span.Length ? value : (byte)0;
        }

        if (effective == typeof(sbyte))
        {
            return Utf8Parser.TryParse(span, out sbyte value, out int consumed) && consumed == span.Length ? value : (sbyte)0;
        }

        if (effective == typeof(uint))
        {
            return Utf8Parser.TryParse(span, out uint value, out int consumed) && consumed == span.Length ? value : 0U;
        }

        if (effective == typeof(ulong))
        {
            return Utf8Parser.TryParse(span, out ulong value, out int consumed) && consumed == span.Length ? value : 0UL;
        }

        if (effective == typeof(float))
        {
            return Utf8Parser.TryParse(span, out float value, out int consumed) && consumed == span.Length ? value : 0F;
        }

        if (effective == typeof(double))
        {
            return Utf8Parser.TryParse(span, out double value, out int consumed) && consumed == span.Length ? value : 0D;
        }

        if (effective == typeof(decimal))
        {
            return Utf8Parser.TryParse(span, out decimal value, out int consumed) && consumed == span.Length ? value : 0M;
        }

        if (effective == typeof(Guid))
        {
            return Utf8Parser.TryParse(span, out Guid value, out int consumed) && consumed == span.Length ? value : Guid.Empty;
        }

        if (effective == typeof(DateTimeOffset))
        {
            return DateTimeOffset.TryParse(
                Encoding.UTF8.GetString(span),
                CultureInfo.InvariantCulture,
                DateTimeStyles.RoundtripKind,
                out DateTimeOffset value
            )
                ? value
                : default;
        }

        if (effective == typeof(DateTime))
        {
            return DateTime.TryParse(
                Encoding.UTF8.GetString(span),
                CultureInfo.InvariantCulture,
                DateTimeStyles.RoundtripKind,
                out DateTime value
            )
                ? value
                : default;
        }

        if (effective == typeof(TimeSpan))
        {
            return TimeSpan.TryParse(
                Encoding.UTF8.GetString(span),
                CultureInfo.InvariantCulture,
                out TimeSpan value
            )
                ? value
                : default;
        }

        throw new NotSupportedException(
            $"类型 {type} 未配置反序列化器：请设置 RedisOptions.Serialize / Deserialize。"
        );
    }

    private static bool IsPrimitiveLike(Type type) =>
        type.IsPrimitive
        || type == typeof(decimal)
        || type == typeof(Guid)
        || type == typeof(DateTime)
        || type == typeof(DateTimeOffset)
        || type == typeof(TimeSpan);

    private static readonly byte[] TrueBytes = "1"u8.ToArray();
    private static readonly byte[] FalseBytes = "0"u8.ToArray();
}

/// <summary>
/// 泛型序列化便利方法：调用方只接触 T，字节转换由配置好的委托完成。
/// 异步面挂在 <see cref="IRedisClient"/>，同步面挂在 <see cref="ISyncRedisClient"/>；
/// 两者都继承 <see cref="IRedisSerializationProvider"/>，无需运行时类型判断。
/// </summary>
public static class RedisSerializationExtensions
{
    /// <summary>GET + 反序列化；键不存在时返回 default(T)。</summary>
    public static async ValueTask<T?> GetAsync<T>(
        this IRedisClient client,
        string key,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue value = await client.GetAsync(key, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = client.Deserialize(value.AsMemory, typeof(T));
        return result is null ? default : (T)result;
    }

    /// <summary>序列化 + SET。</summary>
    public static ValueTask<bool> SetAsync<T>(
        this IRedisClient client,
        string key,
        T value,
        TimeSpan? expiry = null,
        CancellationToken cancellationToken = default
    )
    {
        return client.SetAsync(
            key,
            client.Serialize(value, typeof(T)),
            expiry,
            false,
            false,
            cancellationToken
        );
    }

    /// <summary>HGET + 反序列化；字段不存在时返回 default(T)。</summary>
    public static async ValueTask<T?> HGetAsync<T>(
        this IRedisClient client,
        string key,
        string field,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue value = await client.HGetAsync(key, field, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = client.Deserialize(value.AsMemory, typeof(T));
        return result is null ? default : (T)result;
    }

    /// <summary>序列化 + HSET。</summary>
    public static ValueTask<long> HSetAsync<T>(
        this IRedisClient client,
        string key,
        string field,
        T value,
        CancellationToken cancellationToken = default
    )
    {
        return client.HSetAsync(key, field, client.Serialize(value, typeof(T)), cancellationToken);
    }

    /// <summary>同步 GET + 反序列化；键不存在时返回 default(T)。</summary>
    public static T? Get<T>(
        this ISyncRedisClient client,
        string key,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue value = client.Get(key, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = client.Deserialize(value.AsMemory, typeof(T));
        return result is null ? default : (T)result;
    }

    /// <summary>同步序列化 + SET。</summary>
    public static bool Set<T>(
        this ISyncRedisClient client,
        string key,
        T value,
        TimeSpan? expiry = null,
        CancellationToken cancellationToken = default
    )
    {
        return client.Set(
            key,
            client.Serialize(value, typeof(T)),
            expiry,
            false,
            false,
            cancellationToken
        );
    }

    /// <summary>同步 HGET + 反序列化；字段不存在时返回 default(T)。</summary>
    public static T? HGet<T>(
        this ISyncRedisClient client,
        string key,
        string field,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue value = client.HGet(key, field, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = client.Deserialize(value.AsMemory, typeof(T));
        return result is null ? default : (T)result;
    }

    /// <summary>同步序列化 + HSET。</summary>
    public static long HSet<T>(
        this ISyncRedisClient client,
        string key,
        string field,
        T value,
        CancellationToken cancellationToken = default
    )
    {
        return client.HSet(key, field, client.Serialize(value, typeof(T)), cancellationToken);
    }

    // ---- 更多泛型便利方法：同步与异步成对，覆盖 string / hash 的高频命令 ------------------

    /// <summary>GETSET + 反序列化：返回写入前的值；键原本不存在时返回 default(T)。</summary>
    public static async ValueTask<T?> GetSetAsync<T>(
        this IRedisClient client,
        string key,
        T value,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue old = await client
            .GetSetAsync(key, Encode(client.Serialize, value), cancellationToken)
            .ConfigureAwait(false);
        return Decode<T>(client.Deserialize, old);
    }

    /// <summary>GETDEL + 反序列化：返回被删除键的原值；键不存在时返回 default(T)。</summary>
    public static async ValueTask<T?> GetDelAsync<T>(
        this IRedisClient client,
        string key,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue old = await client.GetDelAsync(key, cancellationToken).ConfigureAwait(false);
        return Decode<T>(client.Deserialize, old);
    }

    /// <summary>批量 MGET + 反序列化：返回与输入键顺序一致的数组，缺失键对应 default(T)。</summary>
    public static async ValueTask<T?[]> MGetAsync<T>(
        this IRedisClient client,
        IEnumerable<string> keys,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue[] values = await client.MGetAsync(keys, cancellationToken).ConfigureAwait(false);
        var result = new T?[values.Length];
        for (int i = 0; i < values.Length; i++)
            result[i] = Decode<T>(client.Deserialize, values[i]);
        return result;
    }

    /// <summary>批量序列化 + MSET。</summary>
    public static ValueTask MSetAsync<T>(
        this IRedisClient client,
        IEnumerable<KeyValuePair<string, T>> items,
        CancellationToken cancellationToken = default
    )
    {
        return client.MSetAsync(EncodeItems(client.Serialize, items), cancellationToken);
    }

    /// <summary>批量序列化 + MSETNX：任一键已存在则整批不写。</summary>
    public static ValueTask<bool> MSetNxAsync<T>(
        this IRedisClient client,
        IEnumerable<KeyValuePair<string, T>> items,
        CancellationToken cancellationToken = default
    )
    {
        return client.MSetNxAsync(EncodeItems(client.Serialize, items), cancellationToken);
    }

    /// <summary>序列化 + SET NX EX（仅在键不存在时写入并带过期秒数）。</summary>
    public static ValueTask<bool> SetNxAsync<T>(
        this IRedisClient client,
        string key,
        T value,
        int expireSeconds,
        CancellationToken cancellationToken = default
    )
    {
        return client.SetNxAsync(
            key,
            Encode(client.Serialize, value),
            expireSeconds,
            cancellationToken
        );
    }

    /// <summary>序列化 + SETEX（带过期时间写入）。</summary>
    public static ValueTask<bool> SetExAsync<T>(
        this IRedisClient client,
        string key,
        T value,
        TimeSpan expiry,
        CancellationToken cancellationToken = default
    )
    {
        return client.SetExAsync(key, Encode(client.Serialize, value), expiry, cancellationToken);
    }

    /// <summary>缓存旁路：命中直接反序列化返回，未命中调用 factory 生成、写入后返回。
    /// 非原子（无 NX 语义），并发下可能有多个调用方同时生成；需要严格单次生成请用分布式锁。</summary>
    public static async ValueTask<T?> GetOrSetAsync<T>(
        this IRedisClient client,
        string key,
        Func<T> factory,
        TimeSpan? expiry = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(factory);
        RedisValue existing = await client.GetAsync(key, cancellationToken).ConfigureAwait(false);
        if (!existing.IsNull)
            return Decode<T>(client.Deserialize, existing);

        T created = factory();
        await client
            .SetAsync(
                key,
                Encode(client.Serialize, created),
                expiry,
                false,
                false,
                cancellationToken
            )
            .ConfigureAwait(false);
        return created;
    }

    /// <summary>序列化 + HSETNX：字段已存在时不覆盖。</summary>
    public static ValueTask<bool> HSetNxAsync<T>(
        this IRedisClient client,
        string key,
        string field,
        T value,
        CancellationToken cancellationToken = default
    )
    {
        return client.HSetNxAsync(key, field, Encode(client.Serialize, value), cancellationToken);
    }

    /// <summary>HMGET + 反序列化：键为字段名，值为反序列化结果（缺失字段为 default(T)）。</summary>
    public static async ValueTask<Dictionary<string, T?>> HMGetAsync<T>(
        this IRedisClient client,
        string key,
        IEnumerable<string> fields,
        CancellationToken cancellationToken = default
    )
    {
        string[] fieldArray = fields.ToArray();
        RedisValue[] values = await client
            .HMGetAsync(key, fieldArray, cancellationToken)
            .ConfigureAwait(false);
        var result = new Dictionary<string, T?>(fieldArray.Length, StringComparer.Ordinal);
        for (int i = 0; i < fieldArray.Length; i++)
            result[fieldArray[i]] = Decode<T>(client.Deserialize, values[i]);
        return result;
    }

    /// <summary>HGETALL + 反序列化：字典键为字段名，值为反序列化结果。</summary>
    public static async ValueTask<Dictionary<string, T?>> HGetAllAsync<T>(
        this IRedisClient client,
        string key,
        CancellationToken cancellationToken = default
    )
    {
        Dictionary<string, RedisValue> all = await client
            .HGetAllAsync(key, cancellationToken)
            .ConfigureAwait(false);
        var result = new Dictionary<string, T?>(all.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, RedisValue> kv in all)
            result[kv.Key] = Decode<T>(client.Deserialize, kv.Value);
        return result;
    }

    /// <summary>序列化 + HSET 批量（整批写入字段）。</summary>
    public static ValueTask HMSetAsync<T>(
        this IRedisClient client,
        string key,
        IReadOnlyDictionary<string, T> fields,
        CancellationToken cancellationToken = default
    )
    {
        var encoded = new Dictionary<string, RedisValueInput>(fields.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, T> kv in fields)
            encoded[kv.Key] = Encode(client.Serialize, kv.Value);
        return client.HMSetAsync(key, encoded, cancellationToken);
    }

    // ---- 同步面（ISyncRedisClient）：与上表一一对应，走真同步 I/O --------------------------

    /// <summary>同步 GETSET + 反序列化：返回写入前的值；键原本不存在时返回 default(T)。</summary>
    public static T? GetSet<T>(
        this ISyncRedisClient client,
        string key,
        T value,
        CancellationToken cancellationToken = default
    )
    {
        return Decode<T>(
            client.Deserialize,
            client.GetSet(key, Encode(client.Serialize, value), cancellationToken)
        );
    }

    /// <summary>同步 GETDEL + 反序列化：返回被删除键的原值；键不存在时返回 default(T)。</summary>
    public static T? GetDel<T>(
        this ISyncRedisClient client,
        string key,
        CancellationToken cancellationToken = default
    )
    {
        return Decode<T>(client.Deserialize, client.GetDel(key, cancellationToken));
    }

    /// <summary>同步 MGET + 反序列化：返回与输入键顺序一致的数组，缺失键对应 default(T)。</summary>
    public static T?[] MGet<T>(
        this ISyncRedisClient client,
        IEnumerable<string> keys,
        CancellationToken cancellationToken = default
    )
    {
        RedisValue[] values = client.MGet(keys, cancellationToken);
        var result = new T?[values.Length];
        for (int i = 0; i < values.Length; i++)
            result[i] = Decode<T>(client.Deserialize, values[i]);
        return result;
    }

    /// <summary>同步批量序列化 + MSET。</summary>
    public static void MSet<T>(
        this ISyncRedisClient client,
        IEnumerable<KeyValuePair<string, T>> items,
        CancellationToken cancellationToken = default
    )
    {
        client.MSet(EncodeItems(client.Serialize, items), cancellationToken);
    }

    /// <summary>同步批量序列化 + MSETNX：任一键已存在则整批不写。</summary>
    public static bool MSetNx<T>(
        this ISyncRedisClient client,
        IEnumerable<KeyValuePair<string, T>> items,
        CancellationToken cancellationToken = default
    )
    {
        return client.MSetNx(EncodeItems(client.Serialize, items), cancellationToken);
    }

    /// <summary>同步序列化 + SET NX EX。</summary>
    public static bool SetNx<T>(
        this ISyncRedisClient client,
        string key,
        T value,
        int expireSeconds,
        CancellationToken cancellationToken = default
    )
    {
        return client.SetNx(key, Encode(client.Serialize, value), expireSeconds, cancellationToken);
    }

    /// <summary>同步序列化 + SETEX。</summary>
    public static bool SetEx<T>(
        this ISyncRedisClient client,
        string key,
        T value,
        TimeSpan expiry,
        CancellationToken cancellationToken = default
    )
    {
        return client.SetEx(key, Encode(client.Serialize, value), expiry, cancellationToken);
    }

    /// <summary>同步缓存旁路：命中直接返回，未命中调用 factory 生成、写入后返回（非原子）。</summary>
    public static T? GetOrSet<T>(
        this ISyncRedisClient client,
        string key,
        Func<T> factory,
        TimeSpan? expiry = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(factory);
        RedisValue existing = client.Get(key, cancellationToken);
        if (!existing.IsNull)
            return Decode<T>(client.Deserialize, existing);

        T created = factory();
        client.Set(key, Encode(client.Serialize, created), expiry, false, false, cancellationToken);
        return created;
    }

    /// <summary>同步序列化 + HSETNX：字段已存在时不覆盖。</summary>
    public static bool HSetNx<T>(
        this ISyncRedisClient client,
        string key,
        string field,
        T value,
        CancellationToken cancellationToken = default
    )
    {
        return client.HSetNx(key, field, Encode(client.Serialize, value), cancellationToken);
    }

    /// <summary>同步 HMGET + 反序列化。</summary>
    public static Dictionary<string, T?> HMGet<T>(
        this ISyncRedisClient client,
        string key,
        IEnumerable<string> fields,
        CancellationToken cancellationToken = default
    )
    {
        string[] fieldArray = fields.ToArray();
        RedisValue[] values = client.HMGet(key, fieldArray, cancellationToken);
        var result = new Dictionary<string, T?>(fieldArray.Length, StringComparer.Ordinal);
        for (int i = 0; i < fieldArray.Length; i++)
            result[fieldArray[i]] = Decode<T>(client.Deserialize, values[i]);
        return result;
    }

    /// <summary>同步 HGETALL + 反序列化。</summary>
    public static Dictionary<string, T?> HGetAll<T>(
        this ISyncRedisClient client,
        string key,
        CancellationToken cancellationToken = default
    )
    {
        Dictionary<string, RedisValue> all = client.HGetAll(key, cancellationToken);
        var result = new Dictionary<string, T?>(all.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, RedisValue> kv in all)
            result[kv.Key] = Decode<T>(client.Deserialize, kv.Value);
        return result;
    }

    /// <summary>同步序列化 + HSET 批量。</summary>
    public static void HMSet<T>(
        this ISyncRedisClient client,
        string key,
        IReadOnlyDictionary<string, T> fields,
        CancellationToken cancellationToken = default
    )
    {
        var encoded = new Dictionary<string, RedisValueInput>(fields.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, T> kv in fields)
            encoded[kv.Key] = Encode(client.Serialize, kv.Value);
        client.HMSet(key, encoded, cancellationToken);
    }

    private static byte[] Encode<T>(RedisSerializeDelegate serialize, T value) =>
        serialize(value, typeof(T));

    private static T? Decode<T>(RedisDeserializeDelegate deserialize, RedisValue value)
    {
        if (value.IsNull)
            return default;
        object? result = deserialize(value.AsMemory, typeof(T));
        return result is null ? default : (T)result;
    }

    private static List<KeyValuePair<string, RedisValueInput>> EncodeItems<T>(
        RedisSerializeDelegate serialize,
        IEnumerable<KeyValuePair<string, T>> items
    )
    {
        var encoded = new List<KeyValuePair<string, RedisValueInput>>();
        foreach (KeyValuePair<string, T> kv in items)
            encoded.Add(
                new KeyValuePair<string, RedisValueInput>(kv.Key, Encode(serialize, kv.Value))
            );
        return encoded;
    }
}
