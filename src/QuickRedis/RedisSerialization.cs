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
/// 客户端序列化配置入口。<see cref="QuickRedisClient"/> 实现此接口；
/// 自定义 <see cref="IRedisClient"/> 替身实现它之后也能使用泛型序列化扩展方法。
/// </summary>
public interface IRedisSerializationProvider
{
    RedisSerializeDelegate Serialize { get; }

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
            return Encoding.UTF8.GetBytes(dateTimeOffset.ToString("O", CultureInfo.InvariantCulture));
        }

        if (IsPrimitiveLike(type) && value is IFormattable formattable)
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

        if (type == typeof(string))
        {
            return Encoding.UTF8.GetString(span);
        }

        if (type == typeof(byte[]))
        {
            return payload.ToArray();
        }

        if (type == typeof(bool))
        {
            string booleanText = Encoding.UTF8.GetString(span);
            return booleanText is "1" or "true" or "True" or "TRUE" or "ok" or "OK";
        }

        if (type == typeof(char))
        {
            return span.Length > 0 ? (char)span[0] : '\0';
        }

        if (type == typeof(int))
        {
            return Utf8Parser.TryParse(span, out int value, out _) ? value : 0;
        }

        if (type == typeof(long))
        {
            return Utf8Parser.TryParse(span, out long value, out _) ? value : 0L;
        }

        if (type == typeof(short))
        {
            return Utf8Parser.TryParse(span, out short value, out _) ? value : (short)0;
        }

        if (type == typeof(ushort))
        {
            return Utf8Parser.TryParse(span, out ushort value, out _) ? value : (ushort)0;
        }

        if (type == typeof(byte))
        {
            return Utf8Parser.TryParse(span, out byte value, out _) ? value : (byte)0;
        }

        if (type == typeof(sbyte))
        {
            return Utf8Parser.TryParse(span, out sbyte value, out _) ? value : (sbyte)0;
        }

        if (type == typeof(uint))
        {
            return Utf8Parser.TryParse(span, out uint value, out _) ? value : 0U;
        }

        if (type == typeof(ulong))
        {
            return Utf8Parser.TryParse(span, out ulong value, out _) ? value : 0UL;
        }

        if (type == typeof(float))
        {
            return Utf8Parser.TryParse(span, out float value, out _) ? value : 0F;
        }

        if (type == typeof(double))
        {
            return Utf8Parser.TryParse(span, out double value, out _) ? value : 0D;
        }

        if (type == typeof(decimal))
        {
            return Utf8Parser.TryParse(span, out decimal value, out _) ? value : 0M;
        }

        if (type == typeof(Guid))
        {
            return Utf8Parser.TryParse(span, out Guid value, out _) ? value : Guid.Empty;
        }

        if (type == typeof(DateTimeOffset))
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

        if (type == typeof(DateTime))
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

        if (type == typeof(TimeSpan))
        {
            return TimeSpan.TryParse(Encoding.UTF8.GetString(span), CultureInfo.InvariantCulture, out TimeSpan value)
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
/// 异步面挂在 <see cref="IRedisClient"/>，同步面挂在 <see cref="ISyncRedisClient"/>。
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
        (_, RedisDeserializeDelegate deserialize) = Resolve(client);
        RedisValue value = await client.GetAsync(key, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = deserialize(value.AsMemory, typeof(T));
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
        (RedisSerializeDelegate serialize, _) = Resolve(client);
        return client.SetAsync(key, serialize(value, typeof(T)), expiry, false, false, cancellationToken);
    }

    /// <summary>HGET + 反序列化；字段不存在时返回 default(T)。</summary>
    public static async ValueTask<T?> HGetAsync<T>(
        this IRedisClient client,
        string key,
        string field,
        CancellationToken cancellationToken = default
    )
    {
        (_, RedisDeserializeDelegate deserialize) = Resolve(client);
        RedisValue value = await client.HGetAsync(key, field, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = deserialize(value.AsMemory, typeof(T));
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
        (RedisSerializeDelegate serialize, _) = Resolve(client);
        return client.HSetAsync(key, field, serialize(value, typeof(T)), cancellationToken);
    }

    /// <summary>同步 GET + 反序列化；键不存在时返回 default(T)。</summary>
    public static T? Get<T>(this ISyncRedisClient client, string key, CancellationToken cancellationToken = default)
    {
        (_, RedisDeserializeDelegate deserialize) = Resolve(client);
        RedisValue value = client.Get(key, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = deserialize(value.AsMemory, typeof(T));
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
        (RedisSerializeDelegate serialize, _) = Resolve(client);
        return client.Set(key, serialize(value, typeof(T)), expiry, false, false, cancellationToken);
    }

    /// <summary>同步 HGET + 反序列化；字段不存在时返回 default(T)。</summary>
    public static T? HGet<T>(
        this ISyncRedisClient client,
        string key,
        string field,
        CancellationToken cancellationToken = default
    )
    {
        (_, RedisDeserializeDelegate deserialize) = Resolve(client);
        RedisValue value = client.HGet(key, field, cancellationToken);
        if (value.IsNull)
        {
            return default;
        }

        object? result = deserialize(value.AsMemory, typeof(T));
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
        (RedisSerializeDelegate serialize, _) = Resolve(client);
        return client.HSet(key, field, serialize(value, typeof(T)), cancellationToken);
    }

    private static (RedisSerializeDelegate Serialize, RedisDeserializeDelegate Deserialize) Resolve(object client)
    {
        if (
            client is IRedisSerializationProvider provider
            && provider.Serialize is not null
            && provider.Deserialize is not null
        )
        {
            return (provider.Serialize, provider.Deserialize);
        }

        throw new InvalidOperationException(
            "当前客户端不支持序列化配置：请使用 QuickRedisClient，或让客户端实现 IRedisSerializationProvider 并提供 Serialize / Deserialize。"
        );
    }
}
