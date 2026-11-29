using System.Buffers;
using System.Buffers.Text;
using System.Text;

namespace QuickRedis;

/// <summary>
/// Redis 返回值：以字节为本，避免任何反射式序列化；字符串/整数按需解析。
/// </summary>
public readonly struct RedisValue
{
    private static readonly byte[] NullBytes = [];

    private readonly byte[]? _bytes;

    public RedisValue(byte[]? bytes) => _bytes = bytes;

    public static RedisValue Null => default;

    public bool IsNull => _bytes is null;

    public bool IsEmpty => _bytes is { Length: 0 };

    public ReadOnlySpan<byte> AsSpan => _bytes ?? NullBytes;

    /// <summary>零副本的字节内存视图，供自定义反序列化器使用。</summary>
    public ReadOnlyMemory<byte> AsMemory => _bytes ?? NullBytes;

    // 返回副本：内部可能持有共享的静态字节（OK/PONG/QUEUED），不能让外部改写。
    public byte[]? ToArray() => _bytes is null ? null : (byte[])_bytes.Clone();

    public override string ToString() => _bytes is null ? string.Empty : Encoding.UTF8.GetString(_bytes);

    // 直接从字节解析，避免每次 ToString() 的 UTF-8 字符串分配（热路径）。
    public long ToInt64() =>
        Utf8Parser.TryParse(AsSpan, out long value, out _) ? value : 0;

    public bool ToBoolean() =>
        ToInt64() != 0
        || AsSpan.SequenceEqual("OK"u8)
        || AsSpan.SequenceEqual("PONG"u8)
        || AsSpan.SequenceEqual("QUEUED"u8);

    public string? ToNullableString() => _bytes is null ? null : Encoding.UTF8.GetString(_bytes);

    public static implicit operator RedisValue(byte[]? bytes) => new(bytes);

    public static implicit operator RedisValue(string? value) =>
        new(value is null ? null : Encoding.UTF8.GetBytes(value));

    public static implicit operator string?(RedisValue value) => value.ToNullableString();

    public static implicit operator long(RedisValue value) => value.ToInt64();
}

/// <summary>
/// RESP 回复：标量或嵌套数组，AOT 友好的纯数据容器。
/// 顶层错误以错误节点表示（<see cref="IsError"/>），由调用层决定抛异常还是继续读流。
/// </summary>
public readonly struct RedisResult
{
    private readonly RedisValue _value;
    private readonly RedisResult[]? _array;
    private readonly bool _isError;

    public RedisResult(RedisValue value)
    {
        _value = value;
        _array = null;
        _isError = false;
    }

    public RedisResult(RedisResult[] array)
    {
        _value = RedisValue.Null;
        _array = array;
        _isError = false;
    }

    private RedisResult(RedisValue value, bool isError)
    {
        _value = value;
        _array = null;
        _isError = isError;
    }

    /// <summary>
    /// 错误回复节点：文本保留在 <see cref="RedisValue"/> 中。
    /// </summary>
    public static RedisResult Error(string message) =>
        new(new RedisValue(Encoding.UTF8.GetBytes(message)), true);

    public bool IsError => _isError;

    public string? ErrorMessage => _isError ? _value.ToString() : null;

    public bool IsArray => _array is not null;

    public RedisValue AsValue() => _value;

    public RedisResult[] AsArray() => _array ?? [];

    public static implicit operator RedisResult(RedisValue value) => new(value);
}

/// <summary>
/// RESP 错误：保留 Redis 返回的原始错误文本（如 MOVED / ASK / WRONGTYPE）。
/// </summary>
public class RedisServerException(string message) : Exception(message)
{
    public string RedisMessage { get; } = message;
}

/// <summary>
/// Redis 集群重定向异常，携带目标槽位与端点。
/// </summary>
public sealed class RedisRedirectException(char kind, int slot, string endpoint)
    : RedisServerException($"{kind} {slot} {endpoint}")
{
    public char Kind { get; } = kind;

    public int Slot { get; } = slot;

    public string Endpoint { get; } = endpoint;
}
