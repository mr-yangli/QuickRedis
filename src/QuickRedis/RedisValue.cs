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

    /// <summary>以字节构造值；null 表示 nil</summary>
    public RedisValue(byte[]? bytes) => _bytes = bytes;

    /// <summary>表示"不存在"的实例</summary>
    public static RedisValue Null => default;

    /// <summary>是否为 nil/空</summary>
    public bool IsNull => _bytes is null;

    /// <summary>是否为长度为 0 的空值（区别于 nil）</summary>
    public bool IsEmpty => _bytes is { Length: 0 };

    /// <summary>只读字节视图（nil 返回空 span，不拷贝）</summary>
    public ReadOnlySpan<byte> AsSpan => _bytes ?? NullBytes;

    /// <summary>零副本的字节内存视图，供自定义反序列化器使用。</summary>
    public ReadOnlyMemory<byte> AsMemory => _bytes ?? NullBytes;

    /// <summary>
    /// 字节副本（可安全交给外部改写）。
    /// 必须返回副本：内部可能持有共享的静态字节（OK/PONG/QUEUED），不能让外部改写。
    /// </summary>
    public byte[]? ToArray() => _bytes is null ? null : (byte[])_bytes.Clone();

    /// <summary>按 UTF-8 解码为字符串（nil 解码为空串）</summary>
    public override string ToString() => _bytes is null ? string.Empty : Encoding.UTF8.GetString(_bytes);

    /// <summary>
    /// 按十进制解析为 long；解析失败或含尾随字符返回 0。
    /// 直接从字节解析，避免每次 ToString() 的 UTF-8 字符串分配（热路径）。
    /// </summary>
    public long ToInt64()
    {
        ReadOnlySpan<byte> span = AsSpan;
        // Utf8Parser 只要求前缀可解析（"12abc" 会得到 12），必须消费完整个 span 才算成功。
        return Utf8Parser.TryParse(span, out long value, out int consumed) && consumed == span.Length
            ? value
            : 0;
    }

    /// <summary>按整数/OK/PONG/QUEUED 判定真假</summary>
    public bool ToBoolean() =>
        ToInt64() != 0
        || AsSpan.SequenceEqual("OK"u8)
        || AsSpan.SequenceEqual("PONG"u8)
        || AsSpan.SequenceEqual("QUEUED"u8);

    /// <summary>字符串视图；nil 返回 null</summary>
    public string? ToNullableString() => _bytes is null ? null : Encoding.UTF8.GetString(_bytes);

    /// <summary>字节数组隐式转为值</summary>
    public static implicit operator RedisValue(byte[]? bytes) => new(bytes);

    /// <summary>字符串隐式转为值（UTF-8 编码）</summary>
    public static implicit operator RedisValue(string? value) =>
        new(value is null ? null : Encoding.UTF8.GetBytes(value));

    /// <summary>值隐式转为可空字符串（nil → null）</summary>
    public static implicit operator string?(RedisValue value) => value.ToNullableString();

    /// <summary>值隐式转为 long（解析失败为 0）</summary>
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

    /// <summary>以标量值构造回复节点</summary>
    public RedisResult(RedisValue value)
    {
        _value = value;
        _array = null;
        _isError = false;
    }

    /// <summary>以子节点数组构造回复节点</summary>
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

    /// <summary>该节点是否为错误回复</summary>
    public bool IsError => _isError;

    /// <summary>错误回复的文本；非错误为 null</summary>
    public string? ErrorMessage => _isError ? _value.ToString() : null;

    /// <summary>该节点是否为数组</summary>
    public bool IsArray => _array is not null;

    /// <summary>取标量值（数组节点返回 nil）</summary>
    public RedisValue AsValue() => _value;

    /// <summary>取子节点数组（非数组返回空）</summary>
    public RedisResult[] AsArray() => _array ?? [];

    /// <summary>标量值隐式转为回复节点</summary>
    public static implicit operator RedisResult(RedisValue value) => new(value);
}

/// <summary>
/// RESP 错误：保留 Redis 返回的原始错误文本（如 MOVED / ASK / WRONGTYPE）。
/// </summary>
public class RedisServerException(string message) : Exception(message)
{
    /// <summary>服务器返回的原始错误文本</summary>
    public string RedisMessage { get; } = message;
}

/// <summary>
/// Redis 集群重定向异常，携带目标槽位与端点。
/// </summary>
public sealed class RedisRedirectException(char kind, int slot, string endpoint)
    : RedisServerException($"{kind} {slot} {endpoint}")
{
    /// <summary>重定向类型：M=MOVED，A=ASK</summary>
    public char Kind { get; } = kind;

    /// <summary>目标槽位</summary>
    public int Slot { get; } = slot;

    /// <summary>目标节点 host:port</summary>
    public string Endpoint { get; } = endpoint;
}
