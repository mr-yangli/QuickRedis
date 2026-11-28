using System.Buffers;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

/// <summary>
/// Redis 命令输入值：string / char 内存 / byte 内存的联合类型，隐式转换，零反射、AOT 友好。
/// </summary>
public readonly struct RedisValueInput : IEquatable<RedisValueInput>
{
    public static readonly RedisValueInput Empty = default;

    private readonly string? _rawString;
    private readonly ReadOnlyMemory<char>? _memoryChar;
    private readonly ReadOnlyMemory<byte>? _memoryByte;

    public string? RawString => _rawString;

    public ReadOnlyMemory<char>? MemoryChar => _memoryChar;

    public ReadOnlyMemory<byte>? MemoryByte => _memoryByte;

    public bool HasValue =>
        _rawString is not null || _memoryChar.HasValue || _memoryByte.HasValue;

    public bool IsNullOrEmpty =>
        !HasValue
        || (_rawString is not null && _rawString.Length == 0)
        || (_memoryChar.HasValue && _memoryChar.Value.Length == 0)
        || (_memoryByte.HasValue && _memoryByte.Value.Length == 0);

    public RedisValueInput(string value) => _rawString = value ?? throw new ArgumentNullException(nameof(value));

    public RedisValueInput(byte[] value) => _memoryByte = (value ?? throw new ArgumentNullException(nameof(value))).AsMemory();

    public RedisValueInput(ReadOnlyMemory<char> value) => _memoryChar = value;

    public RedisValueInput(ReadOnlyMemory<byte> value) => _memoryByte = value;

    public RedisValueInput(ReadOnlySpan<char> value) => _memoryChar = value.ToArray();

    public RedisValueInput(ReadOnlySpan<byte> value) => _memoryByte = value.ToArray();

    public RedisValueInput(ArraySegment<char> value) => _memoryChar = new ReadOnlyMemory<char>(value.Array, value.Offset, value.Count);

    public RedisValueInput(ArraySegment<byte> value) => _memoryByte = new ReadOnlyMemory<byte>(value.Array, value.Offset, value.Count);

    public static implicit operator RedisValueInput(string value) => new(value);

    public static implicit operator RedisValueInput(byte[]? value) =>
        value is null ? Empty : new RedisValueInput(value);

    public static implicit operator RedisValueInput(ReadOnlyMemory<char> value) => new(value);

    public static implicit operator RedisValueInput(Memory<char> value) => new(value);

    public static implicit operator RedisValueInput(ReadOnlyMemory<byte> value) => new(value);

    public static implicit operator RedisValueInput(Memory<byte> value) => new(value);

    public static implicit operator RedisValueInput(ReadOnlySpan<char> value) => new(value);

    public static implicit operator RedisValueInput(ReadOnlySpan<byte> value) => new(value);

    public static implicit operator RedisValueInput(ArraySegment<char> value) => new(value);

    public static implicit operator RedisValueInput(ArraySegment<byte> value) => new(value);

    /// <summary>负载的 UTF-8/原始字节数（不含 bulk 头尾）。</summary>
    internal int PayloadByteCount()
    {
        if (_rawString is not null)
        {
            return Encoding.UTF8.GetByteCount(_rawString);
        }

        if (_memoryChar.HasValue)
        {
            return Encoding.UTF8.GetByteCount(_memoryChar.Value.Span);
        }

        if (_memoryByte.HasValue)
        {
            return _memoryByte.Value.Length;
        }

        return 0;
    }

    /// <summary>把负载作为 RESP bulk 写入目标缓冲（头部按预计算的 byteCount 写出），返回写出字节数。</summary>
    internal int WriteBulkTo(Span<byte> target, int byteCount)
    {
        int offset = 0;
        target[offset++] = (byte)'$';
        offset += RespWriter.WriteInt32(target[offset..], byteCount);
        offset += RespWriter.WriteCrlf(target[offset..]);
        if (_rawString is not null)
        {
            offset += Encoding.UTF8.GetBytes(_rawString, target[offset..]);
        }
        else if (_memoryChar.HasValue)
        {
            offset += Encoding.UTF8.GetBytes(_memoryChar.Value.Span, target[offset..]);
        }
        else if (_memoryByte.HasValue)
        {
            _memoryByte.Value.Span.CopyTo(target[offset..]);
            offset += byteCount;
        }

        offset += RespWriter.WriteCrlf(target[offset..]);
        return offset;
    }

    public bool Equals(RedisValueInput other)
    {
        if (HasValue != other.HasValue)
        {
            return false;
        }

        if (!HasValue)
        {
            return true;
        }

        if (_memoryByte.HasValue)
        {
            return other._memoryByte.HasValue && _memoryByte.Value.Span.SequenceEqual(other._memoryByte.Value.Span);
        }

        if (_memoryChar.HasValue)
        {
            return other._memoryChar.HasValue && _memoryChar.Value.Span.SequenceEqual(other._memoryChar.Value.Span);
        }

        return other._rawString is not null && string.Equals(_rawString, other._rawString, StringComparison.Ordinal);
    }

    public override bool Equals(object? obj) => obj is RedisValueInput other && Equals(other);

    public override int GetHashCode()
    {
        if (_rawString is not null) return StringComparer.Ordinal.GetHashCode(_rawString);
        if (_memoryChar.HasValue) return _memoryChar.Value.Length;
        if (_memoryByte.HasValue) return _memoryByte.Value.Length;
        return 0;
    }

    public override string ToString()
    {
        if (_rawString is not null) return _rawString;
        if (_memoryChar.HasValue) return _memoryChar.Value.ToString();
        if (_memoryByte.HasValue) return Encoding.UTF8.GetString(_memoryByte.Value.Span);
        return string.Empty;
    }

    public static bool operator ==(RedisValueInput left, RedisValueInput right) => left.Equals(right);

    public static bool operator !=(RedisValueInput left, RedisValueInput right) => !left.Equals(right);
}
