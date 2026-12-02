using System.Buffers;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

/// <summary>
/// Redis 命令输入值：string / char 内存 / byte 内存的联合类型，隐式转换，零反射、AOT 友好。
/// </summary>
public readonly struct RedisValueInput : IEquatable<RedisValueInput>
{
    /// <summary>空实例（等价于未携带值）</summary>
    public static readonly RedisValueInput Empty = default;

    private readonly string? _rawString;
    private readonly ReadOnlyMemory<char>? _memoryChar;
    private readonly ReadOnlyMemory<byte>? _memoryByte;

    /// <summary>以字符串形式构造时保留的原始引用，否则为 null</summary>
    public string? RawString => _rawString;

    /// <summary>字符内存形式的取值</summary>
    public ReadOnlyMemory<char>? MemoryChar => _memoryChar;

    /// <summary>字节内存形式的取值</summary>
    public ReadOnlyMemory<byte>? MemoryByte => _memoryByte;

    /// <summary>是否携带了值（非默认实例）</summary>
    public bool HasValue =>
        _rawString is not null || _memoryChar.HasValue || _memoryByte.HasValue;

    /// <summary>是否为空实例或无值</summary>
    public bool IsNullOrEmpty =>
        !HasValue
        || (_rawString is not null && _rawString.Length == 0)
        || (_memoryChar.HasValue && _memoryChar.Value.Length == 0)
        || (_memoryByte.HasValue && _memoryByte.Value.Length == 0);

    /// <summary>以字符串构造（保留引用，不拷贝）</summary>
    public RedisValueInput(string value) => _rawString = value ?? throw new ArgumentNullException(nameof(value));

    /// <summary>以字节数组构造（包装为视图，不拷贝）</summary>
    public RedisValueInput(byte[] value) => _memoryByte = (value ?? throw new ArgumentNullException(nameof(value))).AsMemory();

    /// <summary>以字符内存构造（视图，不拷贝）</summary>
    public RedisValueInput(ReadOnlyMemory<char> value) => _memoryChar = value;

    /// <summary>以字节内存构造（视图，不拷贝）</summary>
    public RedisValueInput(ReadOnlyMemory<byte> value) => _memoryByte = value;

    /// <summary>以字符 span 构造（span 无法长期持有，会拷贝一份）</summary>
    public RedisValueInput(ReadOnlySpan<char> value) => _memoryChar = value.ToArray();

    /// <summary>以字节 span 构造（span 无法长期持有，会拷贝一份）</summary>
    public RedisValueInput(ReadOnlySpan<byte> value) => _memoryByte = value.ToArray();

    /// <summary>以字符段构造（原数组的视图，不拷贝）</summary>
    public RedisValueInput(ArraySegment<char> value) => _memoryChar = new ReadOnlyMemory<char>(value.Array, value.Offset, value.Count);

    /// <summary>以字节段构造（原数组的视图，不拷贝）</summary>
    public RedisValueInput(ArraySegment<byte> value) => _memoryByte = new ReadOnlyMemory<byte>(value.Array, value.Offset, value.Count);

    /// <summary>字符串隐式转为命令参数</summary>
    public static implicit operator RedisValueInput(string value) => new(value);

    /// <summary>字节数组隐式转为命令参数（null → 空）</summary>
    public static implicit operator RedisValueInput(byte[]? value) =>
        value is null ? Empty : new RedisValueInput(value);

    /// <summary>字符内存隐式转为命令参数</summary>
    public static implicit operator RedisValueInput(ReadOnlyMemory<char> value) => new(value);

    /// <summary>字符内存隐式转为命令参数</summary>
    public static implicit operator RedisValueInput(Memory<char> value) => new(value);

    /// <summary>字节内存隐式转为命令参数</summary>
    public static implicit operator RedisValueInput(ReadOnlyMemory<byte> value) => new(value);

    /// <summary>字节内存隐式转为命令参数</summary>
    public static implicit operator RedisValueInput(Memory<byte> value) => new(value);

    /// <summary>字符 span 隐式转为命令参数（会拷贝）</summary>
    public static implicit operator RedisValueInput(ReadOnlySpan<char> value) => new(value);

    /// <summary>字节 span 隐式转为命令参数（会拷贝）</summary>
    public static implicit operator RedisValueInput(ReadOnlySpan<byte> value) => new(value);

    /// <summary>字符段隐式转为命令参数</summary>
    public static implicit operator RedisValueInput(ArraySegment<char> value) => new(value);

    /// <summary>字节段隐式转为命令参数</summary>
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

    /// <summary>按内容比较（表示形式不同但内容相同即相等）</summary>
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

        // 两边都是字节表示：直接按字节比较。
        if (_memoryByte.HasValue && other._memoryByte.HasValue)
        {
            return _memoryByte.Value.Span.SequenceEqual(other._memoryByte.Value.Span);
        }

        // 两边都是字符来源（string / char 内存）：按字符比较，不经过 UTF-8。
        if (!_memoryByte.HasValue && !other._memoryByte.HasValue)
        {
            ReadOnlySpan<char> left = _rawString is not null ? _rawString.AsSpan() : _memoryChar!.Value.Span;
            ReadOnlySpan<char> right = other._rawString is not null ? other._rawString.AsSpan() : other._memoryChar!.Value.Span;
            return left.SequenceEqual(right);
        }

        // 跨表示：把字符侧编码为 UTF-8 后与字节侧比较（冷路径，允许一次租用）。
        RedisValueInput charSide = _memoryByte.HasValue ? other : this;
        ReadOnlySpan<char> chars = charSide._rawString is not null ? charSide._rawString.AsSpan() : charSide._memoryChar!.Value.Span;
        ReadOnlySpan<byte> bytes = _memoryByte.HasValue ? _memoryByte.Value.Span : other._memoryByte!.Value.Span;

        int count = Encoding.UTF8.GetByteCount(chars);
        if (count != bytes.Length)
        {
            return false;
        }

        if (count <= 256)
        {
            Span<byte> buffer = stackalloc byte[count];
            int written = Encoding.UTF8.GetBytes(chars, buffer);
            return buffer[..written].SequenceEqual(bytes);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(count);
        try
        {
            int written = Encoding.UTF8.GetBytes(chars, rented);
            return rented.AsSpan(0, written).SequenceEqual(bytes);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>按内容比较</summary>
    public override bool Equals(object? obj) => obj is RedisValueInput other && Equals(other);

    /// <summary>按 UTF-8 内容计算哈希（与 <see cref="Equals(RedisValueInput)"/> 的跨表示相等保持一致）</summary>
    public override int GetHashCode()
    {
        if (!HasValue)
        {
            return 0;
        }

        if (_memoryByte.HasValue)
        {
            return HashBytes(_memoryByte.Value.Span);
        }

        ReadOnlySpan<char> chars = _rawString is not null ? _rawString.AsSpan() : _memoryChar!.Value.Span;
        int count = Encoding.UTF8.GetByteCount(chars);
        if (count <= 256)
        {
            Span<byte> buffer = stackalloc byte[count];
            int written = Encoding.UTF8.GetBytes(chars, buffer);
            return HashBytes(buffer[..written]);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(count);
        try
        {
            int written = Encoding.UTF8.GetBytes(chars, rented);
            return HashBytes(rented.AsSpan(0, written));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }

        static int HashBytes(ReadOnlySpan<byte> bytes)
        {
            var hash = new HashCode();
            hash.AddBytes(bytes);
            return hash.ToHashCode();
        }
    }

    /// <summary>按来源给出字符串形式（字节来源按 UTF-8 解码）</summary>
    public override string ToString()
    {
        if (_rawString is not null) return _rawString;
        if (_memoryChar.HasValue) return _memoryChar.Value.ToString();
        if (_memoryByte.HasValue) return Encoding.UTF8.GetString(_memoryByte.Value.Span);
        return string.Empty;
    }

    /// <summary>按内容比较（表示形式不同但内容相同即相等）</summary>
    public static bool operator ==(RedisValueInput left, RedisValueInput right) => left.Equals(right);

    /// <summary>按内容比较的反向形式</summary>
    public static bool operator !=(RedisValueInput left, RedisValueInput right) => !left.Equals(right);
}
