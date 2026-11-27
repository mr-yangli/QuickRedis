using System.Buffers;
using System.Buffers.Text;
using System.Text;

namespace QuickRedis.Internal;

/// <summary>
/// RESP2 命令编码器：基于 <see cref="IBufferWriter{T}"/>，数字用 Utf8Formatter，零反射、AOT 友好。
/// </summary>
internal static class RespWriter
{
    public static void WriteCommand(IBufferWriter<byte> writer, ReadOnlySpan<string> arguments)
    {
        WriteByte(writer, (byte)'*');
        WriteNumber(writer, arguments.Length);
        WriteCrlf(writer);
        foreach (string argument in arguments)
        {
            WriteBulk(writer, argument);
        }
    }

    /// <summary>
    /// 写入 char span 的 UTF-8 bulk 参数。
    /// </summary>
    public static void WriteBulk(IBufferWriter<byte> writer, ReadOnlySpan<char> value)
    {
        // 按实际字节数预留：按 GetMaxByteCount 预留会让正文偏移超出 scratch 容量（长文本/CJK 溢出）。
        int byteCount = Encoding.UTF8.GetByteCount(value);
        Span<byte> scratch = writer.GetSpan(byteCount * 2 + 32);
        int written = Encoding.UTF8.GetBytes(value, scratch[(byteCount + 8)..]);
        WriteByte(writer, (byte)'$');
        WriteNumber(writer, written);
        WriteCrlf(writer);
        writer.Write(scratch.Slice(byteCount + 8, written));
        WriteCrlf(writer);
    }

    /// <summary>
    /// 直接写入二进制 bulk 参数，不做 UTF-8 转换。
    /// </summary>
    public static void WriteBulkBytes(IBufferWriter<byte> writer, ReadOnlySpan<byte> value)
    {
        WriteByte(writer, (byte)'$');
        WriteNumber(writer, value.Length);
        WriteCrlf(writer);
        writer.Write(value);
        WriteCrlf(writer);
    }

    public static byte[] EncodeBytes(params byte[][] arguments)
    {
        int sizeHint = 64 + arguments.Sum(a => a.Length * 2 + 40);
        byte[] rented = ArrayPool<byte>.Shared.Rent(sizeHint);
        try
        {
            var writer = new PooledBufferWriter(rented);
            WriteByte(writer, (byte)'*');
            WriteNumber(writer, arguments.Length);
            WriteCrlf(writer);
            foreach (byte[] argument in arguments)
            {
                WriteBulkBytes(writer, argument);
            }

            return writer.WrittenSpan.ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    public static void WriteBulk(IBufferWriter<byte> writer, string value)
    {
        // 直接按实际 UTF-8 字节数写入，不再按最大字节数预留。
        int byteCount = Encoding.UTF8.GetByteCount(value);
        Span<byte> scratch = writer.GetSpan(byteCount * 2 + 32);
        // 正文从 byteCount + 8 起写，确保 $N\r\n 头部（最长 ~10 字节）不会覆盖正文。
        int written = Encoding.UTF8.GetBytes(value, scratch[(byteCount + 8)..]);
        WriteByte(writer, (byte)'$');
        WriteNumber(writer, written);
        WriteCrlf(writer);
        writer.Write(scratch.Slice(byteCount + 8, written));
        WriteCrlf(writer);
    }

    public static void WriteNumber(IBufferWriter<byte> writer, long value)
    {
        Span<byte> scratch = writer.GetSpan(20);
        Utf8Formatter.TryFormat(value, scratch, out int written);
        writer.Write(scratch[..written]);
    }

    private static void WriteByte(IBufferWriter<byte> writer, byte value)
    {
        Span<byte> span = writer.GetSpan(1);
        span[0] = value;
        writer.Advance(1);
    }

    public static void WriteCrlf(IBufferWriter<byte> writer)
    {
        Span<byte> span = writer.GetSpan(2);
        span[0] = (byte)'\r';
        span[1] = (byte)'\n';
        writer.Advance(2);
    }

    public static byte[] Encode(params string[] arguments)
    {
        // 用 ArrayPool 复用底层缓冲；只保留一次精确大小的复制作为网络发送缓冲。
        // 每个 WriteBulk 会请求 byteCount*2+32；总容量必须覆盖所有请求之和。
        int sizeHint = 64
            + arguments.Sum(a => Encoding.UTF8.GetByteCount(a)) * 2
            + arguments.Length * 40;
        byte[] rented = ArrayPool<byte>.Shared.Rent(sizeHint);
        try
        {
            var writer = new PooledBufferWriter(rented);
            WriteCommand(writer, arguments);
            return writer.WrittenSpan.ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// 管道批量编码：所有命令直接写进同一块缓冲，只产生一次精确大小复制（而非每命令一个 byte[]）。
    /// </summary>
    public static byte[] EncodeBatch(IReadOnlyList<string[]> commands)
    {
        int sizeHint = 64;
        for (int i = 0; i < commands.Count; i++)
        {
            string[] arguments = commands[i];
            sizeHint += arguments.Sum(a => Encoding.UTF8.GetByteCount(a)) * 2 + arguments.Length * 40;
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(sizeHint);
        try
        {
            var writer = new PooledBufferWriter(rented);
            for (int i = 0; i < commands.Count; i++)
            {
                WriteCommand(writer, commands[i]);
            }

            return writer.WrittenSpan.ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// 用联合类型参数编码命令：每个参数可为 string / byte[] / Memory / Span。
    /// </summary>
    public static byte[] EncodeInputs(params RedisValueInput[] arguments)
    {
        int sizeHint = 64 + arguments.Sum(a =>
            a.RawString is { } s ? Encoding.UTF8.GetByteCount(s) * 2 + 40
            : a.MemoryChar is { } c ? c.Length * 6 + 40
            : a.MemoryByte is { } b ? b.Length * 2 + 40
            : 40);
        byte[] rented = ArrayPool<byte>.Shared.Rent(sizeHint);
        try
        {
            var writer = new PooledBufferWriter(rented);
            WriteByte(writer, (byte)'*');
            WriteNumber(writer, arguments.Length);
            WriteCrlf(writer);
            foreach (RedisValueInput argument in arguments)
            {
                argument.WriteTo(writer);
            }

            return writer.WrittenSpan.ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// 复用外部数组的轻量 IBufferWriter，避免每次 new ArrayBufferWriter 的对象分配。
    /// </summary>
    private sealed class PooledBufferWriter(byte[] buffer) : IBufferWriter<byte>
    {
        private int _written;

        public ReadOnlySpan<byte> WrittenSpan => buffer.AsSpan(0, _written);

        public void Advance(int count) => _written += count;

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            Ensure(sizeHint);
            return buffer.AsMemory(_written);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            Ensure(sizeHint);
            return buffer.AsSpan(_written);
        }

        private void Ensure(int sizeHint)
        {
            int needed = _written + Math.Max(1, sizeHint);
            if (needed > buffer.Length)
            {
                throw new InvalidOperationException("RESP 命令超出预分配缓冲区");
            }
        }
    }
}

/// <summary>
/// RESP2 流式解码器：带 4KB 读缓冲，避免逐字节发起异步读取。
/// </summary>
internal sealed class RespReader(Stream stream)
{
    private const int BufferSize = 4096;
    private readonly byte[] _buffer = new byte[BufferSize];
    private byte[] _line = new byte[256];
    private int _position;
    private int _length;

    public async ValueTask<RedisResult> ReadAsync(CancellationToken cancellationToken = default)
    {
        int marker = await ReadByteAsync(cancellationToken);
        switch (marker)
        {
            case '+':
            case ':':
                int lineLength = await ReadLineAsync(cancellationToken);
                ReadOnlySpan<byte> line = _line.AsSpan(0, lineLength);
                return new RedisResult(new RedisValue(CacheCommon(line)));
            case '-':
                // 错误作为节点返回而不是抛出：多路复用读循环必须把错误归到具体命令，且保持流对齐。
                return RedisResult.Error(Encoding.UTF8.GetString(_line.AsSpan(0, await ReadLineAsync(cancellationToken))));
            case '$':
                return new RedisResult(await ReadBulkAsync(cancellationToken));
            case '*':
                return await ReadArrayAsync(cancellationToken);
            default:
                throw new InvalidDataException($"未知 RESP 标记：{(char)marker}");
        }
    }

    public async ValueTask<RedisValue> ReadValueAsync(CancellationToken cancellationToken = default)
    {
        RedisResult result = await ReadAsync(cancellationToken);
        return result.IsError
            ? throw new RedisServerException(result.ErrorMessage!)
            : result.AsValue();
    }

    private async ValueTask<RedisResult> ReadArrayAsync(CancellationToken cancellationToken)
    {
        ReadOnlySpan<byte> countLine = _line.AsSpan(0, await ReadLineAsync(cancellationToken));
        Utf8Parser.TryParse(countLine, out int count, out _);
        if (count < 0)
        {
            return new RedisResult(RedisValue.Null);
        }

        var items = new RedisResult[count];
        for (int i = 0; i < count; i++)
        {
            items[i] = await ReadAsync(cancellationToken);
        }

        return new RedisResult(items);
    }

    private async ValueTask<RedisValue> ReadBulkAsync(CancellationToken cancellationToken)
    {
        ReadOnlySpan<byte> lengthLine = _line.AsSpan(0, await ReadLineAsync(cancellationToken));
        Utf8Parser.TryParse(lengthLine, out int length, out _);
        if (length < 0)
        {
            return RedisValue.Null;
        }

        byte[] bytes = new byte[length];
        await ReadExactlyAsync(bytes, cancellationToken);
        await SkipCrlfAsync(cancellationToken);
        return new RedisValue(bytes);
    }

    private async ValueTask<int> ReadLineAsync(CancellationToken cancellationToken)
    {
        int written = 0;
        while (true)
        {
            if (_position == _length)
            {
                await FillAsync(cancellationToken);
            }

            // 缓冲内整段扫描 CRLF，避免逐字节读取（管道回复密集时是热点）。
            ReadOnlySpan<byte> available = _buffer.AsSpan(_position, _length - _position);
            int lf = available.IndexOf((byte)'\n');
            if (lf >= 0)
            {
                if (lf == 0)
                {
                    // '\r' 位于上一块缓冲末尾：行内容已并入 _line，校验最后字节即可。
                    if (written == 0 || _line[written - 1] != (byte)'\r')
                    {
                        throw new InvalidDataException("RESP 行缺少 CRLF 结尾");
                    }

                    _position += 1;
                    return written - 1;
                }

                if (available[lf - 1] != (byte)'\r')
                {
                    throw new InvalidDataException("RESP 行缺少 CRLF 结尾");
                }

                int lineLength = lf - 1;
                EnsureLineCapacity(written + lineLength);
                available[..lineLength].CopyTo(_line.AsSpan(written));
                _position += lf + 1;
                return written + lineLength;
            }

            EnsureLineCapacity(written + available.Length);
            available.CopyTo(_line.AsSpan(written));
            written += available.Length;
            _position = _length;
        }
    }

    private void EnsureLineCapacity(int required)
    {
        if (required > _line.Length)
        {
            Array.Resize(ref _line, Math.Max(_line.Length * 2, required));
        }
    }

    private async ValueTask ReadExactlyAsync(byte[] destination, CancellationToken cancellationToken)
    {
        int offset = 0;
        while (offset < destination.Length)
        {
            if (_position == _length)
            {
                await FillAsync(cancellationToken);
            }

            int available = Math.Min(_length - _position, destination.Length - offset);
            _buffer.AsSpan(_position, available).CopyTo(destination.AsSpan(offset));
            _position += available;
            offset += available;
        }
    }

    private async ValueTask SkipCrlfAsync(CancellationToken cancellationToken)
    {
        await ExpectAsync((byte)'\r', cancellationToken);
        await ExpectAsync((byte)'\n', cancellationToken);
    }

    private async ValueTask ExpectAsync(byte expected, CancellationToken cancellationToken)
    {
        int b = await ReadByteAsync(cancellationToken);
        if (b != expected)
        {
            throw new InvalidDataException($"RESP 期望字节 {(char)expected}，实际 {(char)b}");
        }
    }

    private async ValueTask<int> ReadByteAsync(CancellationToken cancellationToken)
    {
        if (_position == _length)
        {
            await FillAsync(cancellationToken);
        }

        return _buffer[_position++];
    }

    private async ValueTask FillAsync(CancellationToken cancellationToken)
    {
        _length = await stream.ReadAsync(_buffer, cancellationToken);
        _position = 0;
        if (_length == 0)
        {
            throw new EndOfStreamException("Redis 连接已关闭");
        }
    }

    private static byte[] CacheCommon(ReadOnlySpan<byte> line)
    {
        if (line.SequenceEqual("OK"u8)) return OkBytes;
        if (line.SequenceEqual("PONG"u8)) return PongBytes;
        if (line.SequenceEqual("QUEUED"u8)) return QueuedBytes;
        return line.ToArray();
    }

    private static readonly byte[] OkBytes = "OK"u8.ToArray();
    private static readonly byte[] PongBytes = "PONG"u8.ToArray();
    private static readonly byte[] QueuedBytes = "QUEUED"u8.ToArray();
}
