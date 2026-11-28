using System.Buffers.Text;
using System.Text;

namespace QuickRedis.Internal;

/// <summary>
/// RESP2 命令编码器：两遍式精确编码——第一遍求各参数 UTF-8 字节数与总容量，
/// 第二遍一次性写入最终缓冲。无 scratch 池租借、无 ToArray 精确拷贝、无容量估算 LINQ，
/// 每条命令只分配一块精确大小的发送缓冲，零反射、AOT 友好。
/// </summary>
internal static class RespWriter
{
    // ---- string 参数 ------------------------------------------------------------------

    /// <summary>精确测量编码后总字节数（含 *N 头与每个 bulk 的头尾）。</summary>
    public static int Measure(params string[] arguments)
    {
        int total = 1 + DigitCount(arguments.Length) + 2;
        foreach (string argument in arguments)
        {
            int byteCount = Encoding.UTF8.GetByteCount(argument);
            total += 1 + DigitCount(byteCount) + 2 + byteCount + 2;
        }

        return total;
    }

    /// <summary>
    /// 编入调用方提供的缓冲（容量必须 ≥ Measure）：多路复用路径用它把命令直接写进连接的共享写缓冲，
    /// 消除每命令 byte[] 与合并拷贝。
    /// </summary>
    public static int EncodeInto(Span<byte> target, string[] arguments)
    {
        int offset = 0;
        target[offset++] = (byte)'*';
        offset += WriteInt32(target[offset..], arguments.Length);
        offset += WriteCrlf(target[offset..]);
        foreach (string argument in arguments)
        {
            offset += WriteBulk(target[offset..], argument, Encoding.UTF8.GetByteCount(argument));
        }

        return offset;
    }

    public static byte[] Encode(params string[] arguments)
    {
        var buffer = new byte[Measure(arguments)];
        int written = EncodeInto(buffer, arguments);
        Verify(written, buffer.Length);
        return buffer;
    }

    // ---- RedisValueInput 参数 ---------------------------------------------------------

    public static int MeasureInputs(params RedisValueInput[] arguments)
    {
        int total = 1 + DigitCount(arguments.Length) + 2;
        foreach (RedisValueInput argument in arguments)
        {
            int byteCount = argument.PayloadByteCount();
            total += 1 + DigitCount(byteCount) + 2 + byteCount + 2;
        }

        return total;
    }

    /// <summary>编入调用方提供的缓冲（容量必须 ≥ MeasureInputs）。</summary>
    public static int EncodeInputsInto(Span<byte> target, RedisValueInput[] arguments)
    {
        int offset = 0;
        target[offset++] = (byte)'*';
        offset += WriteInt32(target[offset..], arguments.Length);
        offset += WriteCrlf(target[offset..]);
        foreach (RedisValueInput argument in arguments)
        {
            offset += argument.WriteBulkTo(target[offset..], argument.PayloadByteCount());
        }

        return offset;
    }

    public static byte[] EncodeInputs(params RedisValueInput[] arguments)
    {
        var buffer = new byte[MeasureInputs(arguments)];
        int written = EncodeInputsInto(buffer, arguments);
        Verify(written, buffer.Length);
        return buffer;
    }

    // ---- 批量 / 二进制 ----------------------------------------------------------------

    /// <summary>
    /// 管道批量编码：所有命令写进同一块精确缓冲，一次分配、单次写出。
    /// </summary>
    public static byte[] EncodeBatch(IReadOnlyList<string[]> commands)
    {
        int total = 0;
        for (int i = 0; i < commands.Count; i++)
        {
            total += Measure(commands[i]);
        }

        var buffer = new byte[total];
        int offset = 0;
        for (int i = 0; i < commands.Count; i++)
        {
            string[] arguments = commands[i];
            buffer[offset++] = (byte)'*';
            offset += WriteInt32(buffer.AsSpan(offset), arguments.Length);
            offset += WriteCrlf(buffer.AsSpan(offset));
            foreach (string argument in arguments)
            {
                int byteCount = Encoding.UTF8.GetByteCount(argument);
                buffer[offset++] = (byte)'$';
                offset += WriteInt32(buffer.AsSpan(offset), byteCount);
                offset += WriteCrlf(buffer.AsSpan(offset));
                offset += Encoding.UTF8.GetBytes(argument, buffer.AsSpan(offset));
                offset += WriteCrlf(buffer.AsSpan(offset));
            }
        }

        Verify(offset, total);
        return buffer;
    }

    public static byte[] EncodeBytes(params byte[][] arguments)
    {
        int count = arguments.Length;
        int total = 1 + DigitCount(count) + 2;
        foreach (byte[] argument in arguments)
        {
            total += 1 + DigitCount(argument.Length) + 2 + argument.Length + 2;
        }

        var buffer = new byte[total];
        int offset = 0;
        buffer[offset++] = (byte)'*';
        offset += WriteInt32(buffer[offset..], count);
        offset += WriteCrlf(buffer[offset..]);
        foreach (byte[] argument in arguments)
        {
            buffer[offset++] = (byte)'$';
            offset += WriteInt32(buffer[offset..], argument.Length);
            offset += WriteCrlf(buffer[offset..]);
            argument.CopyTo(buffer, offset);
            offset += argument.Length;
            offset += WriteCrlf(buffer[offset..]);
        }

        Verify(offset, total);
        return buffer;
    }

    // ---- 底层写入 ---------------------------------------------------------------------

    internal static int WriteInt32(Span<byte> target, int value)
    {
        Utf8Formatter.TryFormat(value, target, out int written);
        return written;
    }

    internal static int WriteCrlf(Span<byte> target)
    {
        target[0] = (byte)'\r';
        target[1] = (byte)'\n';
        return 2;
    }

    private static int WriteBulk(Span<byte> target, string value, int byteCount)
    {
        int offset = 0;
        target[offset++] = (byte)'$';
        offset += WriteInt32(target[offset..], byteCount);
        offset += WriteCrlf(target[offset..]);
        offset += Encoding.UTF8.GetBytes(value, target[offset..]);
        offset += WriteCrlf(target[offset..]);
        return offset;
    }

    private static int DigitCount(int value)
    {
        int digits = 1;
        while ((uint)value >= 10)
        {
            value /= 10;
            digits++;
        }

        return digits;
    }

    private static void Verify(int written, int expected)
    {
        if (written != expected)
        {
            throw new InvalidOperationException($"RESP 编码长度失配：已写 {written}，预估 {expected}");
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

    // ---- 同步读取（独占连接上的同步 API 使用，避免 Task.Run 线程池跳转） --------------------

    public RedisResult ReadSync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int marker = ReadByteSync(cancellationToken);
        switch (marker)
        {
            case '+':
            case ':':
                int lineLength = ReadLineSync(cancellationToken);
                ReadOnlySpan<byte> line = _line.AsSpan(0, lineLength);
                return new RedisResult(new RedisValue(CacheCommon(line)));
            case '-':
                return RedisResult.Error(Encoding.UTF8.GetString(_line.AsSpan(0, ReadLineSync(cancellationToken))));
            case '$':
                return new RedisResult(ReadBulkSync(cancellationToken));
            case '*':
                return ReadArraySync(cancellationToken);
            default:
                throw new InvalidDataException($"未知 RESP 标记：{(char)marker}");
        }
    }

    public RedisValue ReadValueSync(CancellationToken cancellationToken = default)
    {
        RedisResult result = ReadSync(cancellationToken);
        return result.IsError ? throw new RedisServerException(result.ErrorMessage!) : result.AsValue();
    }

    private RedisResult ReadArraySync(CancellationToken cancellationToken)
    {
        ReadOnlySpan<byte> countLine = _line.AsSpan(0, ReadLineSync(cancellationToken));
        Utf8Parser.TryParse(countLine, out int count, out _);
        if (count < 0)
        {
            return new RedisResult(RedisValue.Null);
        }

        var items = new RedisResult[count];
        for (int i = 0; i < count; i++)
        {
            items[i] = ReadSync(cancellationToken);
        }

        return new RedisResult(items);
    }

    private RedisValue ReadBulkSync(CancellationToken cancellationToken)
    {
        ReadOnlySpan<byte> lengthLine = _line.AsSpan(0, ReadLineSync(cancellationToken));
        Utf8Parser.TryParse(lengthLine, out int length, out _);
        if (length < 0)
        {
            return RedisValue.Null;
        }

        byte[] bytes = new byte[length];
        ReadExactlySync(bytes, cancellationToken);
        SkipCrlfSync(cancellationToken);
        return new RedisValue(bytes);
    }

    private int ReadLineSync(CancellationToken cancellationToken)
    {
        int written = 0;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_position == _length)
            {
                FillSync(cancellationToken);
            }

            ReadOnlySpan<byte> available = _buffer.AsSpan(_position, _length - _position);
            int lf = available.IndexOf((byte)'\n');
            if (lf >= 0)
            {
                if (lf == 0)
                {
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

    private void ReadExactlySync(byte[] destination, CancellationToken cancellationToken)
    {
        int offset = 0;
        while (offset < destination.Length)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_position == _length)
            {
                FillSync(cancellationToken);
            }

            int available = Math.Min(_length - _position, destination.Length - offset);
            _buffer.AsSpan(_position, available).CopyTo(destination.AsSpan(offset));
            _position += available;
            offset += available;
        }
    }

    private void SkipCrlfSync(CancellationToken cancellationToken)
    {
        ExpectSync((byte)'\r', cancellationToken);
        ExpectSync((byte)'\n', cancellationToken);
    }

    private void ExpectSync(byte expected, CancellationToken cancellationToken)
    {
        int b = ReadByteSync(cancellationToken);
        if (b != expected)
        {
            throw new InvalidDataException($"RESP 期望字节 {(char)expected}，实际 {(char)b}");
        }
    }

    private int ReadByteSync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_position == _length)
        {
            FillSync(cancellationToken);
        }

        return _buffer[_position++];
    }

    private void FillSync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _length = stream.Read(_buffer);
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
