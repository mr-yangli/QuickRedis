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
        // span 重载走 AsSpan：null 数组会静默变成空参数（编码成 "*0\r\n"，Redis 不回包，命令悬挂到超时）。
        ArgumentNullException.ThrowIfNull(arguments);
        return Measure(arguments.AsSpan());
    }

    /// <summary>
    /// span 版：同步命令面把参数放在栈上（集合表达式零分配），不必先建数组。
    /// </summary>
    public static int Measure(ReadOnlySpan<string> arguments)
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
        ArgumentNullException.ThrowIfNull(arguments);
        return EncodeInto(target, arguments.AsSpan());
    }

    /// <summary>编入调用方提供的缓冲（容量必须 ≥ Measure）。</summary>
    public static int EncodeInto(Span<byte> target, ReadOnlySpan<string> arguments)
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

    /// <summary>精确缓冲：一次分配。异步重试路径要把命令留在堆上时用它。</summary>
    public static byte[] Encode(params string[] arguments)
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return Encode(arguments.AsSpan());
    }

    public static byte[] Encode(ReadOnlySpan<string> arguments)
    {
        var buffer = new byte[Measure(arguments)];
        int written = EncodeInto(buffer, arguments);
        Verify(written, buffer.Length);
        return buffer;
    }

    // ---- RedisValueInput 参数 ---------------------------------------------------------

    public static int MeasureInputs(params RedisValueInput[] arguments)
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return MeasureInputs(arguments.AsSpan());
    }

    /// <summary>span 版，同 <see cref="Measure(ReadOnlySpan{string})"/>。</summary>
    public static int MeasureInputs(ReadOnlySpan<RedisValueInput> arguments)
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
        ArgumentNullException.ThrowIfNull(arguments);
        return EncodeInputsInto(target, arguments.AsSpan());
    }

    /// <summary>编入调用方提供的缓冲（容量必须 ≥ MeasureInputs）。</summary>
    public static int EncodeInputsInto(Span<byte> target, ReadOnlySpan<RedisValueInput> arguments)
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

    /// <summary>精确缓冲：一次分配。</summary>
    public static byte[] EncodeInputs(params RedisValueInput[] arguments)
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return EncodeInputs(arguments.AsSpan());
    }

    public static byte[] EncodeInputs(ReadOnlySpan<RedisValueInput> arguments)
    {
        var buffer = new byte[MeasureInputs(arguments)];
        int written = EncodeInputsInto(buffer, arguments);
        Verify(written, buffer.Length);
        return buffer;
    }

    // ---- 批量 / 二进制 ----------------------------------------------------------------

    /// <summary>
    /// 测量管道批量编码后的总字节数（与 <see cref="EncodeBatchInto"/> 配套，调用方可从 ArrayPool 租用缓冲）。
    /// </summary>
    public static int MeasureBatch(IReadOnlyList<string[]> commands)
    {
        ArgumentNullException.ThrowIfNull(commands);
        int total = 0;
        for (int i = 0; i < commands.Count; i++)
        {
            total += Measure(commands[i]);
        }

        return total;
    }

    /// <summary>
    /// 管道批量编码进调用方缓冲（容量必须 ≥ <see cref="MeasureBatch"/>），把命令写进同一段连续字节。
    /// </summary>
    public static int EncodeBatchInto(Span<byte> buffer, IReadOnlyList<string[]> commands)
    {
        int offset = 0;
        for (int i = 0; i < commands.Count; i++)
        {
            string[] arguments = commands[i];
            buffer[offset++] = (byte)'*';
            offset += WriteInt32(buffer[offset..], arguments.Length);
            offset += WriteCrlf(buffer[offset..]);
            foreach (string argument in arguments)
            {
                int byteCount = Encoding.UTF8.GetByteCount(argument);
                buffer[offset++] = (byte)'$';
                offset += WriteInt32(buffer[offset..], byteCount);
                offset += WriteCrlf(buffer[offset..]);
                offset += Encoding.UTF8.GetBytes(argument, buffer[offset..]);
                offset += WriteCrlf(buffer[offset..]);
            }
        }

        return offset;
    }

    /// <summary>
    /// 管道批量编码：所有命令写进同一块精确缓冲，一次分配、单次写出。
    /// </summary>
    public static byte[] EncodeBatch(IReadOnlyList<string[]> commands)
    {
        int total = MeasureBatch(commands);
        var buffer = new byte[total];
        int written = EncodeBatchInto(buffer, commands);
        Verify(written, total);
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

    // 批量字符串剩余不短于这个数、且读缓冲已排空时，直接读进目标数组，不再经 4KB 缓冲中转
    // （1 MB 的值否则要走约 256 次"填缓冲 + 拷贝"）。收尾的 CRLF 照旧过缓冲，顺带预取下一条回复。
    private const int DirectReadThreshold = 16 * 1024;

    // 不短于这个数的批量字符串用免清零分配：内容马上会被网络读整段覆盖，零初始化是白做。
    private const int UninitializedThreshold = 512;

    private readonly byte[] _buffer = new byte[BufferSize];
    private byte[] _line = new byte[256];
    private int _position;
    private int _length;

    public async ValueTask<RedisResult> ReadAsync(CancellationToken cancellationToken = default)
    {
        // 首字节的补缓冲就地 await，不再经 ReadByteAsync→FillAsync 两层 async 转发：
        // 每层挂起都会在每次读回复时多建一层状态机（单发 GET 实测多分配约 136 B）。
        if (_position == _length)
        {
            _length = await stream.ReadAsync(_buffer, cancellationToken);
            _position = 0;
            if (_length == 0)
            {
                throw new EndOfStreamException("Redis 连接已关闭");
            }
        }

        int marker = _buffer[_position++];
        switch (marker)
        {
            case '+':
            case ':':
                int lineLength = await ReadLineAsync(cancellationToken);
                ReadOnlySpan<byte> line = _line.AsSpan(0, lineLength);
                return new RedisResult(new RedisValue(CacheCommon(line)));
            case '-':
                // 错误作为节点返回而不是抛出：多路复用读循环必须把错误归到具体命令，且保持流对齐。
                // 必须先取长度再切 _line：ReadLineAsync 可能 Array.Resize 换掉数组，
                // 而接收者 _line 在实参求值前就已绑定旧数组（长错误文本会按旧数组切新长度而越界）。
                int errorLength = await ReadLineAsync(cancellationToken);
                return RedisResult.Error(Encoding.UTF8.GetString(_line.AsSpan(0, errorLength)));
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

    /// <summary>
    /// 严格解析 RESP 的计数/长度行：只接受"整行就是一个十进制整数"。
    /// Utf8Parser 默认允许尾部脏数据（"$12x" 会被读成 12），一旦帧头被这样吞掉，
    /// 后面每一条命令都会拿到错位的回复——宁可当场判死这条连接。
    /// </summary>
    private static int ParseCount(ReadOnlySpan<byte> line, string what)
    {
        if (!Utf8Parser.TryParse(line, out int value, out int consumed) || consumed != line.Length)
        {
            throw new InvalidDataException($"RESP {what} 行不是合法整数：\"{Encoding.UTF8.GetString(line)}\"");
        }

        return value;
    }

    private async ValueTask<RedisResult> ReadArrayAsync(CancellationToken cancellationToken)
    {
        int countLength = await ReadLineAsync(cancellationToken);
        int count = ParseCount(_line.AsSpan(0, countLength), "数组长度");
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
        int lengthLineLength = await ReadLineAsync(cancellationToken);
        int length = ParseCount(_line.AsSpan(0, lengthLineLength), "批量长度");
        if (length < 0)
        {
            return RedisValue.Null;
        }

        byte[] bytes = AllocateBulk(length);
        await ReadExactlyAsync(bytes, cancellationToken);
        await SkipCrlfAsync(cancellationToken);
        return new RedisValue(bytes);
    }

    private static byte[] AllocateBulk(int length) =>
        length >= UninitializedThreshold ? GC.AllocateUninitializedArray<byte>(length) : new byte[length];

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
            int remaining = destination.Length - offset;
            if (_position == _length)
            {
                if (remaining >= DirectReadThreshold)
                {
                    int read = await stream.ReadAsync(destination.AsMemory(offset, remaining), cancellationToken);
                    if (read == 0)
                    {
                        throw new EndOfStreamException("Redis 连接已关闭");
                    }

                    offset += read;
                    continue;
                }

                await FillAsync(cancellationToken);
            }

            int available = Math.Min(_length - _position, remaining);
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
                // 与异步面同理：先取长度再切 _line，ReadLineSync 可能换掉数组。
                int errorLength = ReadLineSync(cancellationToken);
                return RedisResult.Error(Encoding.UTF8.GetString(_line.AsSpan(0, errorLength)));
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
        int countLength = ReadLineSync(cancellationToken);
        int count = ParseCount(_line.AsSpan(0, countLength), "数组长度");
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
        int lengthLineLength = ReadLineSync(cancellationToken);
        int length = ParseCount(_line.AsSpan(0, lengthLineLength), "批量长度");
        if (length < 0)
        {
            return RedisValue.Null;
        }

        byte[] bytes = AllocateBulk(length);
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
            int remaining = destination.Length - offset;
            if (_position == _length)
            {
                if (remaining >= DirectReadThreshold)
                {
                    int read = stream.Read(destination.AsSpan(offset, remaining));
                    if (read == 0)
                    {
                        throw new EndOfStreamException("Redis 连接已关闭");
                    }

                    offset += read;
                    continue;
                }

                FillSync(cancellationToken);
            }

            int available = Math.Min(_length - _position, remaining);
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

        // 高频整数回复（INCR/HSET/DEL/EXISTS/TTL…）通常是 :0 / :1 / :-1 这类小数字，
        // 共享只读静态字节可省掉每次 32 B 的 byte[] 分配；RedisValue.ToArray 本就会 Clone 一份，外部无法改写。
        if (line.Length is >= 1 and <= 3)
        {
            int start = line[0] == (byte)'-' ? 1 : 0;
            bool negative = start == 1;
            if (start < line.Length)
            {
                int value = 0;
                bool digits = true;
                for (int i = start; i < line.Length; i++)
                {
                    byte b = line[i];
                    if (b < (byte)'0' || b > (byte)'9')
                    {
                        digits = false;
                        break;
                    }

                    value = value * 10 + (b - (byte)'0');
                }

                if (digits)
                {
                    int index = negative ? (value == 1 ? 0 : -1) : value + 1;
                    if ((uint)index < (uint)SmallIntegers.Length)
                    {
                        return SmallIntegers[index];
                    }
                }
            }
        }

        return line.ToArray();
    }

    private static readonly byte[] OkBytes = "OK"u8.ToArray();
    private static readonly byte[] PongBytes = "PONG"u8.ToArray();
    private static readonly byte[] QueuedBytes = "QUEUED"u8.ToArray();

    // 索引 0 = "-1"，索引 1..256 = "0".."255"
    private static readonly byte[][] SmallIntegers = BuildSmallIntegers();

    private static byte[][] BuildSmallIntegers()
    {
        var table = new byte[257][];
        table[0] = "-1"u8.ToArray();
        for (int i = 0; i <= 255; i++)
        {
            int index = i + 1;
            if (i < 10)
            {
                table[index] = [(byte)('0' + i)];
            }
            else if (i < 100)
            {
                table[index] = [(byte)('0' + i / 10), (byte)('0' + i % 10)];
            }
            else
            {
                table[index] = [(byte)('0' + i / 100), (byte)('0' + i / 10 % 10), (byte)('0' + i % 10)];
            }
        }

        return table;
    }
}
