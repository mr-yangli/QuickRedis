using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using QuickRedis;
using QuickRedis.Internal;

// Native AOT 冒烟：不止"能发布能启动"，而是让原生产物真跑一遍
// 连接串解析 → 库内 CRC16 槽位 → RESP 编解码往返（异步 + 同步）→ 默认序列化器 → 自定义序列化委托。
// 服务器用进程内假 RESP（真 socket），因此不依赖外部 Redis 在线。

void Fail(string what)
{
    Console.Error.WriteLine($"AOT FAIL: {what}");
    Environment.Exit(1);
}

RedisOptions parsed = RedisOptions.Standalone("127.0.0.1:6379,defaultDatabase=12,maxPoolSize=4,name=aot-smoke");
if (parsed.Primary.MaxPoolSize != 4)
{
    Fail("connection string parse");
}

if (parsed.Primary.ClientName != "aot-smoke")
{
    Fail("name= parse");
}

await using (QuickRedisClient standalone = QuickRedisClient.Create(parsed))
{
    if (standalone.Topology != RedisTopology.Standalone)
    {
        Fail("topology mismatch");
    }
}

// 槽位真值取自真 Redis 7.4.9 三主集群的 `CLUSTER KEYSLOT`，且**必须按原始 UTF-8 字节问服务器**
// （`redis-cli ... CLUSTER KEYSLOT 中文键` 会先经控制台代码页转码，给出的是另一串字节的槽位；
//  正确姿势是 `printf '%s' 中文键 | redis-cli -x CLUSTER KEYSLOT`）。
// 覆盖：hashtag、空标签（{} / foo{}bar / x{} 一律按整键）、未配对左括号、多个标签只认第一个、多字节与 4 字节字符。
(string Key, int Slot)[] slots =
[
    ("user:{1000}:profile", 11326),
    ("{}", 15257),
    ("foo{}bar", 14292),
    ("x{}", 2608),
    ("foo{bar", 15278),
    ("{a}{b}", 15495),
    ("{user}.profile", 5474),
    ("session:token:abc", 15346),
    ("1234567890", 4897),
    ("中文键", 3730),
    ("{中文}键", 13257),
    ("emoji-\U0001F600", 3812),
];
foreach ((string key, int expected) in slots)
{
    if (RedisSlot.GetSlot(Encoding.UTF8.GetBytes(key)) != expected)
    {
        Fail($"slot for {key}");
    }
}

using MiniRedis mini = new();
RedisOptions options = RedisOptions.Standalone(mini.ConnectionString);
await using QuickRedisClient client = QuickRedisClient.Create(options);

// RESP 基本型：+ / : / $（含 $-1 与长行）/ *
if (!await client.PingAsync())
{
    Fail("PING async");
}

if (!client.Sync.Ping())
{
    Fail("PING sync");
}

// 长值跨 256B 行缓冲与 4KB 读块；CJK 多字节
string longText = new string('键', 600) + new string('a', 700);
if (!await client.SetAsync("long", longText))
{
    Fail("SET async");
}

if ((await client.GetAsync("long")).ToString() != longText)
{
    Fail("GET async long/CJK");
}

byte[] binary = [0, 1, 13, 10, 255, 254, 127];
if (!client.Sync.Set("bin", binary))
{
    Fail("SET sync binary");
}

if (!client.Sync.Get("bin").ToArray().SequenceEqual(binary))
{
    Fail("GET sync binary not byte-exact");
}

if (await client.IncrAsync("counter") != 1)
{
    Fail("INCR async (integer reply)");
}

if (client.Sync.Incr("counter") != 2)
{
    Fail("INCR sync");
}

if (!(await client.GetAsync("absent")).IsNull)
{
    Fail("nil bulk must be RedisValue.Null");
}

// 数组回复
if (await client.HSetAsync("hash", "f1", "v1") != 1)
{
    Fail("HSET async (integer reply)");
}

if ((await client.HGetAsync("hash", "f1")).ToString() != "v1")
{
    Fail("HGET async");
}

client.Sync.HSet("hash", "f2", "v2");
if (client.Sync.HGet("hash", "f2").ToString() != "v2")
{
    Fail("HSET/HGET sync");
}

RedisValue[] many = await client.MGetAsync(["long", "hash", "absent"]);
if (many.Length != 3 || many[0].ToString() != longText || !many[2].IsNull)
{
    Fail("MGET array reply with embedded nil");
}

RedisResult[] pipe = await client.PipelineAsync([
    ["GET", "long"],
    ["PING"],
    ["INCR", "counter"]
]);
if (pipe.Length != 3 || pipe[0].AsValue().ToString() != longText
    || pipe[1].AsValue().ToString() != "PONG" || pipe[2].AsValue().ToInt64() != 3)
{
    Fail("pipeline reply order");
}

RedisResult[] syncPipe = client.Sync.Pipeline([
    ["GET", "long"],
    ["PING"]
]);
if (syncPipe.Length != 2 || syncPipe[1].AsValue().ToString() != "PONG")
{
    Fail("sync pipeline reply order");
}

// 错误回复必须成为异常而不是污染流，且长行（>256B，读缓冲会换数组）要完整带出
try
{
    await client.GetAsync("wrongtype");
    Fail("error reply must surface as RedisServerException");
}
catch (RedisServerException ex) when (ex.RedisMessage.StartsWith("WRONGTYPE", StringComparison.Ordinal))
{
    if (ex.RedisMessage.Length < 420)
    {
        Fail($"long error reply was truncated to {ex.RedisMessage.Length} chars");
    }
}

if (client.Sync.Get("long").ToString() != longText)
{
    Fail("connection unusable after an error reply");
}

// 默认序列化器：enum（按底层整数）与 Nullable<T>，以及缺失键 → default
await client.SetAsync("dow", DayOfWeek.Wednesday);
if (await client.GetAsync<DayOfWeek>("dow") != DayOfWeek.Wednesday)
{
    Fail("default serializer enum");
}

client.Sync.Set("nullable", 42);
if (client.Sync.Get<int?>("nullable") != 42)
{
    Fail("default serializer Nullable<int>");
}

if (client.Sync.Get<int?>("absent") is not null)
{
    Fail("missing key must deserialize to null for Nullable<T>");
}

// 自定义序列化委托（复杂对象，零反射：手写编解码）
RedisOptions typedOptions = RedisOptions.Standalone(mini.ConnectionString);
typedOptions.Serialize = static (object? value, Type type) => value is Account account
    ? Encoding.UTF8.GetBytes($"{account.Id}|{account.Name}")
    : throw new NotSupportedException(type.Name);
typedOptions.Deserialize = static (ReadOnlyMemory<byte> payload, Type _) =>
{
    string[] parts = Encoding.UTF8.GetString(payload.Span).Split('|');
    return new Account(int.Parse(parts[0], CultureInfo.InvariantCulture), parts[1]);
};
await using QuickRedisClient typed = QuickRedisClient.Create(typedOptions);
Account original = new(42, "杨凌");
await typed.SetAsync("account", original);
if (await typed.GetAsync<Account>("account") != original)
{
    Fail("custom serializer async roundtrip");
}

typed.Sync.Set("account", original);
if (typed.Sync.Get<Account>("account") != original)
{
    Fail("custom serializer sync roundtrip");
}

// 锁入口的参数校验（同步 + 异步）在 AOT 下同样成立
try
{
    await client.AcquireAsync(string.Empty, TimeSpan.FromSeconds(1));
    Fail("async lock validation");
}
catch (ArgumentException)
{
}

try
{
    client.Acquire(string.Empty, TimeSpan.FromSeconds(1));
    Fail("sync lock validation");
}
catch (ArgumentException)
{
}

Console.WriteLine($"AOT OK slots={slots.Length} keys={mini.StoredKeys}");

/// <summary>
/// 只讲够用的 RESP 子集：解析数组命令，按命令词回 +/:/$/* 四种回复，并保留原始字节（二进制值不被 UTF-8 改写）。
/// </summary>
internal sealed class MiniRedis : IDisposable
{
    private readonly ConcurrentDictionary<string, byte[]> _strings = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte[]> _hashes = new(StringComparer.Ordinal);
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();

    public MiniRedis()
    {
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = Task.Run(AcceptLoop);
    }

    public int Port { get; }

    public int StoredKeys => _strings.Count + _hashes.Count;

    public string ConnectionString =>
        $"127.0.0.1:{Port},defaultDatabase=0,connectTimeout=5000,receiveTimeout=5000,idleseconds=0,maxPoolSize=4";

    private async Task AcceptLoop()
    {
        while (!_stop.IsCancellationRequested)
        {
            TcpClient socket;
            try
            {
                socket = await _listener.AcceptTcpClientAsync(_stop.Token);
            }
            catch (Exception)
            {
                return;
            }

            _ = Task.Run(() => ServeAsync(socket));
        }
    }

    private async Task ServeAsync(TcpClient socket)
    {
        using (socket)
        {
            await using NetworkStream stream = socket.GetStream();
            while (!_stop.IsCancellationRequested)
            {
                string? header = await ReadLineAsync(stream);
                if (header is null || header.Length == 0 || header[0] != '*')
                {
                    return;
                }

                int count = int.Parse(header[1..], CultureInfo.InvariantCulture);
                var args = new byte[count][];
                string verb = string.Empty;
                for (int i = 0; i < count; i++)
                {
                    string? lengthLine = await ReadLineAsync(stream);
                    if (lengthLine is null || lengthLine.Length == 0 || lengthLine[0] != '$')
                    {
                        return;
                    }

                    int length = int.Parse(lengthLine[1..], CultureInfo.InvariantCulture);
                    byte[] payload = new byte[length + 2];
                    int read = 0;
                    while (read < payload.Length)
                    {
                        int got = await stream.ReadAsync(payload.AsMemory(read, payload.Length - read));
                        if (got == 0)
                        {
                            return;
                        }

                        read += got;
                    }

                    args[i] = payload[..length];
                    if (i == 0)
                    {
                        verb = Encoding.ASCII.GetString(args[0]).ToUpperInvariant();
                    }
                }

                await stream.WriteAsync(Reply(verb, args));
            }
        }
    }

    private byte[] Reply(string verb, byte[][] args)
    {
        switch (verb)
        {
            case "PING":
                return "+PONG\r\n"u8.ToArray();
            case "SET" when args.Length >= 3:
                _strings[Key(args[1])] = args[2];
                return "+OK\r\n"u8.ToArray();
            case "GET" when args.Length >= 2:
            {
                if (Key(args[1]) == "wrongtype")
                {
                    // 故意超过 256B：错误回复的行长过 _line 初始容量会换数组，
                    // 这是曾经把整条连接打死的求值顺序缺陷（RespReader 先绑定旧数组再取长度），
                    // 冒烟必须走这条真实形状，否则短回复测不到。
                    string detail = new string('x', 400);
                    return Encoding.ASCII.GetBytes($"-WRONGTYPE Operation against a key holding the wrong kind of value {detail}\r\n");
                }

                return Bulk(_strings.GetValueOrDefault(Key(args[1])));
            }
            case "INCR" when args.Length >= 2:
            {
                string name = Key(args[1]);
                long current = _strings.TryGetValue(name, out byte[]? raw)
                    ? long.Parse(Encoding.UTF8.GetString(raw), CultureInfo.InvariantCulture)
                    : 0;
                long next = current + 1;
                _strings[name] = Encoding.UTF8.GetBytes(next.ToString(CultureInfo.InvariantCulture));
                return Encoding.ASCII.GetBytes($":{next}\r\n");
            }
            case "HSET" when args.Length >= 4:
                _hashes[Key(args[1]) + "\0" + Key(args[2])] = args[3];
                return ":1\r\n"u8.ToArray();
            case "HGET" when args.Length >= 3:
                return Bulk(_hashes.GetValueOrDefault(Key(args[1]) + "\0" + Key(args[2])));
            case "MGET":
            {
                var parts = new List<byte[]> { Encoding.ASCII.GetBytes($"*{args.Length - 1}\r\n") };
                for (int i = 1; i < args.Length; i++)
                {
                    parts.Add(Bulk(_strings.GetValueOrDefault(Key(args[i]))));
                }

                return Concat([.. parts]);
            }
            case "DEL" or "SELECT" or "CLIENT" or "AUTH":
                return verb == "DEL" ? ":1\r\n"u8.ToArray() : "+OK\r\n"u8.ToArray();
            default:
                return "+OK\r\n"u8.ToArray();
        }
    }

    private static string Key(byte[] raw) => Encoding.UTF8.GetString(raw);

    private static byte[] Bulk(byte[]? payload)
    {
        if (payload is null)
        {
            return "$-1\r\n"u8.ToArray();
        }

        byte[] header = Encoding.ASCII.GetBytes($"${payload.Length}\r\n");
        byte[] tail = [13, 10];
        return Concat([header, payload, tail]);
    }

    private static byte[] Concat(byte[][] parts)
    {
        int total = parts.Sum(p => p.Length);
        byte[] buffer = new byte[total];
        int at = 0;
        foreach (byte[] part in parts)
        {
            Buffer.BlockCopy(part, 0, buffer, at, part.Length);
            at += part.Length;
        }

        return buffer;
    }

    private static async Task<string?> ReadLineAsync(NetworkStream stream)
    {
        var line = new MemoryStream();
        int previous = -1;
        while (true)
        {
            int current = stream.ReadByte();
            if (current < 0)
            {
                return null;
            }

            if (current == '\n')
            {
                int length = previous == '\r' ? Math.Max(0, (int)line.Length - 1) : (int)line.Length;
                return Encoding.UTF8.GetString(line.ToArray(), 0, length);
            }

            line.WriteByte((byte)current);
            previous = current;
        }
    }

    public void Dispose()
    {
        _stop.Cancel();
        _listener.Stop();
    }
}

internal sealed record Account(int Id, string Name);
