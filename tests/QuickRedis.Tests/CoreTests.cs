using System.Buffers;
using System.Text;
using QuickRedis;
using QuickRedis.Internal;

namespace QuickRedis.Tests;

public class CoreTests
{
    [Fact]
    public void resp_encoder_produces_exact_protocol_bytes()
    {
        Assert.Equal(21, RespWriter.Measure("GET", "k0"));

        var full = new byte[21];
        int wFull = RespWriter.EncodeInto(full, new[] { "GET", "k0" });
        Assert.Equal(21, wFull);
        Assert.Equal("*2\r\n$3\r\nGET\r\n$2\r\nk0\r\n", Encoding.ASCII.GetString(full));

        var slicedTarget = new byte[42];
        int wSlice = RespWriter.EncodeInto(slicedTarget.AsSpan(0), new[] { "GET", "k0" });
        Assert.Equal(21, wSlice);
        Assert.Equal("*2\r\n$3\r\nGET\r\n$2\r\nk0\r\n", Encoding.ASCII.GetString(slicedTarget.AsSpan(0, 21)));

        var single = RespWriter.Encode("GET", "k0");
        Assert.Equal("*2\r\n$3\r\nGET\r\n$2\r\nk0\r\n", Encoding.ASCII.GetString(single));

        var batch = RespWriter.EncodeBatch([new[] { "GET", "k0" }, new[] { "GET", "k1" }]);
        Assert.Equal("*2\r\n$3\r\nGET\r\n$2\r\nk0\r\n*2\r\n$3\r\nGET\r\n$2\r\nk1\r\n", Encoding.ASCII.GetString(batch));

        var inputs = RespWriter.EncodeInputs("GET", new byte[] { (byte)'k', (byte)'0' });
        Assert.Equal("*2\r\n$3\r\nGET\r\n$2\r\nk0\r\n", Encoding.ASCII.GetString(inputs));
    }

    [Fact]
    public void connection_string_parses_all_options()
    {
        RedisEndPoint ep = RedisEndPoint.Parse(
            "example.com:6380,password=pwd,user=usr,defaultDatabase=7,minPoolSize=2,maxPoolSize=64,connectTimeout=1234,receiveTimeout=2345,ssl=true"
        );

        Assert.Equal("example.com", ep.Host);
        Assert.Equal(6380, ep.Port);
        Assert.Equal("pwd", ep.Password);
        Assert.Equal("usr", ep.User);
        Assert.Equal(7, ep.Database);
        Assert.Equal(2, ep.MinPoolSize);
        Assert.Equal(64, ep.MaxPoolSize);
        Assert.Equal(1234, ep.ConnectTimeoutMs);
        Assert.Equal(2345, ep.ReceiveTimeoutMs);
        Assert.True(ep.Ssl);
    }

    [Fact]
    public void endpoint_to_string_masks_the_password()
    {
        // 端点对象会被写进日志和异常消息：密码不能跟着 ToString 出去，其余字段照常可见。
        RedisEndPoint ep = RedisEndPoint.Parse("example.com:6380,password=s3cret,user=usr,defaultDatabase=7");
        string text = ep.ToString();
        Assert.DoesNotContain("s3cret", text, StringComparison.Ordinal);
        Assert.Contains("Password = ***", text, StringComparison.Ordinal);
        Assert.Contains("Host = example.com", text, StringComparison.Ordinal);
        Assert.Contains("User = \"usr\"", text, StringComparison.Ordinal);

        Assert.Contains("Password = null", new RedisEndPoint("127.0.0.1").ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void connection_string_rejects_misplaced_options_and_bad_values()
    {
        // 此前 "password=secret" 会被当成主机名连出去，越界值也照收
        ArgumentException hostIsAnOption = Assert.Throws<ArgumentException>(() => RedisEndPoint.Parse("password=secret"));
        Assert.Contains("主机段", hostIsAnOption.Message, StringComparison.Ordinal);

        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:99999"));
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:0"));
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1,defaultDatabase=-1"));
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:6379,maxPoolSize=0"));
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:6379,minPoolSize=8,maxPoolSize=4"));
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:6379,idleseconds=-5"));
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:6379,connectTimeout=-1"));

        // 裸 FormatException/OverflowException 换成指名道姓的错误
        FormatException notAnInt = Assert.Throws<FormatException>(() => RedisEndPoint.Parse("127.0.0.1:6379,maxPoolSize=lots"));
        Assert.Contains("maxPoolSize", notAnInt.Message, StringComparison.Ordinal);
        Assert.Throws<FormatException>(() => RedisEndPoint.Parse("127.0.0.1:6379,ssl=maybe"));
        Assert.Throws<FormatException>(() => RedisEndPoint.Parse("127.0.0.1:notaport"));
        Assert.Throws<FormatException>(() => RedisEndPoint.Parse("127.0.0.1:6379,recivetimeout=3000"));
        Assert.Throws<FormatException>(() => RedisEndPoint.Parse("127.0.0.1:6379,nonsense"));

        // minPoolSize=0 是合法配置（不预热），旧版本也接受，不能当成错误
        Assert.Equal(0, RedisEndPoint.Parse("127.0.0.1:6379,minPoolSize=0").MinPoolSize);
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:6379,minPoolSize=-1"));

        // 多主机串（StackExchange 风格）要指出去哪儿，而不是含糊一句"不是 key=value"
        FormatException multiHost = Assert.Throws<FormatException>(
            () => RedisEndPoint.Parse("127.0.0.1:6379,127.0.0.1:6380"));
        Assert.Contains("Cluster", multiHost.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void connection_string_accepts_ipv6_and_normalises_host_and_port()
    {
        RedisEndPoint bracketed = RedisEndPoint.Parse("[::1]:6380");
        Assert.Equal("::1", bracketed.Host);
        Assert.Equal(6380, bracketed.Port);
        Assert.Equal("[::1]:6380", bracketed.HostAndPort);

        RedisEndPoint defaultPort = RedisEndPoint.Parse("[::1]");
        Assert.Equal("::1", defaultPort.Host);
        Assert.Equal(6379, defaultPort.Port);

        Assert.Throws<FormatException>(() => RedisEndPoint.Parse("[::1"));
        Assert.Throws<FormatException>(() => RedisEndPoint.Parse("[::1]6379"));

        Assert.Equal("127.0.0.1:6379", new RedisEndPoint("127.0.0.1").HostAndPort);
    }

    [Fact]
    public void resp_command_encoding_is_valid()
    {
        byte[] encoded = RespWriter.Encode("SET", "key", "value");
        Assert.Equal("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n", Encoding.UTF8.GetString(encoded));
    }

    [Fact]
    public void resp_command_supports_utf8_values()
    {
        byte[] encoded = RespWriter.Encode("SET", "键", "值");
        Assert.Contains("$3\r\n键\r\n", Encoding.UTF8.GetString(encoded));
    }

    [Fact]
    public void slot_uses_hash_tag()
    {
        int a = RedisSlot.GetSlot(Encoding.UTF8.GetBytes("user:{1000}:profile"));
        int b = RedisSlot.GetSlot(Encoding.UTF8.GetBytes("user:{1000}:settings"));
        int c = RedisSlot.GetSlot(Encoding.UTF8.GetBytes("user:{2000}:profile"));

        Assert.Equal(a, b);
        Assert.NotEqual(a, c);
    }

    [Fact]
    public void redis_value_conversions()
    {
        Assert.True(RedisValue.Null.IsNull);
        Assert.Equal(42, new RedisValue(Encoding.UTF8.GetBytes("42")).ToInt64());
        Assert.True(new RedisValue(Encoding.UTF8.GetBytes("1")).ToBoolean());
        RedisValue ok = "OK";
        Assert.Equal("OK", ok.ToString());

        // Utf8Parser 默认接受前缀（"12abc" → 12）；整串必须是合法十进制才算解析成功。
        Assert.Equal(0, new RedisValue(Encoding.UTF8.GetBytes("12abc")).ToInt64());
        Assert.Equal(0, new RedisValue(Encoding.UTF8.GetBytes(" 12")).ToInt64());
        Assert.False(new RedisValue(Encoding.UTF8.GetBytes("1abc")).ToBoolean());
    }

    [Fact]
    public async Task client_satisfies_iredisclient_interface()
    {
        // 构造不建立连接；接口应覆盖客户端全部公开能力（靶无关）
        await using IRedisClient client = QuickRedisClient.Standalone("127.0.0.1:6379,defaultDatabase=15");
        Assert.Equal(RedisTopology.Standalone, client.Topology);
        Assert.IsAssignableFrom<IRedisClient>(client);
    }

    [Fact]
    public void topology_factories_set_kind()
    {
        // 靶无关：只断言工厂把拓扑标记设对，不产生连接
        Assert.Equal(RedisTopology.Standalone, RedisOptions.Standalone("127.0.0.1:6379").Topology);
        Assert.Equal(RedisTopology.MasterReplica, RedisOptions.MasterReplica("m:6379", "s:6379").Topology);
        Assert.Equal(RedisTopology.Sentinel, RedisOptions.Sentinel("mymaster", "s1:26379").Topology);
        Assert.Equal(RedisTopology.Cluster, RedisOptions.Cluster("n1:6379", "n2:6379").Topology);
    }

    [Fact]
    public async Task encode_inputs_long_cjk_char_memory_roundtrips()
    {
        // 回归：WriteBulk(char span) 曾按 GetMaxByteCount 预留 scratch，长文本/CJK 会溢出。
        string longValue = new string('键', 500) + new string('a', 500);
        byte[] encoded = RespWriter.EncodeInputs("SET", "key", longValue.AsMemory());

        using var stream = new MemoryStream(encoded);
        var reader = new RespReader(stream);
        RedisResult result = await reader.ReadAsync();

        Assert.True(result.IsArray);
        RedisResult[] parts = result.AsArray();
        Assert.Equal(3, parts.Length);
        Assert.Equal("SET", parts[0].AsValue().ToString());
        Assert.Equal("key", parts[1].AsValue().ToString());
        Assert.Equal(longValue, parts[2].AsValue().ToString());
    }

    [Fact]
    public async Task encode_inputs_binary_roundtrips()
    {
        byte[] payload = [0, 1, 2, 255, 254, 13, 10];
        byte[] encoded = RespWriter.EncodeInputs("SET", "key", payload);

        using var stream = new MemoryStream(encoded);
        var reader = new RespReader(stream);
        RedisResult result = await reader.ReadAsync();

        RedisResult[] parts = result.AsArray();
        Assert.Equal(payload, parts[2].AsValue().ToArray());
    }

    /// <summary>
    /// 帧头必须整行是一个十进制整数：Utf8Parser 默认允许尾部脏数据（"$12x" 会被读成 12），
    /// 那样一条已经错位的流会被继续当成对齐的读下去。现在直接判死。
    /// </summary>
    [Fact]
    public async Task malformed_frame_header_is_rejected_not_silently_parsed()
    {
        foreach (string payload in new[] { "$12x\r\n", "*3z\r\n" })
        {
            using var stream = new MemoryStream(Encoding.UTF8.GetBytes(payload));
            var reader = new RespReader(stream);
            await Assert.ThrowsAsync<InvalidDataException>(async () => await reader.ReadAsync());
        }
    }

    [Fact]
    public void connection_string_rejects_unusable_client_names_and_pool_sizes()
    {
        // name 含空格/控制字符会被服务端拒绝，且是在握手阶段拒——每条新连接都起不来，必须解析期就拦
        Assert.Throws<ArgumentException>(() => RedisEndPoint.Parse("127.0.0.1:6379,name=bad name"));
        Assert.Throws<ArgumentException>(() => RedisEndPoint.Parse("127.0.0.1:6379,name=tab\tname"));
        Assert.Equal("ok-name", RedisEndPoint.Parse("127.0.0.1:6379,name=ok-name").ClientName);

        // maxPoolSize=0 以前靠 SemaphoreSlim 抛看不懂的构造异常
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:6379,maxPoolSize=0"));
        Assert.Throws<ArgumentOutOfRangeException>(() => RedisEndPoint.Parse("127.0.0.1:6379,minPoolSize=2,maxPoolSize=1"));

        // 全是分隔符：Split 后没有任何片段，不能直接索引 segments[0]
        Assert.Throws<FormatException>(() => RedisEndPoint.Parse(",,,"));
        Assert.Throws<FormatException>(() => RedisEndPoint.Parse(" , , "));
    }

    [Fact]
    public void value_input_is_null_or_empty_semantics()
    {
        Assert.True(RedisValueInput.Empty.IsNullOrEmpty);
        Assert.True(new RedisValueInput("").IsNullOrEmpty);
        Assert.False(new RedisValueInput("x").IsNullOrEmpty);
        Assert.True(new RedisValueInput(ReadOnlyMemory<char>.Empty).IsNullOrEmpty);
        Assert.True(new RedisValueInput(ReadOnlyMemory<byte>.Empty).IsNullOrEmpty);
        Assert.False(new RedisValueInput(new byte[] { 1 }).IsNullOrEmpty);
        Assert.False(new RedisValueInput("abc".AsMemory()).IsNullOrEmpty);
    }

    [Fact]
    public void value_input_equality_and_hash_are_representation_agnostic()
    {
        RedisValueInput fromString = "abc";
        RedisValueInput fromChars = "abc".AsMemory();
        RedisValueInput fromBytes = Encoding.UTF8.GetBytes("abc");

        Assert.Equal(fromString, fromChars);
        Assert.Equal(fromString, fromBytes);
        Assert.Equal(fromChars, fromBytes);
        Assert.Equal(fromString.GetHashCode(), fromChars.GetHashCode());
        Assert.Equal(fromString.GetHashCode(), fromBytes.GetHashCode());

        Assert.NotEqual(fromString, (RedisValueInput)"abd");
        Assert.NotEqual(fromString, (RedisValueInput)Encoding.UTF8.GetBytes("ab"));
        Assert.NotEqual(RedisValueInput.Empty, (RedisValueInput)"");

        // 超过栈缓冲阈值（256 字节）的跨表示比较与哈希。
        string longText = new string('键', 200);
        RedisValueInput longFromString = longText;
        RedisValueInput longFromBytes = Encoding.UTF8.GetBytes(longText);
        Assert.Equal(longFromString, longFromBytes);
        Assert.Equal(longFromString.GetHashCode(), longFromBytes.GetHashCode());
    }

    [Fact]
    public async Task set_ops_reject_empty_key_arrays()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：参数校验在请求发出前抛出
        await Assert.ThrowsAsync<ArgumentException>(async () => await client.SUnionAsync());
        await Assert.ThrowsAsync<ArgumentException>(async () => await client.SInterAsync());
        await Assert.ThrowsAsync<ArgumentException>(async () => await client.SDiffAsync());
        await Assert.ThrowsAsync<ArgumentException>(async () => await client.PfCountAsync());
        Assert.Throws<ArgumentException>(() => client.Sync.SUnion());
        Assert.Throws<ArgumentException>(() => client.Sync.SInter());
        Assert.Throws<ArgumentException>(() => client.Sync.SDiff());
        Assert.Throws<ArgumentException>(() => client.Sync.PfCount());
    }

    [Fact]
    public async Task set_rejects_keepTtl_conflicts()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：参数校验在请求发出前抛出
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.SetAsync("k", "v", TimeSpan.FromSeconds(1), keepTtl: true).AsTask());

        // NX/XX 与 KEEPTTL 在 Redis 7.4 的 SET 解析器里是合法组合，只拒绝 KEEPTTL 与过期时间共存。
        // 传已取消的令牌：校验若通过，得到的应是取消/连接异常而不是 ArgumentException。
        Exception notValidation = await Assert.ThrowsAnyAsync<Exception>(() =>
            client.SetAsync("k", "v", onlyIfNotExists: true, keepTtl: true, cancellationToken: new CancellationToken(canceled: true)).AsTask());
        Assert.IsNotType<ArgumentException>(notValidation);
    }

    [Fact]
    public async Task set_options_and_set_get_reject_conflicting_flags_before_io()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：参数校验在请求发出前抛出
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.SetAsync("k", "v", new SetOptions(KeepTtl: true, ExpireAt: DateTimeOffset.UtcNow)).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.SetAsync("k", "v", new SetOptions(KeepTtl: true, ExpireAtMs: 1)).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.SetGetAsync("k", "v", onlyIfNotExists: true, onlyIfExists: true).AsTask());
    }

    [Fact]
    public async Task getex_rejects_expiry_with_persist()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：参数校验在请求发出前抛出
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.GetExAsync("k", TimeSpan.FromSeconds(1), persist: true).AsTask());
    }

    [Fact]
    public async Task zrangebyscore_requires_full_limit()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：参数校验在请求发出前抛出
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.ZRangeByScoreAsync("k", "-inf", "+inf", offset: 0).AsTask());
    }

    [Fact]
    public async Task bitpos_requires_full_range()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：参数校验在请求发出前抛出
        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.BitPosAsync("k", true, start: 0).AsTask());
    }

    /// <summary>
    /// 回归（审查 #3）：异步命令的校验/释放错误必须由返回的 ValueTask 承载（faulted），
    /// 不能因为去掉 async 状态机而变成同步抛出——否则调用方先拿任务再 await 的写法会改变行为。
    /// </summary>
    [Fact]
    public async Task async_validation_and_dispose_errors_are_faulted_valuetasks()
    {
        await using var client = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：校验在请求发出前完成
        ValueTask<bool> keepTtl = client.SetAsync("k", "v", TimeSpan.FromSeconds(1), keepTtl: true);
        Assert.True(keepTtl.IsFaulted);
        await Assert.ThrowsAsync<ArgumentException>(() => keepTtl.AsTask());

        ValueTask<long> invalidZAdd = client.ZAddAsync("k", [new KeyValuePair<double, string>(1, "m")], ZAddFlags.Increment);
        Assert.True(invalidZAdd.IsFaulted);
        await Assert.ThrowsAsync<ArgumentException>(() => invalidZAdd.AsTask());

        ValueTask<long> invalidRange = client.ZRangeStoreAsync("dst", "src", "-", "+", offset: 0);
        Assert.True(invalidRange.IsFaulted);
        await Assert.ThrowsAsync<ArgumentException>(() => invalidRange.AsTask());

        ValueTask<bool> invalidOptions = client.SetAsync("k", "v", new SetOptions(KeepTtl: true, ExpireAt: DateTimeOffset.UtcNow));
        Assert.True(invalidOptions.IsFaulted);
        await Assert.ThrowsAsync<ArgumentException>(() => invalidOptions.AsTask());

        using QuickRedisClient disposed = QuickRedisClient.Standalone("127.0.0.1:6379"); // 靶无关：释放后拒绝命令不发起 I/O
        disposed.Dispose();
        ValueTask<bool> afterDispose = disposed.SetAsync("k", "v");
        Assert.True(afterDispose.IsFaulted);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => afterDispose.AsTask());

        ValueTask<bool> disposedPing = disposed.PingAsync();
        Assert.True(disposedPing.IsFaulted);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => disposedPing.AsTask());
    }

    /// <summary>
    /// 回归：超过 _line 初始容量（256B）的错误回复曾让读循环按旧数组切新长度而抛
    /// ArgumentOutOfRangeException，整条连接被打死（真实触发源：RDB 落盘失败后的长 -MISCONF 文本）。
    /// 异步/同步两条读取路径都要保住流对齐，后续命令不受影响。
    /// </summary>
    [Fact]
    public async Task long_error_reply_keeps_stream_aligned_and_connection_healthy()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);

        const string Script = "return redis.error_reply(string.rep('x', 400))";
        string longText = new('x', 400);

        RedisServerException asyncError = await Assert.ThrowsAsync<RedisServerException>(
            async () => await client.EvalAsync(Script));
        Assert.Contains(longText, asyncError.RedisMessage, StringComparison.Ordinal);

        RedisServerException syncError = Assert.Throws<RedisServerException>(() => client.Sync.Eval(Script));
        Assert.Contains(longText, syncError.RedisMessage, StringComparison.Ordinal);

        string key = $"qr:core:{Environment.ProcessId}:longerr";
        try
        {
            Assert.True(await client.SetAsync(key, "v"));

            // 多路复用下长错误与正常命令交错：正常命令必须全部拿到自己的应答。
            Task[] errors = Enumerable.Range(0, 8)
                .Select(_ => (Task)Assert.ThrowsAsync<RedisServerException>(async () => await client.EvalAsync(Script)))
                .ToArray();
            Task<RedisValue>[] reads = Enumerable.Range(0, 8)
                .Select(_ => client.GetAsync(key).AsTask())
                .ToArray();
            await Task.WhenAll(errors.Concat(reads));

            Assert.All(reads, t => Assert.Equal("v", t.Result.ToString()));
            Assert.True(await client.PingAsync());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }
}
