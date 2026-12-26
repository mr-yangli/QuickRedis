using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 多路复用正确性：并发命令共享一条连接时，应答必须按 FIFO 精确配对；
/// 单条命令的服务端错误不得污染同连接上的其他命令。
/// 用 maxPoolSize=1 强制所有普通命令走同一条共享连接。
/// </summary>
public class MultiplexTests
{
    private static readonly string Prefix = $"qr:mux:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task concurrent_commands_on_single_connection_pair_replies()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);

        const int workers = 64;
        const int iterations = 20;
        string[] allKeys =
        [
            .. Enumerable.Range(0, workers).SelectMany(w =>
                Enumerable.Range(0, iterations).Select(i => $"{Prefix}w{w}:{i}")),
        ];
        try
        {
            await Task.WhenAll(Enumerable.Range(0, workers).Select(async worker =>
            {
                for (int i = 0; i < iterations; i++)
                {
                    string key = $"{Prefix}w{worker}:{i}";
                    string value = $"{worker}-{i}";
                    await client.SetAsync(key, value);
                    string? actual = (await client.GetAsync(key)).ToNullableString();
                    Assert.Equal(value, actual);
                }
            }));
        }
        finally
        {
            // 1280 个键必须全清：Prefix 带每次运行的 GUID，留着就没有任何后续运行能删掉它
            foreach (string batch in allKeys.Chunk(200).Select(chunk => string.Join(',', chunk)))
            {
                await client.DelAsync([.. batch.Split(',')]);
            }

            Assert.Equal(0, await client.ExistsManyAsync(allKeys));
        }
    }

    [Fact]
    public async Task server_error_fails_only_its_own_command()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string key = K("wrongtype");
        try
        {
            await client.SetAsync(key, "not-a-number");

            await Assert.ThrowsAsync<RedisServerException>(() => client.IncrAsync(key).AsTask());

            // 同一条连接上的后续命令不受影响
            Assert.Equal("not-a-number", (await client.GetAsync(key)).ToNullableString());
            Assert.True(await client.PingAsync());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task concurrent_errors_do_not_misalign_replies()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string key = K("mix");
        string counter = K("mix:counter");
        try
        {
            await client.SetAsync(key, "text");

            // 一半命令报错（对非数字 INCR），一半正常；应答必须各自归位。
            await Task.WhenAll(Enumerable.Range(0, 64).Select(async i =>
            {
                if (i % 2 == 0)
                {
                    await Assert.ThrowsAsync<RedisServerException>(() => client.IncrAsync(key).AsTask());
                }
                else
                {
                    long value = await client.IncrAsync(counter);
                    Assert.InRange(value, 1, 32);
                }
            }));

            Assert.Equal(32, (await client.GetAsync(counter)).ToInt64());
            Assert.Equal("text", (await client.GetAsync(key)).ToNullableString());
        }
        finally
        {
            await client.DelAsync(key, counter);
        }
    }

    [Fact]
    public async Task concurrent_pipelines_on_single_connection_keep_order()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string key = K("pipe");
        try
        {
            await client.SetAsync(key, "value");

            await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
            {
                RedisResult[] results = await client.PipelineAsync([
                    ["GET", key],
                    ["PING"],
                    ["PTTL", key]
                ]);
                Assert.Equal(3, results.Length);
                Assert.Equal("value", results[0].AsValue().ToString());
                Assert.Equal("PONG", results[1].AsValue().ToString());
                Assert.True(results[2].AsValue().ToInt64() == -1);
            }));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task pipeline_error_surfaces_and_connection_stays_healthy()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string key = K("pipe:err");
        try
        {
            await client.SetAsync(key, "not-a-number");
            await Assert.ThrowsAsync<RedisServerException>(() => client.PipelineAsync([
                ["GET", key],
                ["INCR", key]
            ]).AsTask());

            // 管道的错误回复被读完，连接保持对齐
            Assert.Equal("not-a-number", (await client.GetAsync(key)).ToNullableString());
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    /// <summary>
    /// 回归（P0）：入队之后才抛的编码异常会在 _pending 里留下一条永不上网的孤儿命令，
    /// 之后每条回复都会整体错位一格配给它——调用方拿到别人的结果，最后一条永远等。
    /// 判据是"抛完还能在这条共享连接上正常配对"，所以每条都带超时，挂死即失败。
    /// </summary>
    [Fact]
    public async Task failed_encoding_leaves_no_orphan_on_the_shared_connection()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        string[] keys = [.. Enumerable.Range(1, 5).Select(i => $"{Prefix}orphan{i}")];
        try
        {
            foreach (string key in keys)
            {
                await client.SetAsync(key, key);
            }

            // null 元素让 RespWriter.Measure 抛 ArgumentNullException
            await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                await client.MGetAsync(new[] { keys[0], null! }));

            for (int i = 0; i < keys.Length; i++)
            {
                RedisValue value = await client.GetAsync(keys[i]).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(keys[i], value.ToString());
            }
        }
        finally
        {
            await client.DelAsync(keys);
        }
    }

    /// <summary>
    /// 回归：params 数组为 null 时曾因 AsSpan() 把 null 当成空参数、编码成空多批 "*0\r\n"；
    /// Redis 对空多批不回复，命令一直挂到 receiveTimeout 并判死整条连接。现在必须在任何字节上网之前抛
    /// ArgumentNullException，且共享连接保持健康。
    /// </summary>
    [Fact]
    public async Task null_argument_array_is_rejected_instead_of_encoding_an_empty_multibulk()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        ISyncRedisClient sync = client.Sync;

        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await client.ExecuteAsync("k", false, (string[])null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await client.ExecuteInputsAsync("k", false, (RedisValueInput[])null!).AsTask());
        Assert.Throws<ArgumentNullException>(() => sync.Execute("k", false, (string[])null!));
        Assert.Throws<ArgumentNullException>(() => sync.ExecuteInputs("k", false, (RedisValueInput[])null!));

        // 管道里混入 null 命令同样在写出前拒绝
        await Assert.ThrowsAsync<ArgumentNullException>(() => client.PipelineAsync([null!]).AsTask());
        Assert.Throws<ArgumentNullException>(() => sync.Pipeline([null!]));

        // 共享连接未被毒化：若旧行为成立，这里的命令会悬挂到超时（连接随之被判死）
        Assert.True(await client.PingAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2)));
        Assert.True(sync.Ping());
    }

    [Fact]
    public async Task large_one_off_commands_interleaved_with_small_ones_keep_reply_order()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        // 回归：大命令（>32KB，one-off 段直写 _unsent）曾绕过 accum 冲刷，
        // 线上字节序乱于 _pending 序 → 回复错位配对。大 SET 与小 GET 并发混发，
        // 每个 GET 必须拿到自己的值（错配会拿到 "+OK"）。
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);
        var bigKeys = Enumerable.Range(0, 20).Select(i => K($"big{i}")).ToArray();
        var smallKeys = Enumerable.Range(0, 50).Select(i => K($"s{i}")).ToArray();
        try
        {
            // 预置小键值，便于 GET 回复可区分归属。
            await client.PipelineAsync(smallKeys.Select((k, i) => new[] { "SET", k, $"v{i}" }).ToArray());

            var bigValues = bigKeys.ToDictionary(
                k => k,
                k => string.Create(40 * 1024, k, (span, key) =>
                {
                    key.AsSpan().CopyTo(span);
                    span[key.Length..].Fill('x');
                }));

            await Task.WhenAll(
                Task.Run(async () =>
                {
                    for (int round = 0; round < 5; round++)
                    {
                        foreach (var (key, value) in bigValues)
                        {
                            await client.SetAsync(key, value);
                        }
                    }
                }),
                Task.Run(async () =>
                {
                    for (int round = 0; round < 6; round++)
                    {
                        for (int i = 0; i < smallKeys.Length; i++)
                        {
                            RedisValue got = await client.GetAsync(smallKeys[i]);
                            Assert.Equal($"v{i}", got.ToString());
                        }
                    }
                }));

            foreach (var (key, value) in bigValues)
            {
                Assert.Equal(value, (await client.GetAsync(key)).ToString());
            }
        }
        finally
        {
            await client.DelAsync(bigKeys.Concat(smallKeys).ToArray());
        }
    }
}