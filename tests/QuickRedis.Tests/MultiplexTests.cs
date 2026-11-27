using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 多路复用正确性：并发命令共享一条连接时，应答必须按 FIFO 精确配对；
/// 单条命令的服务端错误不得污染同连接上的其他命令。
/// 用 maxPoolSize=1 强制所有普通命令走同一条共享连接。
/// </summary>
public class MultiplexTests
{
    private const string SingleConnection = "127.0.0.1:6379,defaultDatabase=12,maxPoolSize=1";
    private static readonly string Prefix = $"qr:mux:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    [Fact]
    public async Task concurrent_commands_on_single_connection_pair_replies()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.SingleConnection);

        const int workers = 64;
        const int iterations = 20;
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

        await client.DelAsync($"{Prefix}w13:7");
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
}