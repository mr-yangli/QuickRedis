using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 并发正确性：多任务同时读写同一 Redis，验证最终状态与无异常。
/// 每个测试进程用唯一 key 前缀，避免多 TFM 测试进程并行时互相干扰。
/// 目标 Redis（默认 127.0.0.1:6379 db12，可用 QUICKREDIS_TEST_CONNECTION 覆盖）可用时执行，否则动态跳过。
/// </summary>
public class ConcurrencyTests
{
    private static readonly string Connection = RedisTestServer.Connection;
    private static readonly string Prefix = $"qr:concurrency:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static async Task<bool> IsAvailableAsync()
    {
        try
        {
            await using var client = QuickRedisClient.Standalone(Connection);
            return await client.PingAsync();
        }
        catch
        {
            return false;
        }
    }

    [Fact]
    public async Task concurrent_incr_reaches_expected_count()
    {
        Assert.SkipWhen(!await IsAvailableAsync(), "Redis 不可用");
        await using var client = QuickRedisClient.Standalone(Connection);
        string key = Prefix + "counter";
        await client.SetAsync(key, "0");

        const int tasks = 40;
        const int perTask = 50;
        await Task.WhenAll(Enumerable.Range(0, tasks).Select(async _ =>
        {
            for (int i = 0; i < perTask; i++)
            {
                await client.IncrAsync(key);
            }
        }));

        long value = (await client.GetAsync(key)).ToInt64();
        Assert.Equal(tasks * perTask, value);
        await client.DelAsync(key);
    }

    [Fact]
    public async Task concurrent_set_get_different_keys()
    {
        Assert.SkipWhen(!await IsAvailableAsync(), "Redis 不可用");
        await using var client = QuickRedisClient.Standalone(Connection);

        const int count = 200;
        await Task.WhenAll(Enumerable.Range(0, count).Select(async i =>
        {
            string key = $"{Prefix}kv:{i}";
            await client.SetAsync(key, i.ToString());
            string? value = (await client.GetAsync(key)).ToNullableString();
            Assert.Equal(i.ToString(), value);
            await client.DelAsync(key);
        }));
    }

    [Fact]
    public async Task concurrent_hash_field_writes_are_isolated()
    {
        Assert.SkipWhen(!await IsAvailableAsync(), "Redis 不可用");
        await using var client = QuickRedisClient.Standalone(Connection);
        string key = Prefix + "hash";

        const int count = 100;
        await Task.WhenAll(Enumerable.Range(0, count).Select(async i =>
        {
            await client.HSetAsync(key, $"field:{i}", i.ToString());
        }));

        var all = await client.HGetAllAsync(key);
        Assert.Equal(count, all.Count);
        Assert.Equal("42", all["field:42"].ToString());
        await client.DelAsync(key);
    }

    [Fact]
    public async Task concurrent_pipelines_keep_reply_order()
    {
        Assert.SkipWhen(!await IsAvailableAsync(), "Redis 不可用");
        await using var client = QuickRedisClient.Standalone(Connection);
        string key = Prefix + "pipe";
        await client.SetAsync(key, "value");

        await Task.WhenAll(Enumerable.Range(0, 30).Select(async _ =>
        {
            RedisResult[] results = await client.PipelineAsync([
                ["GET", key],
                ["PING"],
                ["TTL", key]
            ]);
            Assert.Equal(3, results.Length);
            Assert.Equal("value", results[0].AsValue().ToString());
            Assert.Equal("PONG", results[1].AsValue().ToString());
        }));

        await client.DelAsync(key);
    }
}
