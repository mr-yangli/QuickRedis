using System.Net;
using System.Net.Sockets;
using System.Text;
using QuickRedis;
using QuickRedis.Internal;

namespace QuickRedis.Tests;

/// <summary>
/// 断连重发口径的真机验证：用进程内假 Redis 服务器做故障注入——
/// 对指定序号的命令"收下但不回包、直接断开"，从而确定性地制造"写已生效而响应丢失"。
/// 这样两条契约都可证：默认策略会重发（服务器收到第二次），关掉策略则不重发并抛 RedisException。
/// </summary>
public class DisconnectRetryTests
{
    /// <summary>只讲够用的 RESP 子集：读数组命令，回 +OK，或在指定序号处静默断连。</summary>
    private sealed class FakeRedis : IDisposable
    {
        private static readonly byte[] OkReply = "+OK\r\n"u8.ToArray();

        /// <summary>声明 4 字节正文却只发 2 字节：读者会把下一条回复的头两字节当成终止符，从此错帧。</summary>
        private static readonly byte[] MalformedBulkReply = "$4\r\nab\r\n"u8.ToArray();

        /// <summary>本该回 4 段却只回 2 段：用来验证结构异常会被抛出来，而不是当成"没有待办"。</summary>
        private static readonly byte[] ShortArrayReply = "*2\r\n:9\r\n:9\r\n"u8.ToArray();

        private readonly TcpListener _listener;
        private readonly int _dropAtCommandIndex;
        private readonly int _malformedAtCommandIndex;
        private readonly int _shortReplyAtCommandIndex;
        private readonly int _replyDelayMs;
        private readonly bool _dropAllCommands;
        private readonly CancellationTokenSource _stop = new();
        private int _received;

        public FakeRedis(
            int dropAtCommandIndex,
            int malformedAtCommandIndex = -1,
            int shortReplyAtCommandIndex = -1,
            int replyDelayMs = 0,
            bool dropAllCommands = false
        )
        {
            _dropAtCommandIndex = dropAtCommandIndex;
            _malformedAtCommandIndex = malformedAtCommandIndex;
            _shortReplyAtCommandIndex = shortReplyAtCommandIndex;
            _replyDelayMs = replyDelayMs;
            _dropAllCommands = dropAllCommands;
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _ = Task.Run(AcceptLoop);
        }

        public int Port { get; }

        public string ConnectionString => $"127.0.0.1:{Port},defaultDatabase=0,connectTimeout=2000,receiveTimeout=2000,idleseconds=0,maxPoolSize=4";

        /// <summary>服务器实际收到的命令条数（含被重发的那条）。</summary>
        public int Received => Volatile.Read(ref _received);

        /// <summary>按到达顺序记录的命令首词（HSET/LPOP/…），用于断言"收到的是同一条写"而不只是"两帧"。</summary>
        public string[] ReceivedVerbs => [.. _verbs];

        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _verbs = new();

        private async Task AcceptLoop()
        {
            while (!_stop.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync();
                }
                catch
                {
                    return;
                }

                _ = Task.Run(() => ServeAsync(client));
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            using (client)
            await using (NetworkStream stream = client.GetStream())
            {
                while (!_stop.IsCancellationRequested)
                {
                    string[]? command = await ReadCommandAsync(stream);
                    if (command is null)
                    {
                        return;
                    }

                    int index = Interlocked.Increment(ref _received);
                    _verbs.Enqueue(command[0].ToUpperInvariant());
                    if (_dropAllCommands || index == _dropAtCommandIndex)
                    {
                        // 关键：命令已被"执行"，但回复永远不到——客户端只能靠策略决定是否重发。
                        client.Close();
                        return;
                    }

                    if (index == _malformedAtCommandIndex)
                    {
                        await stream.WriteAsync(MalformedBulkReply, 0, MalformedBulkReply.Length);
                        continue;
                    }

                    if (index == _shortReplyAtCommandIndex)
                    {
                        await stream.WriteAsync(ShortArrayReply, 0, ShortArrayReply.Length);
                        continue;
                    }

                    if (_replyDelayMs > 0)
                    {
                        await Task.Delay(_replyDelayMs);
                    }

                    await stream.WriteAsync(OkReply, 0, OkReply.Length);
                }
            }
        }

        private static async Task<string[]?> ReadCommandAsync(NetworkStream stream)
        {
            string? header = await ReadLineAsync(stream);
            if (header is null || !header.StartsWith('*') || !int.TryParse(header[1..], out int count))
            {
                return null;
            }

            var args = new string[count];
            for (int i = 0; i < count; i++)
            {
                string? lengthLine = await ReadLineAsync(stream);
                if (lengthLine is null || !lengthLine.StartsWith('$') || !int.TryParse(lengthLine[1..], out int length))
                {
                    return null;
                }

                byte[] payload = new byte[length + 2];
                int read = 0;
                while (read < payload.Length)
                {
                    int got = await stream.ReadAsync(payload.AsMemory(read, payload.Length - read));
                    if (got == 0)
                    {
                        return null;
                    }

                    read += got;
                }

                args[i] = Encoding.UTF8.GetString(payload, 0, length);
            }

            return args;
        }

        private static async Task<string?> ReadLineAsync(NetworkStream stream)
        {
            var buffer = new MemoryStream();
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
                    int length = previous == '\r' ? Math.Max(0, (int)buffer.Length - 1) : (int)buffer.Length;
                    return Encoding.UTF8.GetString(buffer.ToArray(), 0, length);
                }

                buffer.WriteByte((byte)current);
                previous = current;
            }
        }

        public void Dispose()
        {
            _stop.Cancel();
            _listener.Stop();
        }
    }

    /// <summary>
    /// 独占连接只读了半条回复就失败时，必须判死而不是放回空闲池：
    /// 池的接纳判据只看 socket 是否还连着，看不出协议已错帧，下一位借用者会拿到从中间开始的流。
    /// （反向验证：把 SendResultSync/SendResultAsync 的 FailAll 摘掉，本用例稳定失败。）
    /// </summary>
    [Fact]
    public async Task half_read_reply_faults_the_exclusive_connection_instead_of_pooling_it()
    {
        using FakeRedis fake = new(dropAtCommandIndex: -1, malformedAtCommandIndex: 2);
        await using var client = QuickRedisClient.Standalone(fake.ConnectionString);

        // 第 1 条正常，第 2 条收到半条回复（走独占租用的同步直通），第 3 条必须仍然干净
        Assert.Equal("OK", client.Sync.Execute(string.Empty, false, "PING").AsValue().ToString());
        await Assert.ThrowsAnyAsync<Exception>(async () =>
            await Task.Run(() => client.Sync.Execute(string.Empty, false, "GET", "x")));

        Assert.Equal("OK", client.Sync.Execute(string.Empty, false, "PING").AsValue().ToString());
        Assert.Equal(3, fake.Received);
    }

    /// <summary>
    /// XPENDING 摘要 / XAUTOCLAIM 收到结构异常的短回复时必须抛，不能返回"没有待办 / 已扫完"：
    /// 消费者循环按游标和条数决定要不要继续，静默的空结果等于丢消息。
    /// </summary>
    [Fact]
    public async Task malformed_xpending_summary_is_an_error_not_an_empty_result()
    {
        // 两条面各用一个假服务器：共用一个的话，命令序号会被前一次调用推走，注入点就不确定了
        using FakeRedis asyncFake = new(dropAtCommandIndex: -1, shortReplyAtCommandIndex: 1);
        await using (QuickRedisClient client = QuickRedisClient.Standalone(asyncFake.ConnectionString))
        {
            RedisException asyncError = await Assert.ThrowsAsync<RedisException>(async () => await client.XPendingAsync("s", "g"));
            Assert.Contains("结构异常", asyncError.Message, StringComparison.Ordinal);
        }

        using FakeRedis syncFake = new(dropAtCommandIndex: -1, shortReplyAtCommandIndex: 1);
        await using (QuickRedisClient client = QuickRedisClient.Standalone(syncFake.ConnectionString))
        {
            RedisException syncError = Assert.Throws<RedisException>(() => client.Sync.XPending("s", "g"));
            Assert.Contains("结构异常", syncError.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task malformed_xautoclaim_reply_is_an_error_not_a_drained_cursor()
    {
        using FakeRedis asyncFake = new(dropAtCommandIndex: -1, shortReplyAtCommandIndex: 1);
        await using (QuickRedisClient client = QuickRedisClient.Standalone(asyncFake.ConnectionString))
        {
            // 当成"游标已归零、没有条目"的话，消费者循环会就此收工并静默丢掉待认领的消息
            RedisException asyncError = await Assert.ThrowsAsync<RedisException>(async () =>
                await client.XAutoClaimAsync("s", "g", "c", 0, "0-0"));
            Assert.Contains("结构异常", asyncError.Message, StringComparison.Ordinal);
        }

        using FakeRedis syncFake = new(dropAtCommandIndex: -1, shortReplyAtCommandIndex: 1);
        await using (QuickRedisClient client = QuickRedisClient.Standalone(syncFake.ConnectionString))
        {
            RedisException syncError = Assert.Throws<RedisException>(() => client.Sync.XAutoClaim("s", "g", "c", 0, "0-0"));
            Assert.Contains("结构异常", syncError.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task pipeline_read_failure_faults_all_exclusive_overloads()
    {
        byte[] batch = RespWriter.EncodeBatch([["PING"], ["PING"]]);
        byte[][] commands = [RespWriter.Encode("PING"), RespWriter.Encode("PING")];

        using FakeRedis asyncBatchFake = new(dropAtCommandIndex: 2);
        await using (RedisConnection connection = new(RedisEndPoint.Parse(asyncBatchFake.ConnectionString)))
        {
            await connection.ConnectAsync();
            await Assert.ThrowsAsync<EndOfStreamException>(() =>
                connection.SendPipelineResultsAsync(batch, 2).AsTask());
            Assert.True(connection.IsFaulted);
        }

        using FakeRedis asyncListFake = new(dropAtCommandIndex: 2);
        await using (RedisConnection connection = new(RedisEndPoint.Parse(asyncListFake.ConnectionString)))
        {
            await connection.ConnectAsync();
            await Assert.ThrowsAsync<EndOfStreamException>(() =>
                connection.SendPipelineResultsAsync(commands).AsTask());
            Assert.True(connection.IsFaulted);
        }

        using FakeRedis syncFake = new(dropAtCommandIndex: 2);
        await using (RedisConnection connection = new(RedisEndPoint.Parse(syncFake.ConnectionString)))
        {
            await connection.ConnectAsync();
            Assert.Throws<EndOfStreamException>(() => connection.SendPipelineResultsSync(batch, 2));
            Assert.True(connection.IsFaulted);
        }
    }

    [Fact]
    public async Task default_policy_resends_write_so_server_sees_it_twice()
    {
        using FakeRedis fake = new(dropAtCommandIndex: 1);
        await using var client = QuickRedisClient.Standalone(fake.ConnectionString);
        Assert.True(client.RetryWritesOnDisconnect);

        // 第一条命令的回复被吞掉 → 客户端换连接重发 → 服务器收到两次，写因此二次生效。
        Assert.True(await client.SetAsync("k", "v"));
        Assert.Equal(2, fake.Received);
        // 不只是"两帧到达"，而是同一条写到了两次
        Assert.Equal(new[] { "SET", "SET" }, fake.ReceivedVerbs);
    }

    [Fact]
    public async Task disabled_write_retry_throws_and_never_resends()
    {
        using FakeRedis fake = new(dropAtCommandIndex: 1);
        RedisOptions options = RedisOptions.Standalone(fake.ConnectionString);
        options.RetryWritesOnDisconnect = false;
        await using var client = QuickRedisClient.Create(options);
        Assert.False(client.RetryWritesOnDisconnect);

        RedisException error = await Assert.ThrowsAsync<RedisException>(async () => await client.SetAsync("k", "v"));
        Assert.Contains("未自动重发", error.Message, StringComparison.Ordinal);

        // 没有第二次到达：至少一次的重复生效被策略挡掉了
        Assert.Equal(1, fake.Received);
        Assert.Equal(new[] { "SET" }, fake.ReceivedVerbs);
    }

    /// <summary>
    /// 两面统一发 HSET：HMSET 自 Redis 4.0 起废弃（精简发行版会移除），
    /// 且同步面曾因发 HMSET 而拿不到"新增字段数"的回复形状。活库上两个命令字都可用，
    /// 所以只能靠假服务器记录实际命令词来钉住这条。
    /// </summary>
    [Fact]
    public async Task hmset_sends_hset_on_both_surfaces()
    {
        using FakeRedis fake = new(dropAtCommandIndex: -1);
        await using var client = QuickRedisClient.Standalone(fake.ConnectionString);
        var fields = new Dictionary<string, RedisValueInput> { ["f1"] = "v1", ["f2"] = "v2" };

        await client.HMSetAsync("h", fields);
        client.Sync.HMSet("h", new Dictionary<string, string> { ["f3"] = "v3" });

        Assert.Equal(new[] { "HSET", "HSET" }, fake.ReceivedVerbs);
    }

    [Fact]
    public async Task reads_still_retry_even_when_write_retry_is_disabled()
    {
        using FakeRedis fake = new(dropAtCommandIndex: 1);
        RedisOptions options = RedisOptions.Standalone(fake.ConnectionString);
        options.RetryWritesOnDisconnect = false;
        await using var client = QuickRedisClient.Create(options);

        // 读命令重发无副作用，策略关掉也照旧重试
        RedisValue value = await client.GetAsync("k");
        Assert.Equal("OK", value.ToString());
        Assert.Equal(2, fake.Received);
        Assert.Equal(new[] { "GET", "GET" }, fake.ReceivedVerbs);
    }

    /// <summary>
    /// 回归（审查 #1）：热路径首次断连失败已被消费掉一次尝试，冷路径最多只能再发 3 次；
    /// 旧实现从 4 次尝试重新起算，最坏总尝试次数变成 5 次。
    /// </summary>
    [Fact]
    public async Task disconnect_retry_budget_never_exceeds_four_total_attempts()
    {
        using FakeRedis fake = new(dropAtCommandIndex: -1, dropAllCommands: true);
        await using var client = QuickRedisClient.Standalone(fake.ConnectionString);

        RedisException error = await Assert.ThrowsAsync<RedisException>(async () => await client.GetAsync("k"));
        Assert.Contains("重试次数已用尽", error.Message, StringComparison.Ordinal);
        Assert.Equal(4, fake.Received);
    }

    /// <summary>
    /// 回归（审查 #2）：并发取消与高频复用交错时，旧租约的取消回调不得毒化后续同连接命令；
    /// 回池对象若提前复用或代际判断失效，后续命令会误抛 OperationCanceledException 或回复错配。
    /// </summary>
    [Fact]
    public async Task cancelled_waits_do_not_poison_reused_pending_commands()
    {
        using FakeRedis fake = new(dropAtCommandIndex: -1, replyDelayMs: 1);
        await using var client = QuickRedisClient.Standalone(fake.ConnectionString.Replace("maxPoolSize=4", "maxPoolSize=1"));

        int cancelled = 0;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(worker => Task.Run(async () =>
        {
            for (int i = 0; i < 40; i++)
            {
                using var cts = new CancellationTokenSource();
                ValueTask<RedisValue> pending = client.GetAsync($"k:{worker}:{i}", cts.Token);
                if ((i & 1) == 0)
                {
                    cts.Cancel();
                }

                try
                {
                    Assert.Equal("OK", (await pending).ToString());
                }
                catch (OperationCanceledException)
                {
                    Interlocked.Increment(ref cancelled);
                }

                // 紧跟在被取消/完成的命令之后复用同一条共享连接，后续无令牌命令必须正常完成。
                Assert.Equal("OK", (await client.GetAsync($"ok:{worker}:{i}")).ToString());
            }
        })));

        Assert.True(cancelled > 0, "至少应有一次等待被取消以覆盖复用路径");
    }
}
