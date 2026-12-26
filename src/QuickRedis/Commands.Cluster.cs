using System.Globalization;
using System.Runtime.CompilerServices;
using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- 集群感知的键空间遍历 ---------------------------------------------------------------
    // SCAN/KEYS/DBSIZE/INFO 在 Redis 里都是节点本地命令：集群下既有 ScanAsync 只打到一个节点。
    // 这里按主节点扇出，逐个节点走完自己的游标，合并成一次完整遍历。

    /// <summary>
    /// 遍历整个键空间（集群下自动扇出到全部主节点）。type 为 SCAN TYPE 过滤（Redis 6.0+，7.4 的 COMMAND DOCS 亦标注 6.0.0；5.0.14 会报 syntax error）。
    /// 游标按节点独立推进；遍历期间键空间变化仍遵循 SCAN 的弱保证（可能重复/漏掉并发增删的键）。
    /// </summary>
    public async IAsyncEnumerable<string> ScanKeysAsync(
        string? match = null,
        long count = 100,
        string? type = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default
    )
    {
        ThrowIfDisposed();
        IReadOnlyList<RedisConnectionPool> masters = await _router.ResolveAllMastersAsync(cancellationToken);
        foreach (RedisConnectionPool pool in masters)
        {
            long cursor = 0;
            do
            {
                (long next, RedisValue[] items) = ParseScanReply(
                    await pool.SendAsync(BuildKeyScanArgs(cursor, match, count, type), cancellationToken));
                foreach (RedisValue item in items)
                {
                    yield return item.ToString();
                }

                cursor = next;
            }
            while (cursor != 0);
        }
    }

    /// <summary>ScanKeysAsync 的收集版（一次性拿到全部键）。各主节点并行 SCAN：总时长取决于最慢的节点，而不是各节点之和。</summary>
    public async ValueTask<string[]> ScanKeysAllAsync(
        string? match = null,
        long count = 100,
        string? type = null,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfDisposed();
        IReadOnlyList<RedisConnectionPool> masters = await _router.ResolveAllMastersAsync(cancellationToken);
        List<string>[] perMaster = await Task.WhenAll(
            masters.Select(pool => ScanPoolKeysAsync(pool, match, count, type, cancellationToken))
        );
        string[] keys = new string[perMaster.Sum(list => list.Count)];
        int offset = 0;
        foreach (List<string> list in perMaster)
        {
            list.CopyTo(keys, offset);
            offset += list.Count;
        }

        return keys;
    }

    private static async Task<List<string>> ScanPoolKeysAsync(
        RedisConnectionPool pool,
        string? match,
        long count,
        string? type,
        CancellationToken cancellationToken
    )
    {
        var keys = new List<string>();
        long cursor = 0;
        do
        {
            (long next, RedisValue[] items) = ParseScanReply(
                await pool.SendAsync(BuildKeyScanArgs(cursor, match, count, type), cancellationToken));
            foreach (RedisValue item in items)
            {
                keys.Add(item.ToString());
            }

            cursor = next;
        }
        while (cursor != 0);

        return keys;
    }

    /// <summary>同步版全键空间遍历（集群下扇出到全部主节点，逐节点独占连接同步 I/O）。</summary>
    public string[] ScanKeys(string? match = null, long count = 100, string? type = null, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        IReadOnlyList<RedisConnectionPool> masters = Task.Run(
            async () => await _router.ResolveAllMastersAsync(cancellationToken)).GetAwaiter().GetResult();

        var keys = new List<string>();
        foreach (RedisConnectionPool pool in masters)
        {
            long cursor = 0;
            do
            {
                RedisConnection connection = pool.RentSync(cancellationToken);
                try
                {
                    (long next, RedisValue[] items) = ParseScanReply(connection.SendResultSync(
                        RespWriter.Encode(BuildKeyScanArgs(cursor, match, count, type)), cancellationToken));
                    foreach (RedisValue item in items)
                    {
                        keys.Add(item.ToString());
                    }

                    cursor = next;
                }
                finally
                {
                    pool.ReturnSync(connection);
                }
            }
            while (cursor != 0);
        }

        return [.. keys];
    }

    /// <summary>
    /// 按槽执行（CLUSTER COUNTKEYSINSLOT / GETKEYSINSLOT 这类节点本地命令必须打到持有该槽的节点，
    /// 按空键路由会随机落点，结果只反映那一个节点）。MOVED 时刷新拓扑重试一次。
    /// </summary>
    internal async ValueTask<RedisResult> ExecuteBySlotResultAsync(string[] arguments, int slot, bool write, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        for (int attempt = 0; attempt < 2; attempt++)
        {
            RedisConnectionPool pool = await _router.ResolveAsync(write, slot, cancellationToken);
            try
            {
                return await pool.SendAsync(arguments, cancellationToken);
            }
            catch (RedisServerException ex) when (attempt == 0 && TryParseRedirect(ex.RedisMessage, out _, out _, out _))
            {
                await _router.RefreshAsync(cancellationToken);
            }
        }

        throw new RedisException("按槽命令重试次数已用尽");
    }

    internal RedisResult ExecuteBySlotSync(string[] arguments, int slot, bool write, CancellationToken cancellationToken)
    {
        for (int attempt = 0; attempt < 2; attempt++)
        {
            RedisConnectionPool pool = ResolvePoolSync(write, slot, cancellationToken);
            RedisConnection connection;
            try
            {
                connection = pool.RentSync(cancellationToken);
            }
            catch (ObjectDisposedException) when (attempt == 0)
            {
                // 拓扑刷新替换了池：重新解析一次，避免把 ODE 直接抛给调用方。
                continue;
            }

            try
            {
                return connection.SendResultSync(RespWriter.Encode(arguments), cancellationToken);
            }
            catch (RedisServerException ex) when (attempt == 0 && TryParseRedirect(ex.RedisMessage, out _, out _, out _))
            {
                // 与异步版一致：MOVED/ASK 时刷新拓扑后重试一次。
                Task.Run(async () => await _router.RefreshAsync(cancellationToken)).GetAwaiter().GetResult();
            }
            finally
            {
                pool.ReturnSync(connection);
            }
        }

        throw new RedisException("按槽命令重试次数已用尽");
    }

    internal static string[] BuildKeyScanArgs(long cursor, string? match, long count, string? type)
    {
        var args = StackArgs.Of<string>("SCAN", cursor.ToString(CultureInfo.InvariantCulture));
        if (match is not null)
        {
            args.Add("MATCH");
            args.Add(match);
        }

        if (count > 0)
        {
            args.Add("COUNT");
            args.Add(count.ToString(CultureInfo.InvariantCulture));
        }

        if (!string.IsNullOrEmpty(type))
        {
            args.Add("TYPE");
            args.Add(type);
        }

        return args.Written.ToArray();
    }

    // ---- CLUSTER 子命令 ---------------------------------------------------------------------

    /// <summary>CLUSTER SLOTS：槽区间与主从端点（嵌套数组）。</summary>
    public ValueTask<RedisResult> ClusterSlotsAsync(CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["CLUSTER", "SLOTS"], string.Empty, false, false, cancellationToken);

    /// <summary>CLUSTER SHARDS（Redis 7.0+）：按分片组织的节点信息。</summary>
    public ValueTask<RedisResult> ClusterShardsAsync(CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["CLUSTER", "SHARDS"], string.Empty, false, false, cancellationToken);

    /// <summary>CLUSTER KEYSLOT：键所属槽（服务器真值，可用于校验客户端槽位计算）。</summary>
    public async ValueTask<long> ClusterKeySlotAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["CLUSTER", "KEYSLOT", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>CLUSTER COUNTKEYSINSLOT：按槽路由到持有该槽的节点（该命令是节点本地的，随机节点只会返回它自己的份额）。</summary>
    public async ValueTask<long> ClusterCountKeysInSlotAsync(int slot, CancellationToken cancellationToken = default) =>
        (await ExecuteBySlotResultAsync(["CLUSTER", "COUNTKEYSINSLOT", slot.ToString(CultureInfo.InvariantCulture)], slot, false, cancellationToken)).AsValue().ToInt64();

    /// <summary>CLUSTER GETKEYSINSLOT：按槽路由到持有该槽的节点。</summary>
    public async ValueTask<RedisValue[]> ClusterGetKeysInSlotAsync(int slot, long count, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteBySlotResultAsync(
            ["CLUSTER", "GETKEYSINSLOT", slot.ToString(CultureInfo.InvariantCulture), count.ToString(CultureInfo.InvariantCulture)],
            slot,
            false,
            cancellationToken
        );
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>CLUSTER REPLICAS：列出某主节点的副本。</summary>
    public async ValueTask<RedisValue[]> ClusterReplicasAsync(string nodeId, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["CLUSTER", "REPLICAS", nodeId], string.Empty, false, false, cancellationToken);
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>CLUSTER MYID：本节点 ID。</summary>
    public async ValueTask<RedisValue> ClusterMyIdAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["CLUSTER", "MYID"], string.Empty, cancellationToken: cancellationToken);

    // ---- 分片 Pub/Sub（Redis 7.0+）----------------------------------------------------------
    // 分片频道按槽路由到持有该槽的节点，因此 SPUBLISH 必须带 key 定槽；
    // SSUBSCRIBE 需要常驻连接且订阅者要按槽分布，属订阅者改造，暂只提供发布与查询。

    /// <summary>SPUBLISH：向分片频道发布，返回接收者数（按 channel 定槽）。</summary>
    public async ValueTask<long> SPublishAsync(string channel, string message, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SPUBLISH", channel, message], channel, true, cancellationToken)).ToInt64();

    /// <summary>PUBSUB SHARDCHANNELS：列出活跃分片频道。</summary>
    public async ValueTask<RedisValue[]> PubSubShardChannelsAsync(string? pattern = null, CancellationToken cancellationToken = default)
    {
        string[] args = pattern is null ? ["PUBSUB", "SHARDCHANNELS"] : ["PUBSUB", "SHARDCHANNELS", pattern];
        RedisResult result = await ExecuteResultAsync(args, string.Empty, false, false, cancellationToken);
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>PUBSUB SHARDNUMSUB：分片频道订阅者数（扁平 频道/数量 数组）。</summary>
    public ValueTask<RedisResult> PubSubShardNumSubAsync(IEnumerable<string> channels, CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["PUBSUB", "SHARDNUMSUB", .. channels], string.Empty, false, false, cancellationToken);

    /// <summary>PUBSUB NUMPAT：活跃模式订阅数。</summary>
    public async ValueTask<long> PubSubNumPatAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["PUBSUB", "NUMPAT"], string.Empty, cancellationToken: cancellationToken)).ToInt64();
}
