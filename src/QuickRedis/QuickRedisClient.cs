using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

/// <summary>
/// QuickRedis 客户端：支持单机、哨兵、集群、主从四种拓扑，完整命令集，AOT 友好。
/// </summary>
public sealed partial class QuickRedisClient : IRedisClient, ISyncRedisClient, IRedisSerializationProvider, IDisposable
{
    private readonly ITopologyRouter _router;
    private readonly bool _ownsRouter;
    private int _disposed;

    private QuickRedisClient(ITopologyRouter router, bool ownsRouter = true)
    {
        _router = router;
        _ownsRouter = ownsRouter;
    }

    /// <summary>当前客户端的拓扑类型</summary>
    public RedisTopology Topology { get; private init; }

    /// <summary>对象→字节的序列化委托</summary>
    public RedisSerializeDelegate Serialize { get; private init; } = DefaultRedisSerializer.Serialize;

    /// <summary>字节→对象的反序列化委托</summary>
    public RedisDeserializeDelegate Deserialize { get; private init; } = DefaultRedisSerializer.Deserialize;

    /// <summary>断连时是否重发写命令（来自 <see cref="RedisOptions.RetryWritesOnDisconnect"/>）。</summary>
    public bool RetryWritesOnDisconnect { get; private init; } = true;

    /// <summary>分布式锁争用退避的起点（毫秒，来自 <see cref="RedisOptions.LockRetryBase"/>）。</summary>
    internal double LockRetryBaseMs { get; private init; } = 2;

    /// <summary>分布式锁争用退避的上限（毫秒，来自 <see cref="RedisOptions.LockRetryMax"/>）。</summary>
    internal double LockRetryMaxMs { get; private init; } = 50;

    /// <summary>
    /// 断连重发判定：读命令总是重发；写命令只在策略允许时重发，否则把"可能已生效"的处境交回调用方。
    /// </summary>
    private bool MayResendOnDisconnect(bool write) => !write || RetryWritesOnDisconnect;

    private static RedisException WriteRetrySuppressed(Exception cause) =>
        new(
            "连接断开且写命令未自动重发（RedisRetryWritesOnDisconnect=false，避免二次生效）：" +
            "该命令可能已在服务器生效，请由调用方按幂等性决定是否重试。" +
            $"原始错误：{cause.GetType().Name}");

    /// <summary>诊断：拓扑路由器（内部测试观测连接池状态用）。</summary>
    internal ITopologyRouter RouterForDiagnostics => _router;

    /// <summary>
    /// 故障切换自愈的最小刷新间隔（毫秒）。切换风暴里成百上千条失败写不能各自去问哨兵，
    /// 但一次刷新只是一条连接加两三条命令，150ms 的间隔足以让紧随其后的命令直接落到新主。
    /// </summary>
    private const int FailoverRefreshThrottleMs = 150;

    private long _lastFailoverRefreshMs;

    /// <summary>
    /// 释放之后的命令必须当场失败：路由器被释放后 ResolveAsync 会把拓扑整份重建，
    /// 新池再没人持有（二次释放又被幂等门挡掉），等于每发一条命令漏一批 socket 与清扫定时器。
    /// </summary>
    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

    /// <summary>
    /// 哨兵/集群把主切走之后，我们手里的拓扑还是旧的：写打到刚被降级的旧主就会得
    /// <c>-READONLY You can't write against a read only replica.</c>。这条错误一定意味着
    /// **命令没有生效**，所以刷新拓扑后重试是安全的。
    /// </summary>
    private static bool IsFailoverReadOnlyError(string message) =>
        message.StartsWith("READONLY", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// 故障切换自愈：强制刷新一次拓扑，返回是否真的刷新了（被节流或不适用则返回 false）。
    /// 只靠时效窗自愈的话，实测在哨兵已经报出新主之后仍会连写上百次失败、6–8 秒才通。
    /// </summary>
    private async ValueTask<bool> TryRefreshAfterFailoverAsync(CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (_router is not (SentinelRouter or ClusterRouter))
        {
            return false;
        }

        long now = Environment.TickCount64;
        if (Interlocked.Read(ref _lastFailoverRefreshMs) is long last && last != 0 && now - last < FailoverRefreshThrottleMs)
        {
            return false;
        }

        // 先占时间戳再刷新：并发失败的命令据此跳过，不会一起涌向哨兵
        Interlocked.Exchange(ref _lastFailoverRefreshMs, now);
        await _router.RefreshAsync(cancellationToken);
        return true;
    }

    /// <summary>同步命令视图（独占连接真同步 I/O，共用连接池）。</summary>
    public ISyncRedisClient Sync => this;

    /// <summary>
    /// 服务/管理命令的判定：路由键为空即命令是节点本地的
    /// （INFO / CONFIG / DBSIZE / SCAN / SCRIPT / FUNCTION / PUBSUB / CLIENT / CLUSTER / MEMORY / ACL …）。
    /// 这类命令交给副本或随机节点应答只会得到局部答案（实测主从拓扑下 InfoAsync 连续 8 次都由副本回答，
    /// 集群下 DbSize 只反映槽 0 节点），所以一律按**主节点**解析。
    /// 断连重发策略仍然只看 write，不受这条影响。
    /// </summary>
    private static bool ServiceRouted(string key) => key.Length == 0;

    /// <summary>
    /// 同步解析连接池：缓存就绪直接返回；需要异步发现时回退 Task.Run + 异步解析（罕见路径）。
    /// </summary>
    internal RedisConnectionPool ResolvePoolSync(bool write, int slot, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        if (_router.TryResolveSync(write, slot, cancellationToken, out RedisConnectionPool? pool))
        {
            return pool!;
        }

        return Task.Run(async () => await _router.ResolveAsync(write, slot, cancellationToken))
            .GetAwaiter()
            .GetResult();
    }

    /// <summary>同步管道（独占连接一次写出、顺序直读 N 条）。</summary>
    internal RedisResult[] PipelineSync(IReadOnlyList<string[]> commands, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(commands);
        if (commands.Count == 0)
        {
            return [];
        }

        // 只有集群按首个命令的键定槽；其余拓扑不看槽位，省掉每条管道的 UTF-8 编码 + CRC16。
        // 首个命令为 null 时留到 MeasureBatch 统一抛 ArgumentNullException（不在这里解引用）。
        int slot = Topology == RedisTopology.Cluster && commands[0] is { Length: > 1 } first ? ComputeSlot(first[1]) : 0;
        int batchLength = RespWriter.MeasureBatch(commands);
        byte[] batch = ArrayPool<byte>.Shared.Rent(batchLength);
        try
        {
            int written = RespWriter.EncodeBatchInto(batch, commands);
            for (int attempt = 0; attempt < 4; attempt++)
            {
                RedisConnectionPool? pool = null;
                RedisConnection? connection = null;
                try
                {
                    // 解析/租用纳入重试：拓扑刷新后旧池抛 ODE、连接建立抛 SocketException 都应重试。
                    pool = ResolvePoolSync(true, slot, cancellationToken);
                    connection = pool.RentSync(cancellationToken);
                    return connection.SendPipelineResultsSync(batch.AsSpan(0, written), commands.Count, cancellationToken);
                }
                catch (RedisServerException ex) when (
                    attempt == 0
                    && TryParseRedirect(ex.RedisMessage, out char kind, out int redirectedSlot, out string endpoint)
                    && kind == 'M'
                )
                {
                    // 与异步管道一致：MOVED 时刷新拓扑后整批重试一次。
                    Task.Run(async () => await _router.HandleRedirectAsync(
                        new RedisRedirectException(kind, redirectedSlot, endpoint),
                        cancellationToken)).GetAwaiter().GetResult();
                    slot = redirectedSlot;
                    continue;
                }
                catch (RedisServerException)
                {
                    // 错误回复已完整读取，连接健康：直接抛给调用方。
                    throw;
                }
                catch (Exception ex) when (connection is null && ex is (EndOfStreamException or ObjectDisposedException or TimeoutException))
                {
                    // 尚未租到连接，命令一个字节都没写出：重试安全，不受写重发开关限制。
                    continue;
                }
                catch (Exception ex) when (ex is EndOfStreamException or ObjectDisposedException)
                {
                    connection?.DisposeSync();

                    // 整批管道按写处理：批内可能含 INCR/LPUSH，重发即可能二次生效。
                    if (!MayResendOnDisconnect(true))
                    {
                        throw WriteRetrySuppressed(ex);
                    }

                    continue;
                }
                catch (SocketException) when (connection is null)
                {
                    // 连接建立阶段失败，尚未写出任何字节：重试安全。
                    continue;
                }
                catch
                {
                    // 取消/解析异常可能留下半条未读回复：丢弃连接，不能带回连接池。
                    connection?.DisposeSync();
                    throw;
                }
                finally
                {
                    if (connection is not null)
                    {
                        pool!.ReturnSync(connection);
                    }
                }
            }

            throw new RedisException("Redis 请求重试次数已用尽");
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(batch);
        }
    }

    /// <summary>按 RedisOptions 构造客户端（四种拓扑的统一入口）</summary>
    public static QuickRedisClient Create(RedisOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        RedisSerializeDelegate serialize =
            options.Serialize ?? throw new ArgumentException("Serialize 委托不能为 null", nameof(options));
        RedisDeserializeDelegate deserialize =
            options.Deserialize ?? throw new ArgumentException("Deserialize 委托不能为 null", nameof(options));

        if (options.Topology == RedisTopology.Cluster
            && (options.Primary.Database != 0 || options.Replicas.Any(r => r.Database != 0)))
        {
            // 集群节点只有 db0 且直接拒绝 SELECT（"SELECT is not allowed in cluster mode"），
            // 带 defaultDatabase 会在握手阶段失败，故入口即报错，不留到连上才发现。
            throw new ArgumentException(
                "集群模式只支持 db0：请把 defaultDatabase 设为 0（Redis 集群节点会拒绝 SELECT）。",
                nameof(options));
        }

        options.Primary.Validate("Primary");
        foreach (RedisEndPoint replica in options.Replicas)
        {
            replica.Validate("Replicas");
        }

        if (options.LockRetryBase <= TimeSpan.Zero || options.LockRetryMax < options.LockRetryBase)
        {
            throw new ArgumentException(
                "LockRetryBase 必须为正，且 LockRetryMax 不能小于 LockRetryBase。",
                nameof(options)
            );
        }

        ITopologyRouter router = options.Topology switch
        {
            RedisTopology.Standalone => new StandaloneRouter(new RedisConnectionPool(options.Primary)),
            RedisTopology.MasterReplica => new MasterReplicaRouter(
                new RedisConnectionPool(options.Primary),
                options.Replicas.Select(r => new RedisConnectionPool(r)).ToArray()
            ),
            RedisTopology.Sentinel => CreateSentinelRouter(options),
            RedisTopology.Cluster => new ClusterRouter(
                options.Primary,
                options.Replicas.Count > 0 ? options.Replicas : [options.Primary]
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(options))
        };

        return new QuickRedisClient(router)
        {
            Topology = options.Topology,
            Serialize = serialize,
            Deserialize = deserialize,
            RetryWritesOnDisconnect = options.RetryWritesOnDisconnect,
            LockRetryBaseMs = options.LockRetryBase.TotalMilliseconds,
            LockRetryMaxMs = options.LockRetryMax.TotalMilliseconds
        };
    }

    /// <summary>单机拓扑构造入口</summary>
    public static QuickRedisClient Standalone(string connectionString) =>
        Create(RedisOptions.Standalone(connectionString));

    /// <summary>主从拓扑构造入口</summary>
    public static QuickRedisClient MasterReplica(string master, params string[] replicas) =>
        Create(RedisOptions.MasterReplica(master, replicas));

    /// <summary>哨兵拓扑构造入口</summary>
    public static QuickRedisClient Sentinel(string masterName, params string[] sentinels) =>
        Create(RedisOptions.Sentinel(masterName, sentinels));

    /// <summary>集群拓扑构造入口</summary>
    public static QuickRedisClient Cluster(params string[] nodes) =>
        Create(RedisOptions.Cluster(nodes));

    private static SentinelRouter CreateSentinelRouter(RedisOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.SentinelMasterName) || options.Sentinels.Count == 0)
        {
            throw new ArgumentException("哨兵拓扑需要 SentinelMasterName 与至少一个哨兵端点", nameof(options));
        }

        RedisEndPoint[] sentinels = options.Sentinels.Select(RedisEndPoint.Parse).ToArray();
        return new SentinelRouter(options.SentinelMasterName, sentinels, options.Primary);
    }

    // ---- 执行管线 ----------------------------------------------------------------------

    /// <summary>
    /// 异步面统一入口：参数以数组传入（集合表达式 / params 调用点本来就产出一个数组）。
    /// 阻塞路径不留数组（直接编码）；非阻塞路径要把它留在堆上——重定向/故障切换重试靠它重新编码。
    /// </summary>
    private ValueTask<RedisResult> ExecuteResultAsync(
        string[] arguments,
        string key,
        bool write = false,
        bool blocking = false,
        CancellationToken cancellationToken = default
    ) => blocking
        ? ExecuteEncodedAsync(RespWriter.Encode(arguments), key, write, true, cancellationToken)
        : ExecuteEncodedMultiplexedAsync(arguments, null, key, write, cancellationToken);

    /// <summary>
    /// 异步面的栈上参数入口（<see cref="StackArgs{T}"/> 拼好的参数）：这里一次拷成精确大小的数组。
    /// 故意不与 <see cref="ExecuteResultAsync(string[], string, bool, bool, CancellationToken)"/> 同名——
    /// 集合表达式在"数组 / span"两个重载之间优先选 span，同名会让所有集合表达式调用点多拷一次。
    /// </summary>
    private ValueTask<RedisResult> ExecuteResultSpanAsync(
        scoped ReadOnlySpan<string> arguments,
        string key,
        bool write = false,
        bool blocking = false,
        CancellationToken cancellationToken = default
    ) => blocking
        ? ExecuteEncodedAsync(RespWriter.Encode(arguments), key, write, true, cancellationToken)
        : ExecuteEncodedMultiplexedAsync(arguments.ToArray(), null, key, write, cancellationToken);

    /// <summary>二进制安全的原始命令直通（异步面公开入口，与同步面 ExecuteInputs 对应）。</summary>
    public ValueTask<RedisResult> ExecuteInputsAsync(
        string key,
        bool write,
        CancellationToken cancellationToken,
        params RedisValueInput[] arguments
    )
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return ExecuteEncodedMultiplexedAsync(null, arguments, key, write, cancellationToken);
    }

    /// <summary>栈上编码命令的上限：小命令直接写进栈缓冲，不为发送再分配一块 byte[]。</summary>
    private const int StackEncodedCommandLimit = 512;

    internal RedisResult ExecuteResultSync(
        scoped ReadOnlySpan<string> arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default,
        bool blocking = false
    )
    {
        int needed = RespWriter.Measure(arguments);
        if (needed <= StackEncodedCommandLimit)
        {
            Span<byte> command = stackalloc byte[needed];
            RespWriter.EncodeInto(command, arguments);
            return ExecuteEncodedSync(command, key, write, blocking, cancellationToken);
        }

        byte[] heap = new byte[needed];
        RespWriter.EncodeInto(heap, arguments);
        return ExecuteEncodedSync(heap, key, write, blocking, cancellationToken);
    }

    /// <summary>
    /// 同步面的统一入口：参数以 span 传入，集合表达式实参在栈上拼装（零堆分配），变长展开照常落成数组。
    /// 此前每条命令都要先建一个 string[]（带可选项的命令还要先建 List 再展开）。
    /// </summary>
    internal RedisResult ExecuteInputsSync(
        string key,
        bool write,
        CancellationToken cancellationToken,
        scoped ReadOnlySpan<RedisValueInput> arguments
    )
    {
        int needed = RespWriter.MeasureInputs(arguments);
        if (needed <= StackEncodedCommandLimit)
        {
            Span<byte> command = stackalloc byte[needed];
            RespWriter.EncodeInputsInto(command, arguments);
            return ExecuteEncodedSync(command, key, write, false, cancellationToken);
        }

        byte[] heap = new byte[needed];
        RespWriter.EncodeInputsInto(heap, arguments);
        return ExecuteEncodedSync(heap, key, write, false, cancellationToken);
    }

    /// <summary>
    /// "固定头部 + 变长尾部"的同步执行（LPUSH / SADD / UNLINK / MGET 这类 params 或键数组命令）：
    /// 尾部拼进池化缓冲，不为整条参数再建一个数组。
    /// </summary>
    internal RedisResult ExecuteResultSync(
        scoped ReadOnlySpan<string> head,
        string[] tail,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default,
        bool blocking = false
    )
    {
        using var arguments = RentedArgs<string>.Rent(head.Length + tail.Length);
        for (int i = 0; i < head.Length; i++)
        {
            arguments.Add(head[i]);
        }

        for (int i = 0; i < tail.Length; i++)
        {
            arguments.Add(tail[i]);
        }

        return ExecuteResultSync(arguments.Written, key, write, cancellationToken, blocking);
    }

    /// <summary>同上，尾部是尚未物化的枚举（SMISMEMBER / ZMSCORE / GEOPOS 这类）；数组尾部的调用走上面的重载。</summary>
    internal RedisResult ExecuteResultSync(
        scoped ReadOnlySpan<string> head,
        IEnumerable<string> tail,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default,
        bool blocking = false
    )
    {
        using var arguments = RentedArgs<string>.Rent(head.Length + 8);
        for (int i = 0; i < head.Length; i++)
        {
            arguments.Add(head[i]);
        }

        foreach (string item in tail)
        {
            arguments.Add(item);
        }

        return ExecuteResultSync(arguments.Written, key, write, cancellationToken, blocking);
    }

    /// <summary>
    /// 异步面的栈上参数入口（RedisValueInput 参数）：这里一次拷成精确大小的数组——
    /// 异步重试路径需要把参数留在堆上，但不必为此先建 List 再展开（那是 List 对象、扩容、展开三次分配）。
    /// </summary>
    private ValueTask<RedisValue> ExecuteInputsSpanAsync(
        string key,
        bool write,
        CancellationToken cancellationToken,
        scoped ReadOnlySpan<RedisValueInput> arguments
    ) => ExecuteScalarInputsValueAsync(arguments.ToArray(), key, write, cancellationToken);

    private ValueTask<long> ExecuteInputsSpanInt64Async(
        string key,
        bool write,
        CancellationToken cancellationToken,
        scoped ReadOnlySpan<RedisValueInput> arguments
    ) => ExecuteScalarInputsInt64Async(arguments.ToArray(), key, write, cancellationToken);

    private ValueTask<bool> ExecuteInputsSpanBooleanAsync(
        string key,
        bool write,
        CancellationToken cancellationToken,
        scoped ReadOnlySpan<RedisValueInput> arguments
    ) => ExecuteScalarInputsBooleanAsync(arguments.ToArray(), key, write, cancellationToken);

    /// <summary>
    /// 同步命令：缓存就绪的拓扑走独占连接同步 I/O（零 Task.Run）；
    /// 需要异步发现/重定向的拓扑安全回退到 Task.Run + 异步路径。
    /// </summary>
    private RedisResult ExecuteEncodedSync(
        scoped ReadOnlySpan<byte> command,
        string key,
        bool write = false,
        bool blocking = false,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfDisposed();
        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        for (int attempt = 0; attempt < 4; attempt++)
        {
            if (!_router.TryResolveSync(write || ServiceRouted(key), slot, cancellationToken, out RedisConnectionPool? pool))
            {
                return ExecuteEncodedFallback(command, key, write, cancellationToken, blocking);
            }

            bool wantFallback = false;
            RedisConnection? connection = null;
            RedisConnectionPool rentedFrom = pool!;
            try
            {
                // 租用必须放在 try 里：故障切换期间刷新会替换掉整个池，
                // RentSync 这时抛的 ObjectDisposedException 若落在 try 之外，就绕过了下面的重试与回退。
                connection = rentedFrom.RentSync(cancellationToken);
                return connection.SendResultSync(command, cancellationToken, blocking);
            }
            catch (RedisServerException ex) when (TryParseRedirect(ex.RedisMessage, out _, out _, out _))
            {
                // 重定向涉及拓扑刷新/ASK 批量，交给异步路径统一处理。
                wantFallback = true;
            }
            catch (RedisServerException ex) when (write && IsFailoverReadOnlyError(ex.RedisMessage) && _router is (SentinelRouter or ClusterRouter))
            {
                // 打到刚被降级的旧主（命令确定未生效）：同步路径不做异步刷新，交给回退路径按新主重试。
                wantFallback = true;
            }
            catch (RedisServerException)
            {
                throw;
            }
            catch (EndOfStreamException)
            {
                connection?.DisposeSync();
                if (!MayResendOnDisconnect(write))
                {
                    throw WriteRetrySuppressed(new EndOfStreamException());
                }

                if (_router is SentinelRouter)
                {
                    // 主节点崩溃：旧池里的连接整批断开，回退路径会刷新拓扑并按新主重试。
                    wantFallback = true;
                }
            }
            catch (ObjectDisposedException)
            {
                // 刷新把这条命令所在的池换掉了（故障切换期间很常见）：与断连同一策略处置。
                connection?.DisposeSync();
                if (!MayResendOnDisconnect(write))
                {
                    throw WriteRetrySuppressed(new ObjectDisposedException(nameof(RedisConnectionPool)));
                }

                wantFallback = true;
            }
            catch
            {
                connection?.DisposeSync();
                throw;
            }
            finally
            {
                if (connection is not null)
                {
                    rentedFrom.ReturnSync(connection);
                }
            }

            if (wantFallback)
            {
                // 必须等上面的 finally 归还独占许可之后再进回退：回退路径里的阻塞命令还要再租一条连接，
                // 在 try 里直接 return 会同时占着两个许可，切换风暴里整池自锁。
                return ExecuteEncodedFallback(command, key, write, cancellationToken, blocking);
            }
        }

        throw new RedisException("Redis 请求重试次数已用尽");
    }

    private RedisResult ExecuteEncodedFallback(
        scoped ReadOnlySpan<byte> command,
        string key,
        bool write,
        CancellationToken cancellationToken,
        bool blocking = false
    )
    {
        // Task.Run 的闭包不能捕获 span：只有真的走重试回退才复制一次命令，热路径的命令缓冲仍留在栈上。
        byte[] owned = command.ToArray();
        return Task.Run(async () =>
            {
                SynchronizationContext.SetSynchronizationContext(null);
                // blocking 必须一起传下去：哨兵/集群的 TryResolveSync 在时效窗过期后一律返回 false，
                // 同步阻塞命令几乎总会走这条回退路；丢掉它就会被塞进共享多路复用连接，
                // 把该连接的读循环卡住整个阻塞时长（timeout 0 即永久）。
                return await ExecuteEncodedAsync(owned, key, write, blocking, cancellationToken).ConfigureAwait(false);
            })
            .GetAwaiter()
            .GetResult();
    }

    // 只有集群按 key 定槽；其余拓扑的路由不看槽位，不必每条命令都对 key 做一遍 UTF-8 编码 + CRC16。
    private static int ComputeSlot(string key)
    {
        if (key.Length <= 128)
        {
            Span<byte> stackKey = stackalloc byte[Encoding.UTF8.GetMaxByteCount(key.Length)];
            int written = Encoding.UTF8.GetBytes(key, stackKey);
            return RedisSlot.GetSlot(stackKey[..written]);
        }

        return RedisSlot.GetSlot(Encoding.UTF8.GetBytes(key));
    }

    /// <summary>
    /// 非阻塞热路径：参数列表直接进多路复用共享写缓冲编码（零中间 byte[]）；
    /// 重试/重定向/故障切换统一交给 <see cref="ExecuteRetryResultAsync"/>，不再复制一份重试决策。
    /// </summary>
    private async ValueTask<RedisResult> ExecuteEncodedMultiplexedAsync(
        string[]? stringArguments,
        RedisValueInput[]? inputArguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        ThrowIfDisposed();
        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        RedisConnectionPool pool = await _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);
        try
        {
            return stringArguments is not null
                ? await pool.SendAsync(stringArguments, cancellationToken)
                : await pool.SendAsync(inputArguments!, cancellationToken);
        }
        catch (Exception ex) when (ShouldRetry(ex, write))
        {
            byte[] command = stringArguments is not null
                ? RespWriter.Encode(stringArguments)
                : RespWriter.EncodeInputs(inputArguments!);
            return await ExecuteRetryResultAsync(ex, command, key, write, cancellationToken);
        }
    }

    /// <summary>
    /// 执行已编码的命令。普通命令走多路复用共享连接（并发请求合并写、单读循环分发）；
    /// 阻塞命令（BLPOP/BRPOP/XREAD BLOCK 等）走独占连接，避免阻塞读占住共享连接的应答队列。
    /// </summary>
    private async ValueTask<RedisResult> ExecuteEncodedAsync(
        byte[] command,
        string key,
        bool write = false,
        bool blocking = false,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfDisposed();
        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        return await ExecuteEncodedCoreAsync(
            command,
            key,
            slot,
            write,
            blocking,
            failoverRetried: false,
            maxAttempts: 4,
            cancellationToken
        );
    }

    private async ValueTask<RedisResult> ExecuteEncodedCoreAsync(
        byte[] command,
        string key,
        int slot,
        bool write,
        bool blocking,
        bool failoverRetried,
        int maxAttempts,
        CancellationToken cancellationToken
    )
    {
        for (int attempt = 0; attempt < maxAttempts; attempt++)
        {
            RedisConnectionPool pool = await _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);

            if (blocking)
            {
                RedisConnection? connection = null;
                try
                {
                    // 租用放进 try：故障切换后旧池抛 ODE、新建连接抛 SocketException 都应按断连语义重试。
                    connection = await pool.RentAsync(cancellationToken);
                    return await connection.SendResultAsync(command, cancellationToken, blocking: true);
                }
                catch (RedisServerException ex) when (TryParseRedirect(ex.RedisMessage, out char kind, out int redirectedSlot, out string endpoint))
                {
                    await _router.HandleRedirectAsync(
                        new RedisRedirectException(kind, redirectedSlot, endpoint),
                        cancellationToken
                    );
                    slot = redirectedSlot;
                    if (kind == 'A')
                    {
                        return await SendAskingAsync(endpoint, command, cancellationToken);
                    }
                }
                catch (RedisServerException ex) when (write && !failoverRetried && IsFailoverReadOnlyError(ex.RedisMessage))
                {
                    if (!await TryRefreshAfterFailoverAsync(cancellationToken))
                    {
                        throw;
                    }

                    failoverRetried = true;
                    continue;
                }
                catch (RedisServerException)
                {
                    // 普通服务端错误：回复已完整读取，连接健康，直接抛给调用方。
                    throw;
                }
                catch (Exception ex) when (connection is null && ex is (EndOfStreamException or ObjectDisposedException or TimeoutException))
                {
                    // 尚未租到连接，命令一个字节都没写出：重试安全，不受写重发开关限制。
                    continue;
                }
                catch (Exception ex) when (ex is EndOfStreamException or ObjectDisposedException)
                {
                    if (connection is not null)
                    {
                        await connection.DisposeAsync();
                    }

                    if (!MayResendOnDisconnect(write))
                    {
                        throw WriteRetrySuppressed(ex);
                    }

                    await TryRefreshAfterFailoverAsync(cancellationToken);
                    continue;
                }
                catch (SocketException) when (connection is null)
                {
                    // 连接建立阶段失败，尚未写出任何字节：重试安全。
                    continue;
                }
                catch (SocketException) when (write && !failoverRetried && _router is SentinelRouter)
                {
                    if (!await TryRefreshAfterFailoverAsync(cancellationToken))
                    {
                        throw;
                    }

                    failoverRetried = true;
                    continue;
                }
                catch (Exception)
                {
                    // 取消/解析异常可能留下半条未读回复：必须丢弃连接，不能带回连接池。
                    if (connection is not null)
                    {
                        await connection.DisposeAsync();
                    }

                    throw;
                }
                finally
                {
                    if (connection is not null)
                    {
                        await pool.ReturnAsync(connection);
                    }
                }
            }

            try
            {
                return await pool.SendAsync(command, cancellationToken);
            }
            catch (RedisServerException ex) when (TryParseRedirect(ex.RedisMessage, out char kind, out int redirectedSlot, out string endpoint))
            {
                await _router.HandleRedirectAsync(
                    new RedisRedirectException(kind, redirectedSlot, endpoint),
                    cancellationToken
                );
                slot = redirectedSlot;
                if (kind == 'A')
                {
                    // ASK 是迁移中的临时重定向：仅本次请求带 ASKING 发往目标节点，不改槽位映射。
                    return await SendAskingAsync(endpoint, command, cancellationToken);
                }
            }
            catch (RedisServerException ex) when (write && !failoverRetried && IsFailoverReadOnlyError(ex.RedisMessage))
            {
                if (!await TryRefreshAfterFailoverAsync(cancellationToken))
                {
                    throw;
                }

                failoverRetried = true;
                continue;
            }
            catch (RedisServerException)
            {
                // 普通服务端错误：读循环按命令归属抛回，连接不受影响。
                throw;
            }
            catch (Exception ex) when (ex is EndOfStreamException or ObjectDisposedException)
            {
                // 连接失效或整池被刷新替换：两种情况都换一次解析重试。
                if (!MayResendOnDisconnect(write))
                {
                    throw WriteRetrySuppressed(ex);
                }

                await TryRefreshAfterFailoverAsync(cancellationToken);
                continue;
            }
            catch (SocketException) when (write && !failoverRetried && _router is SentinelRouter)
            {
                if (!await TryRefreshAfterFailoverAsync(cancellationToken))
                {
                    throw;
                }

                failoverRetried = true;
                continue;
            }
        }

        throw new RedisException("Redis 请求重试次数已用尽");
    }

    internal async ValueTask<RedisResult> EvalPreEncodedResultAsync(
        string key,
        byte[] script,
        CancellationToken cancellationToken,
        params RedisValueInput[] arguments
    )
    {
        return await ExecuteInputsAsync(key, true, cancellationToken, BuildEvalPreEncodedCommand(key, script, arguments));
    }

    internal ValueTask<RedisValue> EvalPreEncodedAsync(
        string key,
        byte[] script,
        CancellationToken cancellationToken,
        params RedisValueInput[] arguments
    ) => ExecuteScalarInputsValueAsync(BuildEvalPreEncodedCommand(key, script, arguments), key, true, cancellationToken);

    private static RedisValueInput[] BuildEvalPreEncodedCommand(string key, byte[] script, RedisValueInput[] arguments)
    {
        var command = new RedisValueInput[arguments.Length + 4];
        command[0] = "EVAL";
        command[1] = script;
        command[2] = "1";
        command[3] = key;
        arguments.CopyTo(command, 4);
        return command;
    }

    internal RedisResult EvalPreEncodedResultSync(
        string key,
        byte[] script,
        CancellationToken cancellationToken,
        params RedisValueInput[] arguments
    )
    {
        var command = new RedisValueInput[arguments.Length + 4];
        command[0] = "EVAL";
        command[1] = script;
        command[2] = "1";
        command[3] = key;
        arguments.CopyTo(command, 4);
        return ExecuteInputsSync(key, true, cancellationToken, command);
    }

    internal RedisValue EvalPreEncodedSync(
        string key,
        byte[] script,
        CancellationToken cancellationToken,
        params RedisValueInput[] arguments
    ) => EvalPreEncodedResultSync(key, script, cancellationToken, arguments).AsValue();

    private async ValueTask<RedisResult> SendAskingAsync(
        string endpoint,
        byte[] command,
        CancellationToken cancellationToken
    )
    {
        ThrowIfDisposed();
        RedisConnectionPool pool = await _router.ResolveEndpointAsync(endpoint, cancellationToken);
        // ASKING 只作用于紧随其后的命令：两条命令必须同批原子写出。
        RedisResult[] results = await pool.SendBatchAsync([RespWriter.Encode("ASKING"), command], cancellationToken);
        if (results.Length < 2)
        {
            throw new RedisException("ASK 重定向回复缺失");
        }

        if (results[0].IsError)
        {
            throw new RedisException($"ASKING 失败：{results[0].ErrorMessage}");
        }

        if (results[1].IsError)
        {
            throw new RedisServerException(results[1].ErrorMessage!);
        }

        return results[1];
    }

    /// <summary>
    /// 异步面标量热路径：结果由 <see cref="PendingCommand"/> 以 IValueTaskSource&lt;RedisValue&gt; 直接交付，
    /// 省掉一层"取结果再转标量"的续体；重试/重定向/故障切换统一落到冷路径 <see cref="ExecuteEncodedAsync"/>。
    /// </summary>
    private ValueTask<RedisValue> ExecuteScalarValueAsync(
        string[] arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    )
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return DisposedValueTask<RedisValue>();
        }

        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        ValueTask<RedisConnectionPool> picked = _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);
        return picked.IsCompletedSuccessfully
            ? ExecuteScalarValueHotAsync(picked.Result, arguments, key, write, cancellationToken)
            : ExecuteScalarValueAfterPickAsync(picked, arguments, key, write, cancellationToken);
    }

    private ValueTask<RedisValue> ExecuteScalarInputsValueAsync(
        RedisValueInput[] arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    )
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return DisposedValueTask<RedisValue>();
        }

        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        ValueTask<RedisConnectionPool> picked = _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);
        return picked.IsCompletedSuccessfully
            ? ExecuteScalarInputsValueHotAsync(picked.Result, arguments, key, write, cancellationToken)
            : ExecuteScalarInputsValueAfterPickAsync(picked, arguments, key, write, cancellationToken);
    }

    private static ValueTask<T> DisposedValueTask<T>() =>
        ValueTask.FromException<T>(new ObjectDisposedException(nameof(QuickRedisClient)));

    // 池解析同步完成时热帧只需 pool + 参数，不携带 key/slot/router，减少 runtime-async 挂起帧体积。
    private async ValueTask<RedisValue> ExecuteScalarValueHotAsync(
        RedisConnectionPool pool,
        string[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await pool.SendValueAsync(arguments, cancellationToken);
        }
        catch (Exception ex) when (ShouldRetry(ex, write))
        {
            return await ExecuteScalarRetryAsync(ex, RespWriter.Encode(arguments), key, write, cancellationToken);
        }
    }

    private async ValueTask<RedisValue> ExecuteScalarInputsValueHotAsync(
        RedisConnectionPool pool,
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await pool.SendValueAsync(arguments, cancellationToken);
        }
        catch (Exception ex) when (ShouldRetry(ex, write))
        {
            return await ExecuteScalarRetryAsync(ex, RespWriter.EncodeInputs(arguments), key, write, cancellationToken);
        }
    }

    private async ValueTask<RedisValue> ExecuteScalarValueAfterPickAsync(
        ValueTask<RedisConnectionPool> picked,
        string[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => await ExecuteScalarValueHotAsync(await picked.ConfigureAwait(false), arguments, key, write, cancellationToken).ConfigureAwait(false);

    private async ValueTask<RedisValue> ExecuteScalarInputsValueAfterPickAsync(
        ValueTask<RedisConnectionPool> picked,
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => await ExecuteScalarInputsValueHotAsync(await picked.ConfigureAwait(false), arguments, key, write, cancellationToken).ConfigureAwait(false);

    private ValueTask<long> ExecuteScalarInt64Async(
        string[] arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    )
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return DisposedValueTask<long>();
        }

        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        ValueTask<RedisConnectionPool> picked = _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);
        return picked.IsCompletedSuccessfully
            ? ExecuteScalarInt64HotAsync(picked.Result, arguments, key, write, cancellationToken)
            : ExecuteScalarInt64AfterPickAsync(picked, arguments, key, write, cancellationToken);
    }

    private async ValueTask<long> ExecuteScalarInt64HotAsync(
        RedisConnectionPool pool,
        string[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await pool.SendInt64Async(arguments, cancellationToken);
        }
        catch (Exception ex) when (ShouldRetry(ex, write))
        {
            return await ExecuteScalarRetryInt64Async(ex, RespWriter.Encode(arguments), key, write, cancellationToken);
        }
    }

    private async ValueTask<long> ExecuteScalarInt64AfterPickAsync(
        ValueTask<RedisConnectionPool> picked,
        string[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => await ExecuteScalarInt64HotAsync(await picked.ConfigureAwait(false), arguments, key, write, cancellationToken).ConfigureAwait(false);

    private ValueTask<bool> ExecuteScalarBooleanAsync(
        string[] arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    )
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return DisposedValueTask<bool>();
        }

        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        ValueTask<RedisConnectionPool> picked = _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);
        return picked.IsCompletedSuccessfully
            ? ExecuteScalarBooleanHotAsync(picked.Result, arguments, key, write, cancellationToken)
            : ExecuteScalarBooleanAfterPickAsync(picked, arguments, key, write, cancellationToken);
    }

    private async ValueTask<bool> ExecuteScalarBooleanHotAsync(
        RedisConnectionPool pool,
        string[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await pool.SendBooleanAsync(arguments, cancellationToken);
        }
        catch (Exception ex) when (ShouldRetry(ex, write))
        {
            return await ExecuteScalarRetryBooleanAsync(ex, RespWriter.Encode(arguments), key, write, cancellationToken);
        }
    }

    private async ValueTask<bool> ExecuteScalarBooleanAfterPickAsync(
        ValueTask<RedisConnectionPool> picked,
        string[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => await ExecuteScalarBooleanHotAsync(await picked.ConfigureAwait(false), arguments, key, write, cancellationToken).ConfigureAwait(false);

    private async ValueTask<long> ExecuteScalarRetryInt64Async(
        Exception cause,
        byte[] command,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => (await ExecuteRetryResultAsync(cause, command, key, write, cancellationToken)).AsValue().ToInt64();

    private async ValueTask<bool> ExecuteScalarRetryBooleanAsync(
        Exception cause,
        byte[] command,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => (await ExecuteRetryResultAsync(cause, command, key, write, cancellationToken)).AsValue().ToBoolean();

    private async ValueTask<RedisValue> ExecuteScalarRetryAsync(
        Exception cause,
        byte[] command,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => (await ExecuteRetryResultAsync(cause, command, key, write, cancellationToken)).AsValue();

    private async ValueTask<RedisResult> ExecuteRetryResultAsync(
        Exception cause,
        byte[] command,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        bool failoverRetried = false;

        if (cause is RedisServerException serverException)
        {
            if (TryParseRedirect(serverException.RedisMessage, out char kind, out int redirectedSlot, out string endpoint))
            {
                await _router.HandleRedirectAsync(
                    new RedisRedirectException(kind, redirectedSlot, endpoint),
                    cancellationToken
                );
                if (kind == 'A')
                {
                    return await SendAskingAsync(endpoint, command, cancellationToken);
                }

                slot = redirectedSlot;
            }
            else if (write && IsFailoverReadOnlyError(serverException.RedisMessage))
            {
                if (!await TryRefreshAfterFailoverAsync(cancellationToken))
                {
                    Rethrow(cause);
                }

                failoverRetried = true;
            }
            else
            {
                Rethrow(cause);
            }
        }
        else if (cause is EndOfStreamException or ObjectDisposedException)
        {
            // 断连重发闸门必须在发起新请求之前落地，不能指望冷路径的 catch 替我们拦下。
            if (!MayResendOnDisconnect(write))
            {
                throw WriteRetrySuppressed(cause);
            }

            await TryRefreshAfterFailoverAsync(cancellationToken);
        }
        else if (cause is SocketException && write && _router is SentinelRouter)
        {
            if (!await TryRefreshAfterFailoverAsync(cancellationToken))
            {
                Rethrow(cause);
            }

            failoverRetried = true;
        }
        else
        {
            Rethrow(cause);
        }

        // 首次失败已在此消费，冷路径只剩 3 次尝试；从已更新的 slot/failoverRetried 继续。
        return await ExecuteEncodedCoreAsync(
            command,
            key,
            slot,
            write,
            blocking: false,
            failoverRetried,
            maxAttempts: 3,
            cancellationToken
        );
    }

    [DoesNotReturn]
    private static void Rethrow(Exception exception) => ExceptionDispatchInfo.Capture(exception).Throw();

    private ValueTask<long> ExecuteScalarInputsInt64Async(
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return DisposedValueTask<long>();
        }

        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        ValueTask<RedisConnectionPool> picked = _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);
        return picked.IsCompletedSuccessfully
            ? ExecuteScalarInputsInt64HotAsync(picked.Result, arguments, key, write, cancellationToken)
            : ExecuteScalarInputsInt64AfterPickAsync(picked, arguments, key, write, cancellationToken);
    }

    private async ValueTask<long> ExecuteScalarInputsInt64HotAsync(
        RedisConnectionPool pool,
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await pool.SendInt64Async(arguments, cancellationToken);
        }
        catch (Exception ex) when (ShouldRetry(ex, write))
        {
            return await ExecuteScalarRetryInt64Async(ex, RespWriter.EncodeInputs(arguments), key, write, cancellationToken);
        }
    }

    private async ValueTask<long> ExecuteScalarInputsInt64AfterPickAsync(
        ValueTask<RedisConnectionPool> picked,
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => await ExecuteScalarInputsInt64HotAsync(await picked.ConfigureAwait(false), arguments, key, write, cancellationToken).ConfigureAwait(false);

    private ValueTask<bool> ExecuteScalarInputsBooleanAsync(
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return DisposedValueTask<bool>();
        }

        int slot = Topology == RedisTopology.Cluster ? ComputeSlot(key) : 0;
        ValueTask<RedisConnectionPool> picked = _router.ResolveAsync(write || ServiceRouted(key), slot, cancellationToken);
        return picked.IsCompletedSuccessfully
            ? ExecuteScalarInputsBooleanHotAsync(picked.Result, arguments, key, write, cancellationToken)
            : ExecuteScalarInputsBooleanAfterPickAsync(picked, arguments, key, write, cancellationToken);
    }

    private async ValueTask<bool> ExecuteScalarInputsBooleanHotAsync(
        RedisConnectionPool pool,
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await pool.SendBooleanAsync(arguments, cancellationToken);
        }
        catch (Exception ex) when (ShouldRetry(ex, write))
        {
            return await ExecuteScalarRetryBooleanAsync(ex, RespWriter.EncodeInputs(arguments), key, write, cancellationToken);
        }
    }

    private async ValueTask<bool> ExecuteScalarInputsBooleanAfterPickAsync(
        ValueTask<RedisConnectionPool> picked,
        RedisValueInput[] arguments,
        string key,
        bool write,
        CancellationToken cancellationToken
    ) => await ExecuteScalarInputsBooleanHotAsync(await picked.ConfigureAwait(false), arguments, key, write, cancellationToken).ConfigureAwait(false);

    private bool ShouldRetry(Exception ex, bool write) => ex switch
    {
        RedisServerException rse => TryParseRedirect(rse.RedisMessage, out _, out _, out _)
            || (write && IsFailoverReadOnlyError(rse.RedisMessage)),
        EndOfStreamException or ObjectDisposedException => true,
        SocketException => write && _router is SentinelRouter,
        _ => false
    };

    /// <summary>异步面取标量回复的便捷入口（数组形参）：集合表达式产出的数组原样下传。</summary>
    private ValueTask<RedisValue> ExecuteAsync(
        string[] arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    ) => ExecuteScalarValueAsync(arguments, key, write, cancellationToken);

    /// <summary>异步面取标量回复的便捷入口（栈上参数，<see cref="StackArgs{T}"/>）。</summary>
    private ValueTask<RedisValue> ExecuteSpanAsync(
        scoped ReadOnlySpan<string> arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    ) => ExecuteScalarValueAsync(arguments.ToArray(), key, write, cancellationToken);

    private ValueTask<long> ExecuteSpanInt64Async(
        scoped ReadOnlySpan<string> arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    ) => ExecuteScalarInt64Async(arguments.ToArray(), key, write, cancellationToken);

    private ValueTask<bool> ExecuteSpanBooleanAsync(
        scoped ReadOnlySpan<string> arguments,
        string key,
        bool write = false,
        CancellationToken cancellationToken = default
    ) => ExecuteScalarBooleanAsync(arguments.ToArray(), key, write, cancellationToken);

    private static bool TryParseRedirect(string message, out char kind, out int slot, out string endpoint)
    {
        kind = default;
        slot = 0;
        endpoint = string.Empty;
        if (!message.StartsWith("MOVED ", StringComparison.Ordinal)
            && !message.StartsWith("ASK ", StringComparison.Ordinal))
        {
            return false;
        }

        string[] parts = message.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length != 3)
        {
            return false;
        }

        kind = parts[0][0];
        return int.TryParse(parts[1], NumberStyles.Integer, CultureInfo.InvariantCulture, out slot)
            && (endpoint = parts[2]).Length > 0;
    }

    /// <summary>关闭本客户端持有的全部连接池（与 Dispose 幂等互斥）</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0 || !_ownsRouter)
        {
            return;
        }

        await _router.DisposeAsync();
    }

    /// <summary>
    /// 同步释放：关闭本客户端持有的拓扑上全部连接池。与 <see cref="DisposeAsync"/> 幂等互斥，
    /// 先调哪个就按哪条路径释放，另一个再调不重复释放。
    /// 给只认 <see cref="IDisposable"/> 的释放路径用（部分框架显式调用 ServiceProvider.Dispose()，
    /// 对仅实现 IAsyncDisposable 的单例会直接抛 InvalidOperationException）。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0 || !_ownsRouter)
        {
            return;
        }

        _router.DisposeSync();
    }
}

/// <summary>
/// 客户端级异常（非 Redis 服务端错误）。
/// </summary>
public sealed class RedisException(string message) : Exception(message);
