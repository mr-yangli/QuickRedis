using System.Globalization;
using System.Threading;

namespace QuickRedis.Internal;

/// <summary>
/// 拓扑路由器：按读写类型与槽位选择目标节点池，并处理故障/重定向。
/// </summary>
internal interface ITopologyRouter : IAsyncDisposable
{
    ValueTask<RedisConnectionPool> ResolveAsync(bool write, int slot, CancellationToken cancellationToken = default);

    /// <summary>
    /// 尝试同步路由（缓存已就绪的拓扑直接返回）；需要异步发现时返回 false，由同步 API 安全回退。
    /// </summary>
    bool TryResolveSync(bool write, int slot, CancellationToken cancellationToken, out RedisConnectionPool? pool);

    /// <summary>
    /// 按端点直连（仅集群 ASK 重定向使用）。
    /// </summary>
    ValueTask<RedisConnectionPool> ResolveEndpointAsync(string endpoint, CancellationToken cancellationToken = default);

    ValueTask HandleRedirectAsync(RedisRedirectException exception, CancellationToken cancellationToken = default);

    ValueTask RefreshAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// 枚举全部主节点池（集群扇出扫描用）：集群返回每个主节点一个池，其余拓扑返回单个主池。
    /// </summary>
    ValueTask<IReadOnlyList<RedisConnectionPool>> ResolveAllMastersAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// 同步释放全部连接池（不等待读写循环收尾，socket 关闭是同步的）。
    /// 供只识别 IDisposable 的释放路径使用，例如显式调用 ServiceProvider.Dispose() 的框架（Furion）。
    /// </summary>
    void DisposeSync();

    /// <summary>
    /// 为拓扑下全部连接池设置运行期连接名：新建的每条连接都会在握手阶段带上它。
    /// 池化客户端只有在这里命名，CLIENT LIST 才能看到自己的全部连接。
    /// </summary>
    void SetClientName(string? name);
}

internal sealed class StandaloneRouter(RedisConnectionPool pool) : ITopologyRouter
{
    /// <summary>诊断：主节点连接池（测试观测逐出用）。</summary>
    internal RedisConnectionPool Pool => pool;

    public ValueTask<RedisConnectionPool> ResolveAsync(bool write, int slot, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(pool);

    public bool TryResolveSync(bool write, int slot, CancellationToken cancellationToken, out RedisConnectionPool? result)
    {
        result = pool;
        return true;
    }

    public ValueTask<RedisConnectionPool> ResolveEndpointAsync(string endpoint, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("ASK 重定向仅出现在集群拓扑");

    public ValueTask HandleRedirectAsync(RedisRedirectException exception, CancellationToken cancellationToken = default) =>
        ValueTask.CompletedTask;

    public ValueTask RefreshAsync(CancellationToken cancellationToken = default) => ValueTask.CompletedTask;

    public ValueTask<IReadOnlyList<RedisConnectionPool>> ResolveAllMastersAsync(CancellationToken cancellationToken = default) =>
        ValueTask.FromResult<IReadOnlyList<RedisConnectionPool>>([pool]);

    public ValueTask DisposeAsync() => pool.DisposeAsync();

    public void DisposeSync() => pool.DisposeSync();

    public void SetClientName(string? name) => pool.ClientNameOverride = name;
}

/// <summary>
/// 主从：写走主，读在副本间轮询；无副本时读也走主。
/// </summary>
internal sealed class MasterReplicaRouter(RedisConnectionPool primary, IReadOnlyList<RedisConnectionPool> replicas)
    : ITopologyRouter
{
    private int _next;

    /// <summary>诊断：主/副本连接池（测试观测读路由落点用）。</summary>
    internal RedisConnectionPool PrimaryPool => primary;

    internal IReadOnlyList<RedisConnectionPool> ReplicaPools => replicas;

    public ValueTask<RedisConnectionPool> ResolveAsync(bool write, int slot, CancellationToken cancellationToken = default)
    {
        if (write || replicas.Count == 0)
        {
            return ValueTask.FromResult(primary);
        }

        // 用无符号取模，避免 _next 溢出为负时得到负索引。
        uint index = (uint)Interlocked.Increment(ref _next) % (uint)replicas.Count;
        return ValueTask.FromResult(replicas[(int)index]);
    }

    public ValueTask<RedisConnectionPool> ResolveEndpointAsync(string endpoint, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("ASK 重定向仅出现在集群拓扑");

    public bool TryResolveSync(bool write, int slot, CancellationToken cancellationToken, out RedisConnectionPool? pool)
    {
        pool = write || replicas.Count == 0
            ? primary
            : replicas[(int)((uint)Interlocked.Increment(ref _next) % (uint)replicas.Count)];
        return true;
    }

    public ValueTask HandleRedirectAsync(RedisRedirectException exception, CancellationToken cancellationToken = default) =>
        ValueTask.CompletedTask;

    public ValueTask RefreshAsync(CancellationToken cancellationToken = default) => ValueTask.CompletedTask;

    public ValueTask<IReadOnlyList<RedisConnectionPool>> ResolveAllMastersAsync(CancellationToken cancellationToken = default) =>
        ValueTask.FromResult<IReadOnlyList<RedisConnectionPool>>([primary]);

    public async ValueTask DisposeAsync()
    {
        await primary.DisposeAsync();
        foreach (RedisConnectionPool replica in replicas)
        {
            await replica.DisposeAsync();
        }
    }

    public void DisposeSync()
    {
        primary.DisposeSync();
        foreach (RedisConnectionPool replica in replicas)
        {
            replica.DisposeSync();
        }
    }

    public void SetClientName(string? name)
    {
        primary.ClientNameOverride = name;
        foreach (RedisConnectionPool replica in replicas)
        {
            replica.ClientNameOverride = name;
        }
    }
}

/// <summary>
/// 哨兵：查询当前主/从端点并缓存；故障切换后刷新。
/// </summary>
internal sealed class SentinelRouter : ITopologyRouter
{
    private readonly string _masterName;
    private readonly IReadOnlyList<RedisEndPoint> _sentinels;
    private readonly RedisEndPoint _template;
    private readonly Lock _stateLock = new();
    private RedisConnectionPool? _primary;
    private IReadOnlyList<RedisConnectionPool> _replicas = [];
    private bool _disposed;

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);

    /// <summary>单飞：切换风暴里几十上百条命令同时要求刷新时，只让一条真去问哨兵，其余等同一个任务。</summary>
    private Task? _refreshInFlight;

    /// <summary>本次刷新的序号；只有不小于已应用序号的结果才允许落地（慢回答不得把新主退回旧主）。</summary>
    private long _refreshSeq;
    private long _appliedSeq;

    /// <summary>下一次允许刷新的时刻（TickCount64）。成功推后 10s，失败只推后 1s——旧实现失败时不推进，导致拓扑不可用时每条命令都重跑全量发现。</summary>
    private long _nextAllowedRefreshMs;

    /// <summary>运行期连接名：刷新时新建的主/副本池也要带上。</summary>
    private string? _clientName;

    /// <summary>诊断：已发现的主/副本池（测试观测哨兵发现结果用）。</summary>
    internal RedisConnectionPool? PrimaryPool
    {
        get
        {
            lock (_stateLock)
            {
                return _primary;
            }
        }
    }

    internal IReadOnlyList<RedisConnectionPool> ReplicaPools
    {
        get
        {
            lock (_stateLock)
            {
                return _replicas;
            }
        }
    }

    public SentinelRouter(string masterName, IReadOnlyList<RedisEndPoint> sentinels, RedisEndPoint template)
    {
        _masterName = masterName;
        _sentinels = sentinels;
        _template = template;
    }

    public async ValueTask<RedisConnectionPool> ResolveAsync(bool write, int slot, CancellationToken cancellationToken = default)
    {
        RedisConnectionPool? primary;
        IReadOnlyList<RedisConnectionPool> replicas;
        bool stale;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            primary = _primary;
            replicas = _replicas;
            stale = primary is null || !Fresh;
        }

        if (stale)
        {
            await RefreshAsync(cancellationToken);
            lock (_stateLock)
            {
                ThrowIfDisposed();
                primary = _primary;
                replicas = _replicas;
            }
        }

        if (!write && replicas.Count > 0)
        {
            return replicas[Random.Shared.Next(replicas.Count)];
        }

        return primary ?? throw new InvalidOperationException("哨兵未返回可用主节点");
    }

    public async ValueTask<IReadOnlyList<RedisConnectionPool>> ResolveAllMastersAsync(CancellationToken cancellationToken = default)
    {
        RedisConnectionPool? primary;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            primary = _primary is null || !Fresh ? null : _primary;
        }

        if (primary is null)
        {
            await RefreshAsync(cancellationToken);
            lock (_stateLock)
            {
                ThrowIfDisposed();
                primary = _primary;
            }
        }

        return primary is null ? [] : [primary];
    }

    public bool TryResolveSync(bool write, int slot, CancellationToken cancellationToken, out RedisConnectionPool? pool)
    {
        lock (_stateLock)
        {
            ThrowIfDisposed();
            // 同 ClusterRouter：时效窗口保留，窗口过期由异步回退触发刷新自愈。
            if (_primary is null || !Fresh)
            {
                pool = null;
                return false;
            }

            pool = !write && _replicas.Count > 0
                ? _replicas[Random.Shared.Next(_replicas.Count)]
                : _primary;
            return true;
        }
    }

    public ValueTask<RedisConnectionPool> ResolveEndpointAsync(string endpoint, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("ASK 重定向仅出现在集群拓扑");

    public async ValueTask HandleRedirectAsync(RedisRedirectException exception, CancellationToken cancellationToken = default) =>
        await RefreshAsync(cancellationToken);

    /// <summary>拓扑是否还在时效窗内（成功 10s，失败 1s 后重试）。</summary>
    private bool Fresh => Environment.TickCount64 < Volatile.Read(ref _nextAllowedRefreshMs);

    /// <summary>单次拓扑发现的硬上限：哨兵挂住不回时不能把等刷新的命令一直吊着。</summary>
    private const int RefreshTimeoutMs = 5000;

    public async ValueTask RefreshAsync(CancellationToken cancellationToken = default)
    {
        Task inFlight;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            if (_refreshInFlight is Task running)
            {
                inFlight = running;
            }
            else
            {
                // 共享任务绝不能绑在发起方的取消令牌上：一个被取消的调用方会让所有等这次刷新的命令
                // 一起失败，还会白烧退避窗口。核心任务自己带超时兜底。
                // 先挂占位任务再启动：同步跑完的刷新在收尾里清 _refreshInFlight 时，
                // 不会反过来被字段赋值把已完成的旧任务写回（那会让后续刷新永远空转）。
                long seq = ++_refreshSeq;
                var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                inFlight = completion.Task;
                _refreshInFlight = inFlight;
                _ = RunRefreshAsync(seq, completion);
            }
        }

        // 调用方只按自己的令牌退出；后台那次刷新继续跑完，别人照样受益。
        await inFlight.WaitAsync(cancellationToken);
        ThrowIfDisposed();
    }

    private async Task RunRefreshAsync(long seq, TaskCompletionSource completion)
    {
        bool applied = false;
        try
        {
            using var bound = new CancellationTokenSource(RefreshTimeoutMs);
            applied = await RefreshOnceAsync(seq, bound.Token);
        }
        catch
        {
            // 刷新内部已按哨兵逐个消化异常；兜底保证等待方一定被唤醒
        }
        finally
        {
            lock (_stateLock)
            {
                _refreshInFlight = null;
                _nextAllowedRefreshMs = Environment.TickCount64 + (applied ? 10_000 : 1_000);
            }

            completion.TrySetResult();
        }
    }

    private async Task<bool> RefreshOnceAsync(long seq, CancellationToken cancellationToken)
    {
        foreach (RedisEndPoint sentinel in _sentinels)
        {
            if (Volatile.Read(ref _disposed))
            {
                return false;
            }

            try
            {
                await using var connection = new RedisConnection(sentinel);
                await connection.ConnectAsync(cancellationToken);

                RedisResult master = await connection.SendResultAsync(
                    RespWriter.Encode("SENTINEL", "get-master-addr-by-name", _masterName),
                    cancellationToken
                );
                RedisResult[] masterFields = master.IsArray ? master.AsArray() : [];
                if (masterFields.Length < 2)
                {
                    continue;
                }

                string host = masterFields[0].AsValue().ToString();
                int port = (int)masterFields[1].AsValue().ToInt64();
                // 哨兵在切换过程中可能回 "?"/0（主节点尚未上报）：这种端点连不上，
                // 交出去只会让调用方拿到必然失败的连接。
                if (port <= 0 || host.Length == 0 || host == "?")
                {
                    continue;
                }

                RedisEndPoint primaryEndPoint = (_template with { Host = host, Port = port });
                primaryEndPoint.Validate("sentinel");

                RedisConnectionPool? oldPrimary = null;
                RedisConnectionPool newPrimary;
                bool superseded = false;
                lock (_stateLock)
                {
                    if (_disposed)
                    {
                        return false;
                    }

                    if (seq < _appliedSeq)
                    {
                        // 已经有更新的刷新落地：本轮（更早发起、可能拿的是切换前的答案）直接作废，
                        // 否则会把 _primary 退回旧主并顺手释放掉真新主的池。
                        superseded = true;
                    }
                    else if (_primary is not null && _primary.EndPoint == primaryEndPoint)
                    {
                        newPrimary = _primary;
                        _appliedSeq = seq;
                    }
                    else
                    {
                        oldPrimary = _primary;
                        newPrimary = new RedisConnectionPool(primaryEndPoint);
                        if (_clientName is not null)
                        {
                            newPrimary.ClientNameOverride = _clientName;
                        }

                        _primary = newPrimary;
                        _appliedSeq = seq;
                    }
                }

                if (superseded)
                {
                    return false;
                }

                if (oldPrimary is not null)
                {
                    await oldPrimary.DisposeAsync();
                }

                if (Volatile.Read(ref _disposed))
                {
                    return false;
                }

                // 副本池按端点复用：此前每轮刷新都 new 一个新池，而下面的释放只针对"端点已消失"的旧池，
                // 于是端点没变的旧池（连接 + 清扫定时器）被直接丢弃泄漏。
                IReadOnlyList<RedisConnectionPool> previousReplicas;
                lock (_stateLock)
                {
                    previousReplicas = _replicas;
                }

                var pools = new List<RedisConnectionPool>();
                var createdPools = new List<RedisConnectionPool>();
                RedisResult slaves = await connection.SendResultAsync(
                    RespWriter.Encode("SENTINEL", "slaves", _masterName),
                    cancellationToken
                );
                foreach (RedisResult slave in slaves.IsArray ? slaves.AsArray() : [])
                {
                    Dictionary<string, string> info = ParseFlatArray(slave);
                    if (!info.TryGetValue("ip", out string? ip) || !info.TryGetValue("port", out string? portText))
                    {
                        continue;
                    }

                    if (!int.TryParse(portText, NumberStyles.Integer, CultureInfo.InvariantCulture, out int slavePort)
                        || slavePort <= 0 || ip.Length == 0 || ip == "?")
                    {
                        continue;
                    }

                    // flags 里的 s_down / o_down / disconnected / s_failover_* 表示这台现在不该被读流量打到
                    if (info.TryGetValue("flags", out string? flags)
                        && (flags.Contains("down", StringComparison.OrdinalIgnoreCase)
                            || flags.Contains("disconnected", StringComparison.OrdinalIgnoreCase)
                            || flags.Contains("failover", StringComparison.OrdinalIgnoreCase)))
                    {
                        continue;
                    }

                    RedisEndPoint replicaEndPoint = _template with { Host = ip, Port = slavePort };
                    replicaEndPoint.Validate("sentinel");
                    RedisConnectionPool? reused = previousReplicas.FirstOrDefault(p => p.EndPoint == replicaEndPoint);
                    RedisConnectionPool candidate = reused ?? new RedisConnectionPool(replicaEndPoint);
                    if (reused is null)
                    {
                        createdPools.Add(candidate);
                        if (_clientName is not null)
                        {
                            candidate.ClientNameOverride = _clientName;
                        }
                    }

                    if (!pools.Contains(candidate))
                    {
                        pools.Add(candidate);
                    }
                }

                IReadOnlyList<RedisConnectionPool> oldReplicas;
                bool disposed;
                lock (_stateLock)
                {
                    disposed = _disposed;
                    if (disposed)
                    {
                        oldReplicas = [];
                    }
                    else
                    {
                        oldReplicas = _replicas;
                        _replicas = pools;
                    }
                }

                if (disposed)
                {
                    foreach (RedisConnectionPool created in createdPools)
                    {
                        await created.DisposeAsync();
                    }

                    return false;
                }

                // 按引用判定"本轮没再被用到"才释放，避免把并发刷新刚复用的池关掉。
                foreach (RedisConnectionPool old in oldReplicas)
                {
                    if (!pools.Contains(old))
                    {
                        await old.DisposeAsync();
                    }
                }

                return true;
            }
            catch (Exception)
            {
                // 换下一个哨兵
            }
        }

        return false;
    }

    public async ValueTask DisposeAsync()
    {
        RedisConnectionPool? primary;
        IReadOnlyList<RedisConnectionPool> replicas;
        Task? refresh;
        lock (_stateLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            primary = _primary;
            replicas = _replicas;
            refresh = _refreshInFlight;
            _primary = null;
            _replicas = [];
        }

        if (refresh is not null)
        {
            try
            {
                await refresh;
            }
            catch
            {
                // 刷新任务内部已消化异常；释放继续执行。
            }
        }

        if (primary is not null)
        {
            await primary.DisposeAsync();
        }

        foreach (RedisConnectionPool replica in replicas)
        {
            await replica.DisposeAsync();
        }
    }

    public void DisposeSync()
    {
        RedisConnectionPool? primary;
        IReadOnlyList<RedisConnectionPool> replicas;
        lock (_stateLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            primary = _primary;
            replicas = _replicas;
            _primary = null;
            _replicas = [];
        }

        if (primary is not null)
        {
            primary.DisposeSync();
        }

        foreach (RedisConnectionPool replica in replicas)
        {
            replica.DisposeSync();
        }
    }

    public void SetClientName(string? name)
    {
        lock (_stateLock)
        {
            if (_disposed)
            {
                return;
            }

            _clientName = name;
            if (_primary is not null)
            {
                _primary.ClientNameOverride = name;
            }

            foreach (RedisConnectionPool replica in _replicas)
            {
                replica.ClientNameOverride = name;
            }
        }
    }

    private static Dictionary<string, string> ParseFlatArray(RedisResult result)
    {
        var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        RedisResult[] fields = result.IsArray ? result.AsArray() : [];
        for (int i = 0; i + 1 < fields.Length; i += 2)
        {
            dict[fields[i].AsValue().ToString()] = fields[i + 1].AsValue().ToString();
        }

        return dict;
    }
}

/// <summary>
/// 集群：CRC16/XMODEM 槽位映射 + MOVED/ASK 重定向。
/// </summary>
internal sealed class ClusterRouter : ITopologyRouter
{
    private readonly RedisEndPoint _template;
    private readonly IReadOnlyList<RedisEndPoint> _seedNodes;
    private readonly Lock _stateLock = new();
    private Dictionary<int, RedisEndPoint> _slotMap = [];
    private readonly Dictionary<string, RedisConnectionPool> _pools = new(StringComparer.OrdinalIgnoreCase);
    private bool _disposed;

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);

    /// <summary>下一次允许全量刷新的时刻（TickCount64）。成功推后 60s，失败只推后 1s——旧实现失败时不推进，拓扑不可用时每条命令都重跑一遍 CLUSTER SLOTS。</summary>
    private long _nextAllowedRefreshMs;

    /// <summary>单飞：并发刷新只跑一轮，其余调用等同一个任务。</summary>
    private Task? _refreshInFlight;

    /// <summary>运行期连接名：新建的节点池也要带上，不能只覆盖当时已存在的池。</summary>
    private string? _clientName;

    /// <summary>诊断：当前持有的节点池数量（测试验证"释放之后不再重建拓扑"）。</summary>
    internal int PoolCountForDiagnostics
    {
        get
        {
            lock (_stateLock)
            {
                return _pools.Count;
            }
        }
    }

    private bool RefreshExpired => Environment.TickCount64 >= Volatile.Read(ref _nextAllowedRefreshMs);

    public ClusterRouter(RedisEndPoint template, IReadOnlyList<RedisEndPoint> seedNodes)
    {
        _template = template;
        _seedNodes = seedNodes;
    }

    public async ValueTask<RedisConnectionPool> ResolveAsync(bool write, int slot, CancellationToken cancellationToken = default)
    {
        Dictionary<int, RedisEndPoint> slotMap;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            slotMap = _slotMap;
        }

        if (slotMap.Count == 0 || RefreshExpired)
        {
            await RefreshAsync(cancellationToken);
            lock (_stateLock)
            {
                ThrowIfDisposed();
                slotMap = _slotMap;
            }
        }

        return GetPool(slotMap.TryGetValue(slot, out RedisEndPoint? endPoint) ? endPoint : _seedNodes[0]);
    }

    public async ValueTask<IReadOnlyList<RedisConnectionPool>> ResolveAllMastersAsync(CancellationToken cancellationToken = default)
    {
        Dictionary<int, RedisEndPoint> slotMap;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            slotMap = _slotMap;
        }

        if (slotMap.Count == 0 || RefreshExpired)
        {
            await RefreshAsync(cancellationToken);
            lock (_stateLock)
            {
                ThrowIfDisposed();
                slotMap = _slotMap;
            }
        }

        // 槽位表里每个主节点只取一次（16384 个槽映射到少数主节点）。
        var masters = new Dictionary<string, RedisEndPoint>(StringComparer.OrdinalIgnoreCase);
        foreach (RedisEndPoint endPoint in slotMap.Values)
        {
            masters[endPoint.HostAndPort] = endPoint;
        }

        var pools = new List<RedisConnectionPool>(masters.Count);
        foreach (RedisEndPoint endPoint in masters.Values)
        {
            pools.Add(GetPool(endPoint));
        }

        return pools;
    }

    public bool TryResolveSync(bool write, int slot, CancellationToken cancellationToken, out RedisConnectionPool? pool)
    {
        RedisEndPoint endPoint;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            // 刷新时效窗口必须保留：窗口过期返回 false 让同步 API 走异步回退，
            // 回退路径的 ResolveAsync 会顺手 RefreshAsync——这是同步命令在
            // 拓扑变化（如集群故障转移）后的唯一自愈机制。
            if (_slotMap.Count == 0 || RefreshExpired)
            {
                pool = null;
                return false;
            }

            endPoint = _slotMap.TryGetValue(slot, out RedisEndPoint? mapped) ? mapped : _seedNodes[0];
        }

        pool = GetPool(endPoint);
        return true;
    }

    public ValueTask<RedisConnectionPool> ResolveEndpointAsync(string endpoint, CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        (string host, int port) = ParseEndPoint(endpoint);
        return ValueTask.FromResult(GetPool(_template with { Host = host, Port = port }));
    }

    public ValueTask HandleRedirectAsync(RedisRedirectException exception, CancellationToken cancellationToken = default)
    {
        if (exception.Kind == 'M')
        {
            (string host, int port) = ParseEndPoint(exception.Endpoint);
            lock (_stateLock)
            {
                ThrowIfDisposed();
                // 复制再写，避免修改正在被其他线程读取的快照。
                var updated = new Dictionary<int, RedisEndPoint>(_slotMap)
                {
                    [exception.Slot] = _template with { Host = host, Port = port }
                };
                _slotMap = updated;
            }
        }

        return ValueTask.CompletedTask;
    }

    public async ValueTask RefreshAsync(CancellationToken cancellationToken = default)
    {
        Task inFlight;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            if (_refreshInFlight is Task running)
            {
                inFlight = running;
            }
            else
            {
                // 同哨兵面：共享任务不绑发起方的令牌，避免一个取消拖垮所有等拓扑的命令。
                // 先挂占位任务再启动，避免同步跑完的刷新被随后的字段赋值写成"永不过期的已完成任务"。
                var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                inFlight = completion.Task;
                _refreshInFlight = inFlight;
                _ = RunRefreshAsync(completion);
            }
        }

        await inFlight.WaitAsync(cancellationToken);
        ThrowIfDisposed();
    }

    private async Task RunRefreshAsync(TaskCompletionSource completion)
    {
        bool applied = false;
        try
        {
            using var bound = new CancellationTokenSource(5000);
            applied = await RefreshOnceAsync(bound.Token);
        }
        catch
        {
            // 刷新内部已按种子节点逐个消化异常；兜底保证等待方一定被唤醒
        }
        finally
        {
            lock (_stateLock)
            {
                _refreshInFlight = null;
                _nextAllowedRefreshMs = Environment.TickCount64 + (applied ? 60_000 : 1_000);
            }

            completion.TrySetResult();
        }
    }

    private async Task<bool> RefreshOnceAsync(CancellationToken cancellationToken)
    {
        foreach (RedisEndPoint seed in _seedNodes)
        {
            if (Volatile.Read(ref _disposed))
            {
                return false;
            }

            try
            {
                await using var connection = new RedisConnection(seed);
                await connection.ConnectAsync(cancellationToken);
                RedisResult slots = await connection.SendResultAsync(
                    RespWriter.Encode("CLUSTER", "SLOTS"),
                    cancellationToken
                );

                var newMap = new Dictionary<int, RedisEndPoint>();
                foreach (RedisResult entry in slots.IsArray ? slots.AsArray() : [])
                {
                    RedisResult[] fields = entry.IsArray ? entry.AsArray() : [];
                    if (fields.Length < 3)
                    {
                        continue;
                    }

                    int start = (int)fields[0].AsValue().ToInt64();
                    int end = (int)fields[1].AsValue().ToInt64();
                    RedisResult[] master = fields[2].IsArray ? fields[2].AsArray() : [];
                    if (master.Length < 2)
                    {
                        continue;
                    }

                    string host = master[0].AsValue().ToString();
                    int port = (int)master[1].AsValue().ToInt64();
                    if (string.IsNullOrEmpty(host) || port <= 0)
                    {
                        continue;
                    }

                    var endPoint = _template with { Host = host, Port = port };
                    for (int slot = start; slot <= end; slot++)
                    {
                        newMap[slot] = endPoint;
                    }
                }

                if (newMap.Count > 0)
                {
                    lock (_stateLock)
                    {
                        if (_disposed)
                        {
                            return false;
                        }

                        _slotMap = newMap;
                    }

                    return true;
                }
            }
            catch (Exception)
            {
                // 换下一个种子节点
            }
        }

        return false;
    }

    private RedisConnectionPool GetPool(RedisEndPoint endPoint)
    {
        string key = endPoint.HostAndPort;
        lock (_stateLock)
        {
            ThrowIfDisposed();
            if (!_pools.TryGetValue(key, out RedisConnectionPool? pool))
            {
                pool = new RedisConnectionPool(endPoint);

                // 运行期设置过连接名的话，之后因 MOVED/ASK 新建的节点池也要带上——
                // 否则"此后每条新建连接都带名字"只对当时已存在的池成立。
                if (_clientName is not null)
                {
                    pool.ClientNameOverride = _clientName;
                }

                _pools[key] = pool;
            }

            return pool;
        }
    }

    /// <summary>
    /// 解析 MOVED/ASK 与 ASKING 直连给出的端点。复用 <see cref="RedisEndPoint.Parse"/>：
    /// 它认 IPv6 方括号（旧实现 Split(':', 2) 会把 "[::1]:7001" 解析成主机 "[" + 回落端口 6379，
    /// 于是重定向连向一个不存在的端点），并对端口/主机做同一套校验，不再各处各写一遍。
    /// </summary>
    private static (string Host, int Port) ParseEndPoint(string endpoint)
    {
        RedisEndPoint parsed = RedisEndPoint.Parse(endpoint);
        return (parsed.Host, parsed.Port);
    }

    public async ValueTask DisposeAsync()
    {
        RedisConnectionPool[] pools;
        Task? refresh;
        lock (_stateLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            pools = [.. _pools.Values];
            refresh = _refreshInFlight;
            _pools.Clear();
            _slotMap = [];
        }

        if (refresh is not null)
        {
            try
            {
                await refresh;
            }
            catch
            {
                // 刷新任务内部已消化异常；释放继续执行。
            }
        }

        foreach (RedisConnectionPool pool in pools)
        {
            await pool.DisposeAsync();
        }
    }

    public void DisposeSync()
    {
        RedisConnectionPool[] pools;
        lock (_stateLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            pools = [.. _pools.Values];
            _pools.Clear();
            _slotMap = [];
        }

        foreach (RedisConnectionPool pool in pools)
        {
            pool.DisposeSync();
        }
    }

    public void SetClientName(string? name)
    {
        lock (_stateLock)
        {
            if (_disposed)
            {
                return;
            }

            _clientName = name;
            foreach (RedisConnectionPool pool in _pools.Values)
            {
                pool.ClientNameOverride = name;
            }
        }
    }
}

/// <summary>
/// Redis 集群 CRC16/XMODEM 槽位计算。
/// </summary>
internal static class RedisSlot
{
    private const ushort Polynomial = 0x1021;

    public static int GetSlot(ReadOnlySpan<byte> key)
    {
        int start = key.IndexOf((byte)'{');
        int close = start >= 0 ? key[(start + 1)..].IndexOf((byte)'}') : -1;
        // close 是相对 start+1 的下标：为 0 表示 "{}" 空标签。Redis 规定空标签按整键取槽，
        // 只有标签内至少一个字节才哈希标签内容（真值：foo{}bar → 14292，{} → 15257）。
        ReadOnlySpan<byte> effective = start >= 0 && close > 0 ? key.Slice(start + 1, close) : key;

        ushort crc = 0;
        foreach (byte b in effective)
        {
            crc ^= (ushort)(b << 8);
            for (int i = 0; i < 8; i++)
            {
                crc = (ushort)((crc & 0x8000) != 0 ? (crc << 1) ^ Polynomial : crc << 1);
            }
        }

        return crc % 16384;
    }
}
