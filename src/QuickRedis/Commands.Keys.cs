using System.Globalization;
using QuickRedis.Internal;

namespace QuickRedis;

/// <summary>
/// EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT 的条件（Redis 7.0+）：
/// NX 仅当无过期时设置、XX 仅当已有过期时设置、GT 仅当新过期更晚、LT 仅当新过期更早。
/// GT/LT 与 NX 互斥，由服务器判定。
/// </summary>
[Flags]
public enum ExpireCondition
{
    /// <summary>不带条件</summary>
    None = 0,
    /// <summary>NX：仅当键当前无过期时设置</summary>
    OnlyIfNoTtl = 1,
    /// <summary>XX：仅当键当前有过期时设置</summary>
    OnlyIfHasTtl = 2,
    /// <summary>GT：仅当新过期时间更晚时设置</summary>
    GreaterThan = 4,
    /// <summary>LT：仅当新过期时间更早时设置</summary>
    LessThan = 8,
}

/// <summary>
/// SET 的扩展选项（不含 NX/EX/PX，那些走既有 SetAsync 形参）。
/// ExpireAt（EXAT，Unix 秒）与 ExpireAtMs（PXAT，Unix 毫秒）二选一；KeepTtl 保留原过期。
/// </summary>
public sealed record SetOptions(
    bool OnlyIfExists = false,
    DateTimeOffset? ExpireAt = null,
    long? ExpireAtMs = null,
    bool KeepTtl = false
);

public sealed partial class QuickRedisClient
{
    // ---- Key / 过期 补充 -------------------------------------------------------------------

    /// <summary>EXPIRE 带条件（Redis 7.0+）。</summary>
    public async ValueTask<bool> ExpireAsync(string key, TimeSpan expiry, ExpireCondition condition, CancellationToken cancellationToken = default)
    {
        // 与不带条件的 ExpireAsync 一致使用毫秒：EXPIRE 的秒精度会把 500ms 截断成 0，
        // 而 EXPIRE key 0 会立即删除键。
        var args = StackArgs.Of<string>("PEXPIRE", key, ((long)expiry.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        args.Advance(AppendCondition(args.Free, condition));
        return (await ExecuteSpanAsync(args.Written, key, true, cancellationToken)).ToBoolean();
    }

    /// <summary>PEXPIRE（毫秒）带条件（Redis 7.0+）。</summary>
    public async ValueTask<bool> PExpireAsync(string key, long milliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default)
    {
        var args = StackArgs.Of<string>("PEXPIRE", key, milliseconds.ToString(CultureInfo.InvariantCulture));
        args.Advance(AppendCondition(args.Free, condition));
        return (await ExecuteSpanAsync(args.Written, key, true, cancellationToken)).ToBoolean();
    }

    /// <summary>EXPIREAT 带条件（Redis 7.0+）。</summary>
    public async ValueTask<bool> ExpireAtAsync(string key, DateTimeOffset when, ExpireCondition condition, CancellationToken cancellationToken = default)
    {
        var args = StackArgs.Of<string>("EXPIREAT", key, when.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture));
        args.Advance(AppendCondition(args.Free, condition));
        return (await ExecuteSpanAsync(args.Written, key, true, cancellationToken)).ToBoolean();
    }

    /// <summary>PEXPIREAT（Unix 毫秒）带条件（Redis 7.0+）。</summary>
    public async ValueTask<bool> PExpireAtAsync(string key, long unixMilliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default)
    {
        var args = StackArgs.Of<string>("PEXPIREAT", key, unixMilliseconds.ToString(CultureInfo.InvariantCulture));
        args.Advance(AppendCondition(args.Free, condition));
        return (await ExecuteSpanAsync(args.Written, key, true, cancellationToken)).ToBoolean();
    }

    /// <summary>
    /// SET 扩展选项：XX / EXAT / PXAT / KEEPTTL。
    /// 没有 IDLE——SET 在各版本都没有这个关键字（7.4.9 实测 "v IDLE 5000"、"KEEPTTL IDLE 5000"、
    /// "IDLE 5000 KEEPTTL"、"GET IDLE 5000" 四种写法一律 ERR syntax error），
    /// 而 <c>OBJECT IDLETIME</c> 在该版本只读不写；空闲时长因此不可由客户端设定。
    /// </summary>
    public async ValueTask<bool> SetAsync(string key, RedisValueInput value, SetOptions options, CancellationToken cancellationToken = default)
    {
        if (options.ExpireAt.HasValue && options.ExpireAtMs.HasValue)
        {
            throw new ArgumentException("EXAT 与 PXAT 不能同时使用", nameof(options));
        }

        if (options.KeepTtl && (options.ExpireAt.HasValue || options.ExpireAtMs.HasValue))
        {
            throw new ArgumentException("KEEPTTL 不能与 EXAT/PXAT 同时使用", nameof(options));
        }

        var args = StackArgs.Of<RedisValueInput>("SET", key, value);
        if (options.OnlyIfExists)
        {
            args.Add("XX");
        }

        if (options.ExpireAt.HasValue)
        {
            args.Add("EXAT");
            args.Add(options.ExpireAt.Value.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture));
        }
        else if (options.ExpireAtMs.HasValue)
        {
            args.Add("PXAT");
            args.Add(options.ExpireAtMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (options.KeepTtl)
        {
            args.Add("KEEPTTL");
        }

        return (await ExecuteInputsSpanAsync(key, true, cancellationToken, args.Written)).AsValue().ToBoolean();
    }

    /// <summary>SET … GET（Redis 6.2+）：写入并返回旧值（键原本不存在时为 nil）。</summary>
    public async ValueTask<RedisValue> SetGetAsync(
        string key,
        RedisValueInput value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool onlyIfExists = false,
        CancellationToken cancellationToken = default
    )
    {
        if (onlyIfNotExists && onlyIfExists)
        {
            throw new ArgumentException("NX 与 XX 不能同时使用", nameof(onlyIfExists));
        }

        var args = StackArgs.Of<RedisValueInput>("SET", key, value);
        if (expiry.HasValue)
        {
            args.Add("PX");
            args.Add(((long)expiry.Value.TotalMilliseconds).ToString(CultureInfo.InvariantCulture));
        }

        if (onlyIfNotExists)
        {
            args.Add("NX");
        }

        if (onlyIfExists)
        {
            args.Add("XX");
        }

        args.Add("GET");
        return (await ExecuteInputsSpanAsync(key, true, cancellationToken, args.Written)).AsValue();
    }

    /// <summary>GETEX … EXAT（Unix 秒）。</summary>
    public async ValueTask<RedisValue> GetExAsync(string key, DateTimeOffset expireAt, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["GETEX", key, "EXAT", expireAt.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture)], key, true, cancellationToken);

    /// <summary>GETEX … PXAT（Unix 毫秒）。</summary>
    public async ValueTask<RedisValue> GetExAsync(string key, long expireAtUnixMilliseconds, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["GETEX", key, "PXAT", expireAtUnixMilliseconds.ToString(CultureInfo.InvariantCulture)], key, true, cancellationToken);

    /// <summary>COPY 到指定 db（集群不支持跨 db）。</summary>
    public async ValueTask<bool> CopyAsync(string source, string destination, int database, bool replace = false, CancellationToken cancellationToken = default)
    {
        var args = StackArgs.Of<string>(
            "COPY",
            source,
            destination,
            "DB",
            database.ToString(CultureInfo.InvariantCulture)
        );
        if (replace)
        {
            args.Add("REPLACE");
        }

        return (await ExecuteSpanAsync(args.Written, source, true, cancellationToken)).ToBoolean();
    }

    // ---- OBJECT / MEMORY ------------------------------------------------------------------

    /// <summary>OBJECT ENCODING：内部编码（如 listpack/quicklist/skiplist）。</summary>
    public async ValueTask<RedisValue> ObjectEncodingAsync(string key, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["OBJECT", "ENCODING", key], key, cancellationToken: cancellationToken);

    /// <summary>OBJECT IDLETIME：空闲秒数。</summary>
    public async ValueTask<long> ObjectIdleTimeAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["OBJECT", "IDLETIME", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>OBJECT REFCOUNT：引用计数。</summary>
    public async ValueTask<long> ObjectRefCountAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["OBJECT", "REFCOUNT", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>OBJECT FREQ：LFU 访问频次（需 maxmemory-policy 为 LFU）。</summary>
    public async ValueTask<long> ObjectFreqAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["OBJECT", "FREQ", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>MEMORY USAGE：键占用字节数（samples 控制嵌套类型抽样精度）。</summary>
    public async ValueTask<long?> MemoryUsageAsync(string key, long? samples = null, CancellationToken cancellationToken = default)
    {
        string[] args = samples.HasValue
            ? ["MEMORY", "USAGE", key, "SAMPLES", samples.Value.ToString(CultureInfo.InvariantCulture)]
            : ["MEMORY", "USAGE", key];
        RedisValue value = await ExecuteAsync(args, key, cancellationToken: cancellationToken);
        return value.IsNull ? null : value.ToInt64();
    }

    /// <summary>MEMORY DOCTOR：内存问题诊断文本。</summary>
    public async ValueTask<RedisValue> MemoryDoctorAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["MEMORY", "DOCTOR"], string.Empty, cancellationToken: cancellationToken);

    /// <summary>MEMORY STATS：内存统计（扁平 map 数组）。</summary>
    public ValueTask<RedisResult> MemoryStatsAsync(CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["MEMORY", "STATS"], string.Empty, false, false, cancellationToken);

    // ---- SORT / LCS / WAIT / 库级 ----------------------------------------------------------

    /// <summary>
    /// SORT：by 为外部权重键模式，get 为取值模式（可多个）。写入目标键请用 SortStoreAsync。
    /// 集群下所有涉及的键需同槽。
    /// </summary>
    public async ValueTask<RedisValue[]> SortAsync(
        string key,
        string? by = null,
        IReadOnlyList<string>? get = null,
        long? offset = null,
        long? count = null,
        bool alpha = false,
        bool desc = false,
        CancellationToken cancellationToken = default
    )
    {
        // SORT 在服务器侧带 write 标志（COMMAND INFO sort → write denyoom movablekeys，因为有 STORE 变体），
        // 标成读会在主从/哨兵拓扑下轮询到只读副本并恒报 -READONLY。只读版是 SORT_RO（7.0+）。
        RedisResult result = await ExecuteResultAsync(
            BuildSortArgs("SORT", key, by, get, offset, count, alpha, desc, null),
            key,
            true,
            false,
            cancellationToken
        );
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>SORT … STORE：排序结果写入 destination，返回元素数。</summary>
    public async ValueTask<long> SortStoreAsync(
        string key,
        string destination,
        string? by = null,
        IReadOnlyList<string>? get = null,
        long? offset = null,
        long? count = null,
        bool alpha = false,
        bool desc = false,
        CancellationToken cancellationToken = default
    ) => (await ExecuteResultAsync(
        BuildSortArgs("SORT", key, by, get, offset, count, alpha, desc, destination),
        key,
        true,
        false,
        cancellationToken)).AsValue().ToInt64();

    /// <summary>PTTL：剩余毫秒（-1 无过期，-2 键不存在）。</summary>
    public async ValueTask<long> PTtlAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["PTTL", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>SORT_RO（Redis 7.0+）：只读版 SORT，不支持 STORE。</summary>
    public async ValueTask<RedisValue[]> SortRoAsync(
        string key,
        string? by = null,
        IReadOnlyList<string>? get = null,
        long? offset = null,
        long? count = null,
        bool alpha = false,
        bool desc = false,
        CancellationToken cancellationToken = default
    )
    {
        RedisResult result = await ExecuteResultAsync(
            BuildSortArgs("SORT_RO", key, by, get, offset, count, alpha, desc, null),
            key,
            false,
            false,
            cancellationToken
        );
        return QuickRedisClient.ToValues(result);
    }

    /// <summary>LCS：最长公共子序列（Redis 7.0+），返回子序列字符串。</summary>
    public async ValueTask<RedisValue> LcsAsync(string key1, string key2, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["LCS", key1, key2], key1, cancellationToken: cancellationToken);

    /// <summary>LCS IDX：返回匹配区间结构（Redis 7.0+）。</summary>
    public ValueTask<RedisResult> LcsIdxAsync(string key1, string key2, long? minMatchLen = null, bool withMatchLen = false, CancellationToken cancellationToken = default)
    {
        var args = StackArgs.Of<string>("LCS", key1, key2, "IDX");
        if (minMatchLen.HasValue)
        {
            args.Add("MINMATCHLEN");
            args.Add(minMatchLen.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (withMatchLen)
        {
            args.Add("WITHMATCHLEN");
        }

        return ExecuteResultSpanAsync(args.Written, key1, false, false, cancellationToken);
    }

    /// <summary>
    /// WAIT：等待至少 numReplicas 个副本确认此前写入，返回已确认副本数。
    /// 它是连接作用域且会扣住回复，因此必须走独占连接并标阻塞——放进共享多路复用连接会把同连接
    /// 上其它调用方一起冻住，且确认的是"该连接此前的写入"，池化下计数没有意义。
    /// 注意它等的是**当前连接**发出的写，池化环境下通常返回 0；需要严格等待请用独占连接（事务/管道）。
    /// </summary>
    public async ValueTask<long> WaitAsync(long numReplicas, TimeSpan timeout, CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(
            ["WAIT", numReplicas.ToString(CultureInfo.InvariantCulture), ((long)timeout.TotalMilliseconds).ToString(CultureInfo.InvariantCulture)],
            string.Empty,
            true,
            true,
            cancellationToken)).AsValue().ToInt64();

    /// <summary>FLUSHALL：清空所有库；async=true 后台回收。</summary>
    public async ValueTask<bool> FlushAllAsync(bool async = false, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(async ? ["FLUSHALL", "ASYNC"] : ["FLUSHALL"], string.Empty, true, cancellationToken)).ToBoolean();

    /// <summary>SWAPDB：交换两个库。</summary>
    public async ValueTask<bool> SwapDbAsync(int database1, int database2, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(
            ["SWAPDB", database1.ToString(CultureInfo.InvariantCulture), database2.ToString(CultureInfo.InvariantCulture)],
            string.Empty,
            true,
            cancellationToken)).ToBoolean();

    internal static string[] BuildSortArgs(
        string command,
        string key,
        string? by,
        IReadOnlyList<string>? get,
        long? offset,
        long? count,
        bool alpha,
        bool desc,
        string? store
    )
    {
        if ((offset.HasValue || count.HasValue) && (!offset.HasValue || !count.HasValue))
        {
            throw new ArgumentException("LIMIT 需要 offset 与 count 同时给出");
        }

        // GET 模式数量由调用方决定、没有上界：用池化缓冲而不是 16 槽的栈上参数槽。
        using var args = RentedArgs<string>.Rent(12 + (get?.Count ?? 0) * 2);
        args.Add(command);
        args.Add(key);
        if (!string.IsNullOrEmpty(by))
        {
            args.Add("BY");
            args.Add(by);
        }

        if (offset.HasValue)
        {
            args.Add("LIMIT");
            args.Add(offset.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(count!.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (get is not null)
        {
            foreach (string pattern in get)
            {
                args.Add("GET");
                args.Add(pattern);
            }
        }

        if (alpha)
        {
            args.Add("ALPHA");
        }

        if (desc)
        {
            args.Add("DESC");
        }

        if (!string.IsNullOrEmpty(store))
        {
            args.Add("STORE");
            args.Add(store);
        }

        return args.ToArray();
    }

    /// <summary>把 EXPIRE 的条件词（NX/XX/GT/LT）写进 target，返回写入个数；调用方随后 Advance。</summary>
    internal static int AppendCondition(Span<string> target, ExpireCondition condition)
    {
        int count = 0;
        if ((condition & ExpireCondition.OnlyIfNoTtl) != 0)
        {
            target[count++] = "NX";
        }

        if ((condition & ExpireCondition.OnlyIfHasTtl) != 0)
        {
            target[count++] = "XX";
        }

        if ((condition & ExpireCondition.GreaterThan) != 0)
        {
            target[count++] = "GT";
        }

        if ((condition & ExpireCondition.LessThan) != 0)
        {
            target[count++] = "LT";
        }

        return count;
    }
}
