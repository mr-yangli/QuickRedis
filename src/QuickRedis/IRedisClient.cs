namespace QuickRedis;

/// <summary>
/// Redis 客户端抽象：QuickRedisClient 的接口视图，便于依赖注入与测试替身。
/// 继承 <see cref="IRedisSerializationProvider"/>：所有实现都必须提供 Serialize / Deserialize，
/// 泛型序列化扩展方法因此不需要运行时 is 判断（自定义替身实现时须补上这两个属性）。
/// 一个拓扑注册一个单例即可（内部连接池线程安全）；释放走 <see cref="IAsyncDisposable.DisposeAsync"/>，
/// QuickRedisClient 同时实现 IDisposable，容器用同步 Dispose 释放也不会漏连接。
/// 构造入口仍用 QuickRedisClient 的静态工厂（Standalone / Sentinel / Cluster / MasterReplica / Create）。
/// </summary>
public interface IRedisClient : IAsyncDisposable, IRedisSerializationProvider
{
    RedisTopology Topology { get; }

    /// <summary>同步命令视图（独占连接真同步 I/O，非 sync-over-async；共用连接池与拓扑）。</summary>
    ISyncRedisClient Sync { get; }

    // ---- Distributed Lock ---------------------------------------------------------------

    QuickRedisLock? Acquire(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    );

    ValueTask<QuickRedisLock?> AcquireAsync(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    );

    // ---- String ------------------------------------------------------------------------

    ValueTask<RedisValue> GetAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<bool> SetAsync(
        string key,
        RedisValueInput value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool keepTtl = false,
        CancellationToken cancellationToken = default
    );

    ValueTask<bool> SetNxAsync(string key, RedisValueInput value, int expireSeconds, CancellationToken cancellationToken = default);

    ValueTask<bool> SetExAsync(string key, RedisValueInput value, TimeSpan expiry, CancellationToken cancellationToken = default);

    ValueTask<long> IncrAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> IncrByAsync(string key, long value, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> IncrByFloatAsync(string key, double value, CancellationToken cancellationToken = default);

    ValueTask<long> DecrAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> DecrByAsync(string key, long value, CancellationToken cancellationToken = default);

    ValueTask<long> AppendAsync(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    ValueTask<long> StrLenAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> GetSetAsync(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> GetDelAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> GetExAsync(string key, TimeSpan? expiry = null, bool persist = false, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> GetRangeAsync(string key, long start, long end, CancellationToken cancellationToken = default);

    ValueTask<long> SetRangeAsync(string key, long offset, RedisValueInput value, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> MGetAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    ValueTask MSetAsync(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    ValueTask<bool> MSetNxAsync(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    // ---- Hash --------------------------------------------------------------------------

    ValueTask<RedisValue> HGetAsync(string key, string field, CancellationToken cancellationToken = default);

    long HSet(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    ValueTask<long> HSetAsync(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    ValueTask<bool> HSetNxAsync(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    ValueTask HMSetAsync(string key, IReadOnlyDictionary<string, RedisValueInput> fields, CancellationToken cancellationToken = default);

    ValueTask HMSetAsync(string key, IReadOnlyDictionary<string, string> fields, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> HMGetAsync(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    Dictionary<string, RedisValue> HGetAll(string key, CancellationToken cancellationToken = default);

    ValueTask<Dictionary<string, RedisValue>> HGetAllAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> HDelAsync(string key, params string[] fields);

    ValueTask<long> HDelAsync(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    ValueTask<bool> HExistsAsync(string key, string field, CancellationToken cancellationToken = default);

    ValueTask<long> HLenAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> HKeysAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> HValsAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> HIncrByAsync(string key, string field, long value, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> HIncrByFloatAsync(string key, string field, double value, CancellationToken cancellationToken = default);

    ValueTask<long> HStrLenAsync(string key, string field, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> HRandFieldAsync(string key, int count, bool withValues = false, CancellationToken cancellationToken = default);

    ValueTask<(long Cursor, RedisValue[] Items)> HScanAsync(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Key ---------------------------------------------------------------------------

    ValueTask<long> DelAsync(params string[] keys);

    ValueTask<long> DelAsync(IEnumerable<string> keys, CancellationToken cancellationToken);

    ValueTask<long> UnlinkAsync(params string[] keys);

    ValueTask<bool> ExistsAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> ExistsManyAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    ValueTask<bool> ExpireAsync(string key, TimeSpan expiry, CancellationToken cancellationToken = default);

    ValueTask<bool> ExpireAtAsync(string key, DateTimeOffset when, CancellationToken cancellationToken = default);

    ValueTask<long> ExpireTimeAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> PExpireTimeAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<bool> PersistAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>剩余存活时间（毫秒，PTTL）：-1 永不过期，-2 不存在。</summary>
    ValueTask<long> TtlAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> TypeAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<bool> RenameAsync(string key, string newKey, CancellationToken cancellationToken = default);

    ValueTask<bool> RenameNxAsync(string key, string newKey, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> KeysAsync(string pattern, CancellationToken cancellationToken = default);

    ValueTask<(long Cursor, RedisValue[] Items)> ScanAsync(long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> RandomKeyAsync(CancellationToken cancellationToken = default);

    ValueTask<long> TouchAsync(params string[] keys);

    ValueTask<bool> CopyAsync(string source, string destination, bool replace = false, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> DumpAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<bool> RestoreAsync(string key, long ttlMilliseconds, RedisValueInput payload, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>EXPIRE 带条件（Redis 7.0+）：NX/XX/GT/LT。</summary>
    ValueTask<bool> ExpireAsync(string key, TimeSpan expiry, ExpireCondition condition, CancellationToken cancellationToken = default);

    /// <summary>PEXPIRE（毫秒）带条件（Redis 7.0+）。</summary>
    ValueTask<bool> PExpireAsync(string key, long milliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default);

    /// <summary>EXPIREAT 带条件（Redis 7.0+）。</summary>
    ValueTask<bool> ExpireAtAsync(string key, DateTimeOffset when, ExpireCondition condition, CancellationToken cancellationToken = default);

    /// <summary>PEXPIREAT（Unix 毫秒）带条件（Redis 7.0+）。</summary>
    ValueTask<bool> PExpireAtAsync(string key, long unixMilliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default);

    /// <summary>SET 扩展选项：XX / EXAT / PXAT / KEEPTTL。</summary>
    ValueTask<bool> SetAsync(string key, RedisValueInput value, SetOptions options, CancellationToken cancellationToken = default);

    /// <summary>SET … GET（Redis 6.2+）：写入并返回旧值（原本不存在时为 nil）。</summary>
    ValueTask<RedisValue> SetGetAsync(string key, RedisValueInput value, TimeSpan? expiry = null, bool onlyIfNotExists = false, bool onlyIfExists = false, CancellationToken cancellationToken = default);

    /// <summary>GETEX … EXAT（Unix 秒）。</summary>
    ValueTask<RedisValue> GetExAsync(string key, DateTimeOffset expireAt, CancellationToken cancellationToken = default);

    /// <summary>GETEX … PXAT（Unix 毫秒）。</summary>
    ValueTask<RedisValue> GetExAsync(string key, long expireAtUnixMilliseconds, CancellationToken cancellationToken = default);

    /// <summary>COPY 到指定 db（集群不支持跨 db）。</summary>
    ValueTask<bool> CopyAsync(string source, string destination, int database, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>OBJECT ENCODING：内部编码。</summary>
    ValueTask<RedisValue> ObjectEncodingAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> ObjectIdleTimeAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> ObjectRefCountAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>OBJECT FREQ：需 maxmemory-policy 为 LFU。</summary>
    ValueTask<long> ObjectFreqAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>MEMORY USAGE：键占用字节数，键不存在时 null。</summary>
    ValueTask<long?> MemoryUsageAsync(string key, long? samples = null, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> MemoryDoctorAsync(CancellationToken cancellationToken = default);

    /// <summary>MEMORY STATS：扁平 map 数组。</summary>
    ValueTask<RedisResult> MemoryStatsAsync(CancellationToken cancellationToken = default);

    /// <summary>SORT：写入目标键请用 SortStoreAsync；集群下涉及的键需同槽。</summary>
    ValueTask<RedisValue[]> SortAsync(string key, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default);

    /// <summary>SORT … STORE：排序结果写入 destination，返回元素数。</summary>
    ValueTask<long> SortStoreAsync(string key, string destination, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default);

    /// <summary>PTTL：剩余毫秒（-1 无过期，-2 键不存在）。</summary>
    ValueTask<long> PTtlAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>SORT_RO（Redis 7.0+）：只读版，不支持 STORE。</summary>
    ValueTask<RedisValue[]> SortRoAsync(string key, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default);

    /// <summary>LCS（Redis 7.0+）：最长公共子序列字符串。</summary>
    ValueTask<RedisValue> LcsAsync(string key1, string key2, CancellationToken cancellationToken = default);

    /// <summary>LCS IDX（Redis 7.0+）：匹配区间结构。</summary>
    ValueTask<RedisResult> LcsIdxAsync(string key1, string key2, long? minMatchLen = null, bool withMatchLen = false, CancellationToken cancellationToken = default);

    /// <summary>WAIT：等待副本确认此前写入，返回已确认副本数。</summary>
    ValueTask<long> WaitAsync(long numReplicas, TimeSpan timeout, CancellationToken cancellationToken = default);

    /// <summary>FLUSHALL：清空所有库。</summary>
    ValueTask<bool> FlushAllAsync(bool async = false, CancellationToken cancellationToken = default);

    /// <summary>SWAPDB：交换两个库。</summary>
    ValueTask<bool> SwapDbAsync(int database1, int database2, CancellationToken cancellationToken = default);

    // ---- List --------------------------------------------------------------------------

    ValueTask<long> LPushAsync(string key, params string[] values);

    ValueTask<long> RPushAsync(string key, params string[] values);

    ValueTask<long> LPushXAsync(string key, params string[] values);

    ValueTask<long> RPushXAsync(string key, params string[] values);

    ValueTask<RedisValue> LPopAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> RPopAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<(string Key, RedisValue Value)?> BLPopAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    ValueTask<(string Key, RedisValue Value)?> BRPopAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    ValueTask<long> LLenAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> LRangeAsync(string key, long start, long stop, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> LIndexAsync(string key, long index, CancellationToken cancellationToken = default);

    ValueTask<long> LRemAsync(string key, long count, string value, CancellationToken cancellationToken = default);

    ValueTask<bool> LSetAsync(string key, long index, string value, CancellationToken cancellationToken = default);

    ValueTask<bool> LTrimAsync(string key, long start, long stop, CancellationToken cancellationToken = default);

    ValueTask<long> LInsertAsync(string key, bool before, string pivot, string value, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> LMoveAsync(string source, string destination, RedisListSide from, RedisListSide to, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> RPopLPushAsync(string source, string destination, CancellationToken cancellationToken = default);

    ValueTask<long?> LPosAsync(string key, string element, long? rank = null, long? maxLen = null, CancellationToken cancellationToken = default);

    /// <summary>LPOP 带 count（Redis 6.2+）：一次弹出多个，键不存在时返回空数组。</summary>
    ValueTask<RedisValue[]> LPopAsync(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>RPOP 带 count（Redis 6.2+）。</summary>
    ValueTask<RedisValue[]> RPopAsync(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>LPOS COUNT（Redis 6.0.6+）：返回最多 count 个匹配下标；与单值 LPosAsync 分开命名以避免重载歧义。</summary>
    ValueTask<long[]> LPosCountAsync(string key, string element, int count, long? rank = null, long? maxLen = null, CancellationToken cancellationToken = default);

    /// <summary>BLMOVE（Redis 6.2+）：阻塞版 LMOVE，超时返回 nil。</summary>
    ValueTask<RedisValue> BLMoveAsync(string source, string destination, RedisListSide from, RedisListSide to, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>LMPOP（Redis 7.0+）：从第一个非空列表弹出 count 个元素；全空返回 null。</summary>
    ValueTask<(string Key, RedisValue[] Values)?> LMPopAsync(IEnumerable<string> keys, RedisListSide side, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>BLMPOP（Redis 7.0+）：阻塞版 LMPOP，超时返回 null。</summary>
    ValueTask<(string Key, RedisValue[] Values)?> BLMPopAsync(double timeoutSeconds, IEnumerable<string> keys, RedisListSide side, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>ZMPOP（Redis 7.0+）：从第一个非空排序集弹出 count 个成员；min=true 取最小端。</summary>
    ValueTask<(string Key, (string Member, double Score)[] Items)?> ZMPopAsync(IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default);

    // ---- Set ---------------------------------------------------------------------------

    ValueTask<long> SAddAsync(string key, params string[] members);

    ValueTask<long> SRemAsync(string key, params string[] members);

    ValueTask<RedisValue[]> SMembersAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<bool> SIsMemberAsync(string key, string member, CancellationToken cancellationToken = default);

    ValueTask<bool[]> SMIsMemberAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    ValueTask<long> SCardAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> SPopAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>SPOP 带 count：随机弹出多个成员。</summary>
    ValueTask<RedisValue[]> SPopAsync(string key, int count, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> SRandMemberAsync(string key, int count, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> SUnionAsync(params string[] keys);

    ValueTask<RedisValue[]> SInterAsync(params string[] keys);

    ValueTask<RedisValue[]> SDiffAsync(params string[] keys);

    ValueTask<bool> SMoveAsync(string source, string destination, string member, CancellationToken cancellationToken = default);

    ValueTask<long> SUnionStoreAsync(string destination, params string[] keys);

    ValueTask<long> SInterStoreAsync(string destination, params string[] keys);

    ValueTask<long> SDiffStoreAsync(string destination, params string[] keys);

    ValueTask<long> SInterCardAsync(IEnumerable<string> keys, long? limit = null, CancellationToken cancellationToken = default);

    ValueTask<(long Cursor, RedisValue[] Items)> SScanAsync(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Sorted Set ---------------------------------------------------------------------

    ValueTask<long> ZAddAsync(string key, IEnumerable<KeyValuePair<double, string>> members, CancellationToken cancellationToken = default);

    ValueTask<long> ZRemAsync(string key, params string[] members);

    ValueTask<RedisValue> ZScoreAsync(string key, string member, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZMScoreAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    ValueTask<long> ZCardAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> ZCountAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZRangeAsync(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZRevRangeAsync(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZRangeByScoreAsync(string key, string min, string max, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZRevRangeByScoreAsync(string key, string max, string min, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZRANK：成员排名（0 起）；成员不存在返回 null。</summary>
    ValueTask<long?> ZRankAsync(string key, string member, CancellationToken cancellationToken = default);

    ValueTask<long?> ZRevRankAsync(string key, string member, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> ZIncrByAsync(string key, double increment, string member, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZPopMinAsync(string key, int count = 1, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZPopMaxAsync(string key, int count = 1, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ZRandMemberAsync(string key, int count, bool withScores = false, CancellationToken cancellationToken = default);

    ValueTask<long> ZRemRangeByScoreAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    ValueTask<long> ZRemRangeByRankAsync(string key, long start, long stop, CancellationToken cancellationToken = default);

    ValueTask<long> ZUnionStoreAsync(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    ValueTask<long> ZInterStoreAsync(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    ValueTask<(long Cursor, RedisValue[] Items)> ZScanAsync(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>带修饰符的 ZADD（NX/XX/GT/LT/CH）；GT/LT 需 Redis 6.2+，INCR 请用 ZAddIncrAsync。</summary>
    ValueTask<long> ZAddAsync(string key, IEnumerable<KeyValuePair<double, string>> members, ZAddFlags flags, CancellationToken cancellationToken = default);

    /// <summary>ZADD INCR：累加单个成员分数，返回新分数；NX/XX 条件不满足时返回 nil。</summary>
    ValueTask<RedisValue> ZAddIncrAsync(string key, double increment, string member, ZAddFlags flags = ZAddFlags.None, CancellationToken cancellationToken = default);

    /// <summary>ZDIFF（Redis 6.2+）：第一个集合减去其余集合；集群下多键需同槽。</summary>
    ValueTask<RedisValue[]> ZDiffAsync(IReadOnlyList<string> keys, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZUNION（Redis 6.2+）：并集，可带权重与聚合方式（SUM/MIN/MAX）。</summary>
    ValueTask<RedisValue[]> ZUnionAsync(IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZINTER（Redis 6.2+）：交集，可带权重与聚合方式。</summary>
    ValueTask<RedisValue[]> ZInterAsync(IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZDIFFSTORE（Redis 6.2+）：差集写入 destination，返回成员数。</summary>
    ValueTask<long> ZDiffStoreAsync(string destination, IReadOnlyList<string> keys, CancellationToken cancellationToken = default);

    /// <summary>ZRANGESTORE（Redis 6.2+）：LIMIT 只在 byScore=true 时有效且需 offset/count 成对给出。</summary>
    ValueTask<long> ZRangeStoreAsync(string destination, string source, string start, string stop, bool byScore = false, bool rev = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZRANGEBYLEX：字典序区间（要求集合内成员分数相同）。</summary>
    ValueTask<RedisValue[]> ZRangeByLexAsync(string key, string min, string max, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANGEBYLEX：字典序反向（max 在前）。</summary>
    ValueTask<RedisValue[]> ZRevRangeByLexAsync(string key, string max, string min, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    ValueTask<long> ZLexCountAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    ValueTask<long> ZRemRangeByLexAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMIN：阻塞弹出最小成员，超时返回 null。</summary>
    ValueTask<(string Key, string Member, double Score)?> BZPopMinAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMAX：阻塞弹出最大成员，超时返回 null。</summary>
    ValueTask<(string Key, string Member, double Score)?> BZPopMaxAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZMPOP（Redis 7.0+）：从第一个非空集合阻塞弹出 count 个成员；min=true 取最小端。</summary>
    ValueTask<(string Key, (string Member, double Score)[] Items)?> BZMPOPAsync(double timeoutSeconds, IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default);

    // ---- Bitmap / HyperLogLog / Geo -------------------------------------------------------

    ValueTask<bool> SetBitAsync(string key, long offset, bool value, CancellationToken cancellationToken = default);

    ValueTask<bool> GetBitAsync(string key, long offset, CancellationToken cancellationToken = default);

    ValueTask<long> BitCountAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> BitCountAsync(string key, long start, long end, CancellationToken cancellationToken = default);

    ValueTask<long> BitPosAsync(string key, bool bit, long? start = null, long? end = null, CancellationToken cancellationToken = default);

    ValueTask<long> BitOpAsync(string operation, string destination, params string[] keys);

    ValueTask<long> PfAddAsync(string key, params string[] elements);

    ValueTask<long> PfCountAsync(params string[] keys);

    ValueTask<bool> PfMergeAsync(string destination, params string[] sources);

    ValueTask<long> GeoAddAsync(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> GeoDistanceAsync(string key, string member1, string member2, string unit = "km", CancellationToken cancellationToken = default);

    ValueTask<(double Longitude, double Latitude)?[]> GeoPosAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> GeoHashAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>GEOADD 带 NX/XX/CH（NX 与 XX 互斥由服务器判定）。</summary>
    ValueTask<long> GeoAddAsync(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, bool nx, bool xx, bool ch = false, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCH（Redis 6.2+）：经纬度圆心 + 半径。</summary>
    ValueTask<GeoSearchResult[]> GeoSearchAsync(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCH（Redis 6.2+）：已有成员圆心 + 半径。</summary>
    ValueTask<GeoSearchResult[]> GeoSearchFromMemberAsync(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCH（Redis 6.2+）：经纬度中心 + 矩形。</summary>
    ValueTask<GeoSearchResult[]> GeoSearchByBoxAsync(string key, double longitude, double latitude, double width, double height, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCHSTORE（Redis 6.2+）：结果写入 destination（排序集），返回成员数；不支持 With* 选项。</summary>
    ValueTask<long> GeoSearchStoreAsync(string destination, string source, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUS（Redis 3.2+，6.2 起建议改用 GEOSEARCH）。</summary>
    ValueTask<GeoSearchResult[]> GeoRadiusAsync(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUSBYMEMBER：以已有成员为圆心。</summary>
    ValueTask<GeoSearchResult[]> GeoRadiusByMemberAsync(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUS … STORE：结果写入 destination，返回成员数。</summary>
    ValueTask<long> GeoRadiusStoreAsync(string destination, string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>BITFIELD：GET/SET/INCRBY 子操作序列，返回与操作一一对应的结果（越界/FAIL 溢出为 nil）。</summary>
    ValueTask<RedisValue[]> BitFieldAsync(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default);

    /// <summary>BITFIELD_RO（Redis 6.2+）：只读副本，只允许 GET。</summary>
    ValueTask<RedisValue[]> BitFieldRoAsync(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default);

    /// <summary>BITCOUNT 带索引单位（Redis 7.0+）：bitIndex=true 按位计，否则按字节。</summary>
    ValueTask<long> BitCountAsync(string key, long start, long end, bool bitIndex, CancellationToken cancellationToken = default);

    /// <summary>BITPOS 带索引单位（Redis 7.0+）。</summary>
    ValueTask<long> BitPosAsync(string key, bool bit, long start, long end, bool bitIndex, CancellationToken cancellationToken = default);

    // ---- Stream ---------------------------------------------------------------------------

    /// <summary>追加流条目，返回条目 ID（如 "1638126030001-0"）。</summary>
    ValueTask<RedisValue> XAddAsync(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string? id = null,
        CancellationToken cancellationToken = default
    );

    ValueTask<RedisValue> XAddAsync(string key, string field, string value, CancellationToken cancellationToken = default);

    ValueTask<long> XLenAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisResult[]> XRangeAsync(string key, string start = "-", string end = "+", long? count = null, CancellationToken cancellationToken = default);

    ValueTask<RedisResult[]> XRevRangeAsync(string key, string end = "+", string start = "-", long? count = null, CancellationToken cancellationToken = default);

    ValueTask<RedisResult[]> XReadAsync(IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, CancellationToken cancellationToken = default);

    ValueTask<RedisResult[]> XReadGroupAsync(string group, string consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, bool noAck = false, CancellationToken cancellationToken = default);

    ValueTask<bool> XGroupCreateAsync(string key, string group, string id = "$", bool mkStream = false, CancellationToken cancellationToken = default);

    ValueTask<long> XAckAsync(string key, string group, params string[] ids);

    ValueTask<long> XDelAsync(string key, params string[] ids);

    ValueTask<long> XTrimAsync(string key, long maxLen, bool approximate = true, CancellationToken cancellationToken = default);

    /// <summary>XADD 带裁剪（MAXLEN/MINID，可带 ~ 与 LIMIT）与 NOMKSTREAM；流不存在且 noMkStream=true 时返回 nil。</summary>
    ValueTask<RedisValue> XAddAsync(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string? id,
        StreamTrimOptions? trim,
        bool noMkStream = false,
        CancellationToken cancellationToken = default
    );

    /// <summary>XTRIM 按 MAXLEN/MINID 裁剪（MINID/LIMIT 需 Redis 6.2+）。</summary>
    ValueTask<long> XTrimAsync(string key, StreamTrimOptions trim, CancellationToken cancellationToken = default);

    /// <summary>XPENDING 摘要：待确认总数、最小/最大 ID、各消费者待确认数。</summary>
    ValueTask<StreamPendingSummary> XPendingAsync(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XPENDING 明细：按 ID 区间取条目，可按消费者与最小空闲时间过滤（IDLE 需 6.2+）。</summary>
    ValueTask<StreamPendingEntry[]> XPendingAsync(
        string key,
        string group,
        string start,
        string end,
        long count,
        string? consumer = null,
        long? idleMs = null,
        CancellationToken cancellationToken = default
    );

    /// <summary>XCLAIM：转交待确认条目；justId=true 时回复元素是 ID 标量而非条目表。</summary>
    ValueTask<RedisResult[]> XClaimAsync(
        string key,
        string group,
        string consumer,
        long minIdleMs,
        IEnumerable<string> ids,
        long? idleMs = null,
        long? timeUnixMs = null,
        long? retryCount = null,
        bool force = false,
        bool justId = false,
        CancellationToken cancellationToken = default
    );

    /// <summary>XAUTOCLAIM（Redis 6.2+）：返回下一轮游标、认领到的条目、已删除 ID（7.0+ 才有第三项）。</summary>
    ValueTask<(string NextCursor, RedisResult[] Entries, string[] DeletedIds)> XAutoClaimAsync(
        string key,
        string group,
        string consumer,
        long minIdleMs,
        string start = "0-0",
        long? count = null,
        bool justId = false,
        CancellationToken cancellationToken = default
    );

    /// <summary>XINFO STREAM：扁平 map 数组，用 AsArray 成对取。</summary>
    ValueTask<RedisResult> XInfoStreamAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisResult[]> XInfoGroupsAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<RedisResult[]> XInfoConsumersAsync(string key, string group, CancellationToken cancellationToken = default);

    ValueTask<bool> XGroupSetIdAsync(string key, string group, string id, CancellationToken cancellationToken = default);

    ValueTask<bool> XGroupCreateConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default);

    /// <summary>XGROUP DELCONSUMER：返回该消费者被丢弃的待确认条目数。</summary>
    ValueTask<long> XGroupDelConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default);

    ValueTask<long> XGroupDestroyAsync(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XSETID：重设流的最后 ID（不删除条目）。</summary>
    ValueTask<bool> XSetIdAsync(string key, string lastId, CancellationToken cancellationToken = default);

    // ---- Script ---------------------------------------------------------------------------

    ValueTask<RedisValue> EvalAsync(
        string script,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    ValueTask<RedisValue> EvalAsync(string script, CancellationToken cancellationToken = default);

    /// <summary>预编码脚本的 EVAL（热路径：脚本字节只编码一次）；无 key 传 <see cref="string.Empty"/>；标量/表均保真。</summary>
    ValueTask<RedisResult> EvalAsync(
        byte[] script,
        string key,
        IReadOnlyList<RedisValueInput>? arguments = null,
        CancellationToken cancellationToken = default
    );

    /// <summary>同步版预编码 EVAL（独占连接同步 I/O）。</summary>
    RedisResult Eval(
        byte[] script,
        string key,
        IReadOnlyList<RedisValueInput>? arguments = null,
        CancellationToken cancellationToken = default
    );

    ValueTask<RedisValue> EvalShaAsync(
        string sha1,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    ValueTask<RedisValue> ScriptLoadAsync(string script, CancellationToken cancellationToken = default);

    ValueTask<bool[]> ScriptExistsAsync(params string[] sha1s);

    ValueTask<bool> ScriptFlushAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// EVALSHA + NOSCRIPT 自动重载：服务器脚本缓存被清空时用 <paramref name="script"/> 重新 LOAD 并重试一次。
    /// 只给 sha1 的 <see cref="EvalShaAsync(string, IReadOnlyList{string}, IReadOnlyList{string}, CancellationToken)"/> 无法重载。
    /// </summary>
    ValueTask<RedisValue> EvalShaAsync(
        string sha1,
        string script,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    /// <summary>SCRIPT KILL：终止当前正在执行的只读脚本。</summary>
    ValueTask<bool> ScriptKillAsync(CancellationToken cancellationToken = default);

    /// <summary>带取消令牌的 SCRIPT EXISTS（params 必须是尾参，故 ct 位于其前）。</summary>
    ValueTask<bool[]> ScriptExistsAsync(CancellationToken cancellationToken, params string[] sha1s);

    // ---- Function（Redis 7.0+；节点本地状态，集群下需逐主节点执行）--------------------------

    /// <summary>FCALL：按第一个 key 定槽；返回完整回复结构，表用 AsArray。</summary>
    ValueTask<RedisResult> FcallAsync(
        string function,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    /// <summary>FCALL_RO：只读函数副本，集群下可路由到副本。</summary>
    ValueTask<RedisResult> FcallRoAsync(
        string function,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    /// <summary>FUNCTION LOAD：载入函数库并返回库名；replace=true 覆盖同名库。</summary>
    ValueTask<RedisValue> FunctionLoadAsync(string libraryCode, bool replace = false, CancellationToken cancellationToken = default);

    ValueTask<bool> FunctionDeleteAsync(string libraryName, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION LIST：嵌套数组；withCode=true 附带源码。</summary>
    ValueTask<RedisResult> FunctionListAsync(string? libraryName = null, bool withCode = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION DUMP：导出全部函数库的二进制载荷。</summary>
    ValueTask<RedisValue> FunctionDumpAsync(CancellationToken cancellationToken = default);

    /// <summary>FUNCTION RESTORE：policy 取 FLUSH / APPEND / REPLACE。</summary>
    ValueTask<bool> FunctionRestoreAsync(RedisValueInput payload, string? policy = null, CancellationToken cancellationToken = default);

    ValueTask<bool> FunctionFlushAsync(bool async = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION STATS：运行中函数与引擎统计（嵌套数组）。</summary>
    ValueTask<RedisResult> FunctionStatsAsync(CancellationToken cancellationToken = default);

    // ---- Server ---------------------------------------------------------------------------

    ValueTask<bool> PingAsync(CancellationToken cancellationToken = default);

    ValueTask<RedisValue> InfoAsync(string section = "server", CancellationToken cancellationToken = default);

    ValueTask<long> DbSizeAsync(CancellationToken cancellationToken = default);

    ValueTask FlushDbAsync(CancellationToken cancellationToken = default);

    ValueTask<(long Seconds, long Microseconds)> TimeAsync(CancellationToken cancellationToken = default);

    ValueTask<Dictionary<string, string>> ConfigGetAsync(string parameter, CancellationToken cancellationToken = default);

    ValueTask<bool> ConfigSetAsync(string parameter, string value, CancellationToken cancellationToken = default);

    ValueTask<bool> ClientSetNameAsync(string name, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> ClientGetNameAsync(CancellationToken cancellationToken = default);

    ValueTask<RedisValue> ClusterInfoAsync(CancellationToken cancellationToken = default);

    ValueTask<RedisValue> ClusterNodesAsync(CancellationToken cancellationToken = default);

    // ---- 集群扇出遍历 / CLUSTER 子命令 / 分片 PubSub -----------------------------------------

    /// <summary>
    /// 遍历整个键空间：集群下自动扇出到全部主节点逐槽走完游标（既有 <see cref="ScanAsync"/> 只打到一个节点）。
    /// type 为 SCAN TYPE 过滤（Redis 7.0+）。
    /// </summary>
    IAsyncEnumerable<string> ScanKeysAsync(string? match = null, long count = 100, string? type = null, CancellationToken cancellationToken = default);

    /// <summary>ScanKeysAsync 的收集版。</summary>
    ValueTask<string[]> ScanKeysAllAsync(string? match = null, long count = 100, string? type = null, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER SLOTS：槽区间与主从端点。</summary>
    ValueTask<RedisResult> ClusterSlotsAsync(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER SHARDS（Redis 7.0+）。</summary>
    ValueTask<RedisResult> ClusterShardsAsync(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER KEYSLOT：服务器真值槽位，可用于校验客户端槽位计算。</summary>
    ValueTask<long> ClusterKeySlotAsync(string key, CancellationToken cancellationToken = default);

    ValueTask<long> ClusterCountKeysInSlotAsync(int slot, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ClusterGetKeysInSlotAsync(int slot, long count, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> ClusterReplicasAsync(string nodeId, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> ClusterMyIdAsync(CancellationToken cancellationToken = default);

    /// <summary>SPUBLISH（Redis 7.0+）：向分片频道发布，按 channel 定槽，返回接收者数。</summary>
    ValueTask<long> SPublishAsync(string channel, string message, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB SHARDCHANNELS（Redis 7.0+）。</summary>
    ValueTask<RedisValue[]> PubSubShardChannelsAsync(string? pattern = null, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB SHARDNUMSUB（Redis 7.0+）：扁平 频道/数量 数组。</summary>
    ValueTask<RedisResult> PubSubShardNumSubAsync(IEnumerable<string> channels, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB NUMPAT：活跃模式订阅数。</summary>
    ValueTask<long> PubSubNumPatAsync(CancellationToken cancellationToken = default);

    // ---- SLOWLOG / ACL / CLIENT / COMMAND / LATENCY ------------------------------------------

    /// <summary>SLOWLOG GET：嵌套数组。</summary>
    ValueTask<RedisResult> SlowLogGetAsync(long? count = null, CancellationToken cancellationToken = default);

    ValueTask<long> SlowLogLenAsync(CancellationToken cancellationToken = default);

    ValueTask<bool> SlowLogResetAsync(CancellationToken cancellationToken = default);

    /// <summary>ACL WHOAMI（Redis 6.0+）。</summary>
    ValueTask<RedisValue> AclWhoAmIAsync(CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> AclListAsync(CancellationToken cancellationToken = default);

    /// <summary>ACL GETUSER：扁平 map 数组。</summary>
    ValueTask<RedisResult> AclGetUserAsync(string username, CancellationToken cancellationToken = default);

    /// <summary>ACL CAT：category 为空时列出全部分类。</summary>
    ValueTask<RedisValue[]> AclCatAsync(string? category = null, CancellationToken cancellationToken = default);

    ValueTask<RedisValue> ClientListAsync(CancellationToken cancellationToken = default);

    ValueTask<long> ClientIdAsync(CancellationToken cancellationToken = default);

    ValueTask<RedisValue> ClientInfoAsync(CancellationToken cancellationToken = default);

    /// <summary>CLIENT GETREDIR：-1 表示未开启键空间通知重定向。</summary>
    ValueTask<long> ClientGetRedirAsync(CancellationToken cancellationToken = default);

    /// <summary>CLIENT UNBLOCK：timeout=true 按超时解除，否则按错误解除。</summary>
    ValueTask<bool> ClientUnblockAsync(long clientId, bool timeout = false, CancellationToken cancellationToken = default);

    ValueTask<long> CommandCountAsync(CancellationToken cancellationToken = default);

    ValueTask<RedisResult> CommandInfoAsync(IEnumerable<string> commands, CancellationToken cancellationToken = default);

    ValueTask<RedisResult> LatencyLatestAsync(CancellationToken cancellationToken = default);

    ValueTask<RedisResult> LatencyHistoryAsync(string eventName, CancellationToken cancellationToken = default);

    /// <summary>LATENCY RESET：返回被重置的事件数。</summary>
    ValueTask<long> LatencyResetAsync(IEnumerable<string>? eventNames = null, CancellationToken cancellationToken = default);

    // ---- Pub/Sub ---------------------------------------------------------------------------

    ValueTask<long> PublishAsync(string channel, string message, CancellationToken cancellationToken = default);

    /// <summary>创建专用订阅者（独占连接）；回调 onMessage(频道, 内容)、onPatternMessage(模式, 频道, 内容)。</summary>
    ValueTask<QuickRedisSubscriber> SubscribeAsync(
        Action<string, RedisValue> onMessage,
        Action<string, string, RedisValue>? onPatternMessage = null,
        CancellationToken cancellationToken = default
    );

    ValueTask<RedisValue[]> PubSubChannelsAsync(string? pattern = null, CancellationToken cancellationToken = default);

    ValueTask<RedisValue[]> PubSubNumSubAsync(IEnumerable<string> channels, CancellationToken cancellationToken = default);

    // ---- Transaction / Pipeline -------------------------------------------------------------

    ValueTask<QuickRedisTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default);

    ValueTask<QuickRedisTransaction> BeginTransactionAsync(IEnumerable<string> watchKeys, CancellationToken cancellationToken = default);

    /// <summary>管道：一次性发送多条命令并按顺序读取回复（同一路由节点）。</summary>
    ValueTask<RedisResult[]> PipelineAsync(IReadOnlyList<string[]> commands, CancellationToken cancellationToken = default);

    // ---- 原始命令直通 -----------------------------------------------------------------------
    // 与 ISyncRedisClient.Execute / ExecuteInputs 一一对应：未封装的命令不必等版本。
    // key 用于集群定槽与读写路由，无 key 命令传 string.Empty；write 标记该命令是否写。

    /// <summary>执行任意命令，保留完整回复结构（表用 AsArray、标量用 AsValue）；服务端错误抛 <see cref="RedisServerException"/>。</summary>
    ValueTask<RedisResult> ExecuteAsync(string key, bool write, params string[] arguments);

    /// <summary>带取消令牌的重载（params 必须是尾参，故 ct 位于其前）。</summary>
    ValueTask<RedisResult> ExecuteAsync(string key, bool write, CancellationToken cancellationToken, params string[] arguments);

    /// <summary>二进制安全的原始命令直通：参数走 <see cref="RedisValueInput"/>，不经字符串中转。</summary>
    ValueTask<RedisResult> ExecuteInputsAsync(string key, bool write, params RedisValueInput[] arguments);

    /// <summary>带取消令牌的重载（params 必须是尾参，故 ct 位于其前）。</summary>
    ValueTask<RedisResult> ExecuteInputsAsync(string key, bool write, CancellationToken cancellationToken, params RedisValueInput[] arguments);
}
