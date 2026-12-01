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
    /// <summary>当前客户端的拓扑类型</summary>
    RedisTopology Topology { get; }

    /// <summary>同步命令视图（独占连接真同步 I/O，非 sync-over-async；共用连接池与拓扑）。</summary>
    ISyncRedisClient Sync { get; }

    // ---- Distributed Lock ---------------------------------------------------------------

    /// <summary>同步获取分布式锁；超时返回 null</summary>
    QuickRedisLock? Acquire(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    );

    /// <summary>异步获取分布式锁；超时返回 null</summary>
    ValueTask<QuickRedisLock?> AcquireAsync(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    );

    // ---- String ------------------------------------------------------------------------

    /// <summary>GET：读取字符串值；键不存在返回 nil</summary>
    ValueTask<RedisValue> GetAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>SET：写入字符串值，可带过期/NX/XX/KEEPTTL；返回是否写入</summary>
    ValueTask<bool> SetAsync(
        string key,
        RedisValueInput value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool keepTtl = false,
        CancellationToken cancellationToken = default
    );

    /// <summary>SETNX：仅在键不存在时写入并设过期</summary>
    ValueTask<bool> SetNxAsync(string key, RedisValueInput value, int expireSeconds, CancellationToken cancellationToken = default);

    /// <summary>SETEX：写入并设置过期秒数</summary>
    ValueTask<bool> SetExAsync(string key, RedisValueInput value, TimeSpan expiry, CancellationToken cancellationToken = default);

    /// <summary>INCR：整数自增 1</summary>
    ValueTask<long> IncrAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>INCRBY：整数按增量变化</summary>
    ValueTask<long> IncrByAsync(string key, long value, CancellationToken cancellationToken = default);

    /// <summary>INCRBYFLOAT：浮点增量变化</summary>
    ValueTask<RedisValue> IncrByFloatAsync(string key, double value, CancellationToken cancellationToken = default);

    /// <summary>DECR：整数自减 1</summary>
    ValueTask<long> DecrAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>DECRBY：整数按减量变化</summary>
    ValueTask<long> DecrByAsync(string key, long value, CancellationToken cancellationToken = default);

    /// <summary>APPEND：追加到字符串尾部，返回新长度</summary>
    ValueTask<long> AppendAsync(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>STRLEN：字符串长度（字节）</summary>
    ValueTask<long> StrLenAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>GETSET：写入新值并返回旧值</summary>
    ValueTask<RedisValue> GetSetAsync(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>GETDEL（6.2+）：取值并删除键</summary>
    ValueTask<RedisValue> GetDelAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>GETEX：取值并按需设置过期</summary>
    ValueTask<RedisValue> GetExAsync(string key, TimeSpan? expiry = null, bool persist = false, CancellationToken cancellationToken = default);

    /// <summary>GETRANGE：取子串（含端点，支持负下标）</summary>
    ValueTask<RedisValue> GetRangeAsync(string key, long start, long end, CancellationToken cancellationToken = default);

    /// <summary>SETRANGE：从偏移处覆写子串</summary>
    ValueTask<long> SetRangeAsync(string key, long offset, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>MGET：批量取值，缺失位置为 nil（集群下需同槽）</summary>
    ValueTask<RedisValue[]> MGetAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    /// <summary>MSET：批量写入（集群下需同槽）</summary>
    ValueTask MSetAsync(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    /// <summary>MSETNX：批量写入，任一键已存在则整批不写</summary>
    ValueTask<bool> MSetNxAsync(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    // ---- Hash --------------------------------------------------------------------------

    /// <summary>HGET：取哈希字段值</summary>
    ValueTask<RedisValue> HGetAsync(string key, string field, CancellationToken cancellationToken = default);

    /// <summary>HSET：设置哈希字段，返回新增字段数</summary>
    long HSet(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>HSET：设置哈希字段，返回新增字段数</summary>
    ValueTask<long> HSetAsync(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>HSETNX：字段已存在时不覆盖</summary>
    ValueTask<bool> HSetNxAsync(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
    ValueTask HMSetAsync(string key, IReadOnlyDictionary<string, RedisValueInput> fields, CancellationToken cancellationToken = default);

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
    ValueTask HMSetAsync(string key, IReadOnlyDictionary<string, string> fields, CancellationToken cancellationToken = default);

    /// <summary>HMGET：批量取字段，缺失为 nil</summary>
    ValueTask<RedisValue[]> HMGetAsync(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    /// <summary>HGETALL：取全部字段与值</summary>
    Dictionary<string, RedisValue> HGetAll(string key, CancellationToken cancellationToken = default);

    /// <summary>HGETALL：取全部字段与值</summary>
    ValueTask<Dictionary<string, RedisValue>> HGetAllAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>HDEL：删除字段，返回删除数</summary>
    ValueTask<long> HDelAsync(string key, params string[] fields);

    /// <summary>HDEL：删除字段，返回删除数</summary>
    ValueTask<long> HDelAsync(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    /// <summary>HEXISTS：字段是否存在</summary>
    ValueTask<bool> HExistsAsync(string key, string field, CancellationToken cancellationToken = default);

    /// <summary>HLEN：字段数量</summary>
    ValueTask<long> HLenAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>HKEYS：全部字段名</summary>
    ValueTask<RedisValue[]> HKeysAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>HVALS：全部字段值</summary>
    ValueTask<RedisValue[]> HValsAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>HINCRBY：哈希字段整数增减</summary>
    ValueTask<long> HIncrByAsync(string key, string field, long value, CancellationToken cancellationToken = default);

    /// <summary>HINCRBYFLOAT：哈希字段浮点增减</summary>
    ValueTask<RedisValue> HIncrByFloatAsync(string key, string field, double value, CancellationToken cancellationToken = default);

    /// <summary>HSTRLEN：字段值的长度</summary>
    ValueTask<long> HStrLenAsync(string key, string field, CancellationToken cancellationToken = default);

    /// <summary>HRANDFIELD（6.2+）：随机取字段</summary>
    ValueTask<RedisValue[]> HRandFieldAsync(string key, int count, bool withValues = false, CancellationToken cancellationToken = default);

    /// <summary>HSCAN：增量遍历哈希字段</summary>
    ValueTask<(long Cursor, RedisValue[] Items)> HScanAsync(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Key ---------------------------------------------------------------------------

    /// <summary>DEL：删除键，返回删除数</summary>
    ValueTask<long> DelAsync(params string[] keys);

    /// <summary>DEL：删除键，返回删除数</summary>
    ValueTask<long> DelAsync(IEnumerable<string> keys, CancellationToken cancellationToken);

    /// <summary>UNLINK：异步删除（后台回收），返回删除数</summary>
    ValueTask<long> UnlinkAsync(params string[] keys);

    /// <summary>EXISTS：键是否存在</summary>
    ValueTask<bool> ExistsAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>EXISTS：批量统计存在的键数</summary>
    ValueTask<long> ExistsManyAsync(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    /// <summary>EXPIRE：设置相对过期</summary>
    ValueTask<bool> ExpireAsync(string key, TimeSpan expiry, CancellationToken cancellationToken = default);

    /// <summary>EXPIREAT：设置绝对过期时刻</summary>
    ValueTask<bool> ExpireAtAsync(string key, DateTimeOffset when, CancellationToken cancellationToken = default);

    /// <summary>EXPIRETIME（7.0+）：过期时刻的 Unix 秒</summary>
    ValueTask<long> ExpireTimeAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>PEXPIRETIME（7.0+）：过期时刻的 Unix 毫秒</summary>
    ValueTask<long> PExpireTimeAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>PERSIST：移除过期时间</summary>
    ValueTask<bool> PersistAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>剩余存活时间（毫秒，PTTL）：-1 永不过期，-2 不存在。</summary>
    ValueTask<long> TtlAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>TYPE：键的数据类型</summary>
    ValueTask<RedisValue> TypeAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>RENAME：重命名（覆盖已有目标键）</summary>
    ValueTask<bool> RenameAsync(string key, string newKey, CancellationToken cancellationToken = default);

    /// <summary>RENAMENX：目标键不存在时才重命名</summary>
    ValueTask<bool> RenameNxAsync(string key, string newKey, CancellationToken cancellationToken = default);

    /// <summary>KEYS：按模式列出键（阻塞式，生产慎用；集群下只打到路由节点）</summary>
    ValueTask<RedisValue[]> KeysAsync(string pattern, CancellationToken cancellationToken = default);

    /// <summary>SCAN：增量遍历当前节点的键空间</summary>
    ValueTask<(long Cursor, RedisValue[] Items)> ScanAsync(long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>RANDOMKEY：随机取一个键</summary>
    ValueTask<RedisValue> RandomKeyAsync(CancellationToken cancellationToken = default);

    /// <summary>TOUCH：批量刷新访问时长（LFU/LRU 语义）</summary>
    ValueTask<long> TouchAsync(params string[] keys);

    /// <summary>COPY（6.2+）：复制键到目标名/目标库</summary>
    ValueTask<bool> CopyAsync(string source, string destination, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>DUMP：导出键的二进制序列化表示</summary>
    ValueTask<RedisValue> DumpAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>RESTORE：从 DUMP 载荷重建键</summary>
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

    /// <summary>OBJECT IDLETIME：空闲秒数</summary>
    ValueTask<long> ObjectIdleTimeAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>OBJECT REFCOUNT：引用计数</summary>
    ValueTask<long> ObjectRefCountAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>OBJECT FREQ：需 maxmemory-policy 为 LFU。</summary>
    ValueTask<long> ObjectFreqAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>MEMORY USAGE：键占用字节数，键不存在时 null。</summary>
    ValueTask<long?> MemoryUsageAsync(string key, long? samples = null, CancellationToken cancellationToken = default);

    /// <summary>MEMORY DOCTOR：内存诊断文本</summary>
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

    /// <summary>LPUSH：左端入列，返回新长度</summary>
    ValueTask<long> LPushAsync(string key, params string[] values);

    /// <summary>RPUSH：右端入列，返回新长度</summary>
    ValueTask<long> RPushAsync(string key, params string[] values);

    /// <summary>LPUSHX：键存在时才左端入列</summary>
    ValueTask<long> LPushXAsync(string key, params string[] values);

    /// <summary>RPUSHX：键存在时才右端入列</summary>
    ValueTask<long> RPushXAsync(string key, params string[] values);

    /// <summary>LPOP：左端弹出</summary>
    ValueTask<RedisValue> LPopAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>RPOP：右端弹出</summary>
    ValueTask<RedisValue> RPopAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>BLPOP：阻塞式左端弹出，超时返回 null</summary>
    ValueTask<(string Key, RedisValue Value)?> BLPopAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BRPOP：阻塞式右端弹出，超时返回 null</summary>
    ValueTask<(string Key, RedisValue Value)?> BRPopAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>LLEN：列表长度</summary>
    ValueTask<long> LLenAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>LRANGE：按下标区间取元素</summary>
    ValueTask<RedisValue[]> LRangeAsync(string key, long start, long stop, CancellationToken cancellationToken = default);

    /// <summary>LINDEX：按下标取元素（支持负下标）</summary>
    ValueTask<RedisValue> LIndexAsync(string key, long index, CancellationToken cancellationToken = default);

    /// <summary>LREM：按值删除元素，count 控制方向与数量</summary>
    ValueTask<long> LRemAsync(string key, long count, string value, CancellationToken cancellationToken = default);

    /// <summary>LSET：按下标覆写元素</summary>
    ValueTask<bool> LSetAsync(string key, long index, string value, CancellationToken cancellationToken = default);

    /// <summary>LTRIM：裁剪到指定区间</summary>
    ValueTask<bool> LTrimAsync(string key, long start, long stop, CancellationToken cancellationToken = default);

    /// <summary>LINSERT：在基准元素前/后插入</summary>
    ValueTask<long> LInsertAsync(string key, bool before, string pivot, string value, CancellationToken cancellationToken = default);

    /// <summary>LMOVE（6.2+）：在两列表之间原子搬运一个元素</summary>
    ValueTask<RedisValue> LMoveAsync(string source, string destination, RedisListSide from, RedisListSide to, CancellationToken cancellationToken = default);

    /// <summary>RPOPLPUSH：右端弹出并左端压入目标列表</summary>
    ValueTask<RedisValue> RPopLPushAsync(string source, string destination, CancellationToken cancellationToken = default);

    /// <summary>LPOS（6.0.6+）：查元素下标</summary>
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

    /// <summary>SADD：添加成员，返回新增数</summary>
    ValueTask<long> SAddAsync(string key, params string[] members);

    /// <summary>SREM：删除成员，返回删除数</summary>
    ValueTask<long> SRemAsync(string key, params string[] members);

    /// <summary>SMEMBERS：全部成员</summary>
    ValueTask<RedisValue[]> SMembersAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>SISMEMBER：成员是否存在</summary>
    ValueTask<bool> SIsMemberAsync(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>SMISMEMBER（6.2+）：批量判断成员是否存在</summary>
    ValueTask<bool[]> SMIsMemberAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>SCARD：成员数</summary>
    ValueTask<long> SCardAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>SPOP：随机弹出成员</summary>
    ValueTask<RedisValue> SPopAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>SPOP 带 count：随机弹出多个成员。</summary>
    ValueTask<RedisValue[]> SPopAsync(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>SRANDMEMBER：随机取成员（不删除）</summary>
    ValueTask<RedisValue[]> SRandMemberAsync(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>SUNION：并集</summary>
    ValueTask<RedisValue[]> SUnionAsync(params string[] keys);

    /// <summary>SINTER：交集</summary>
    ValueTask<RedisValue[]> SInterAsync(params string[] keys);

    /// <summary>SDIFF：差集</summary>
    ValueTask<RedisValue[]> SDiffAsync(params string[] keys);

    /// <summary>SMOVE：在两集合间原子移动成员</summary>
    ValueTask<bool> SMoveAsync(string source, string destination, string member, CancellationToken cancellationToken = default);

    /// <summary>SUNIONSTORE：并集写入目标键</summary>
    ValueTask<long> SUnionStoreAsync(string destination, params string[] keys);

    /// <summary>SINTERSTORE：交集写入目标键</summary>
    ValueTask<long> SInterStoreAsync(string destination, params string[] keys);

    /// <summary>SDIFFSTORE：差集写入目标键</summary>
    ValueTask<long> SDiffStoreAsync(string destination, params string[] keys);

    /// <summary>SINTERCARD（7.0+）：交集基数，可限量</summary>
    ValueTask<long> SInterCardAsync(IEnumerable<string> keys, long? limit = null, CancellationToken cancellationToken = default);

    /// <summary>SSCAN：增量遍历集合成员</summary>
    ValueTask<(long Cursor, RedisValue[] Items)> SScanAsync(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Sorted Set ---------------------------------------------------------------------

    /// <summary>ZADD：添加/更新成员分数，返回新增数</summary>
    ValueTask<long> ZAddAsync(string key, IEnumerable<KeyValuePair<double, string>> members, CancellationToken cancellationToken = default);

    /// <summary>ZREM：删除成员，返回删除数</summary>
    ValueTask<long> ZRemAsync(string key, params string[] members);

    /// <summary>ZSCORE：取成员分数</summary>
    ValueTask<RedisValue> ZScoreAsync(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>ZMSCORE（6.2+）：批量取分数</summary>
    ValueTask<RedisValue[]> ZMScoreAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>ZCARD：成员数</summary>
    ValueTask<long> ZCardAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>ZCOUNT：分数区间内成员数</summary>
    ValueTask<long> ZCountAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>ZRANGE：按排名区间取成员</summary>
    ValueTask<RedisValue[]> ZRangeAsync(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANGE：按排名区间反向取成员</summary>
    ValueTask<RedisValue[]> ZRevRangeAsync(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZRANGEBYSCORE：按分数区间取成员</summary>
    ValueTask<RedisValue[]> ZRangeByScoreAsync(string key, string min, string max, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANGEBYSCORE：按分数区间反向取成员</summary>
    ValueTask<RedisValue[]> ZRevRangeByScoreAsync(string key, string max, string min, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZRANK：成员排名（0 起）；成员不存在返回 null。</summary>
    ValueTask<long?> ZRankAsync(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANK：成员反向排名，不存在返回 null</summary>
    ValueTask<long?> ZRevRankAsync(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>ZINCRBY：累加成员分数并返回新分数</summary>
    ValueTask<RedisValue> ZIncrByAsync(string key, double increment, string member, CancellationToken cancellationToken = default);

    /// <summary>ZPOPMIN：弹出最小成员</summary>
    ValueTask<RedisValue[]> ZPopMinAsync(string key, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>ZPOPMAX：弹出最大成员</summary>
    ValueTask<RedisValue[]> ZPopMaxAsync(string key, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>ZRANDMEMBER（6.2+）：随机取成员</summary>
    ValueTask<RedisValue[]> ZRandMemberAsync(string key, int count, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZREMRANGEBYSCORE：按分数区间删除</summary>
    ValueTask<long> ZRemRangeByScoreAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>ZREMRANGEBYRANK：按排名区间删除</summary>
    ValueTask<long> ZRemRangeByRankAsync(string key, long start, long stop, CancellationToken cancellationToken = default);

    /// <summary>ZUNIONSTORE：并集写入目标键</summary>
    ValueTask<long> ZUnionStoreAsync(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    /// <summary>ZINTERSTORE：交集写入目标键</summary>
    ValueTask<long> ZInterStoreAsync(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    /// <summary>ZSCAN：增量遍历排序集成员</summary>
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

    /// <summary>ZLEXCOUNT：字典序区间内成员数</summary>
    ValueTask<long> ZLexCountAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>ZREMRANGEBYLEX：按字典序区间删除</summary>
    ValueTask<long> ZRemRangeByLexAsync(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMIN：阻塞弹出最小成员，超时返回 null。</summary>
    ValueTask<(string Key, string Member, double Score)?> BZPopMinAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMAX：阻塞弹出最大成员，超时返回 null。</summary>
    ValueTask<(string Key, string Member, double Score)?> BZPopMaxAsync(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZMPOP（Redis 7.0+）：从第一个非空集合阻塞弹出 count 个成员；min=true 取最小端。</summary>
    ValueTask<(string Key, (string Member, double Score)[] Items)?> BZMPOPAsync(double timeoutSeconds, IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default);

    // ---- Bitmap / HyperLogLog / Geo -------------------------------------------------------

    /// <summary>SETBIT：置指定位，返回旧值</summary>
    ValueTask<bool> SetBitAsync(string key, long offset, bool value, CancellationToken cancellationToken = default);

    /// <summary>GETBIT：读取指定位</summary>
    ValueTask<bool> GetBitAsync(string key, long offset, CancellationToken cancellationToken = default);

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
    ValueTask<long> BitCountAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
    ValueTask<long> BitCountAsync(string key, long start, long end, CancellationToken cancellationToken = default);

    /// <summary>BITPOS：查第一个指定位的下标，未找到返回 -1</summary>
    ValueTask<long> BitPosAsync(string key, bool bit, long? start = null, long? end = null, CancellationToken cancellationToken = default);

    /// <summary>BITOP：AND/OR/XOR/NOT 位运算写入目标键</summary>
    ValueTask<long> BitOpAsync(string operation, string destination, params string[] keys);

    /// <summary>PFADD：向 HyperLogLog 添加元素</summary>
    ValueTask<long> PfAddAsync(string key, params string[] elements);

    /// <summary>PFCOUNT：估算基数</summary>
    ValueTask<long> PfCountAsync(params string[] keys);

    /// <summary>PFMERGE：合并多个 HyperLogLog</summary>
    ValueTask<bool> PfMergeAsync(string destination, params string[] sources);

    /// <summary>GEOADD：添加地理坐标，可带 NX/XX/CH</summary>
    ValueTask<long> GeoAddAsync(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, CancellationToken cancellationToken = default);

    /// <summary>GEODIST：两点间距离</summary>
    ValueTask<RedisValue> GeoDistanceAsync(string key, string member1, string member2, string unit = "km", CancellationToken cancellationToken = default);

    /// <summary>GEOPOS：取成员经纬度</summary>
    ValueTask<(double Longitude, double Latitude)?[]> GeoPosAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>GEOHASH：取成员的 geohash 字符串</summary>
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

    /// <summary>GEORADIUS_RO：只读版（3.4+）。GEORADIUS 因 STORE 变体被服务器标为 write，只读版才能落到副本。</summary>
    ValueTask<GeoSearchResult[]> GeoRadiusRoAsync(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUSBYMEMBER_RO：只读版（3.4+），可落到副本。</summary>
    ValueTask<GeoSearchResult[]> GeoRadiusByMemberRoAsync(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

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

    /// <summary>XADD：追加流条目，返回条目 ID</summary>
    ValueTask<RedisValue> XAddAsync(string key, string field, string value, CancellationToken cancellationToken = default);

    /// <summary>XLEN：流长度</summary>
    ValueTask<long> XLenAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>XRANGE：按 ID 区间正序读取条目</summary>
    ValueTask<RedisResult[]> XRangeAsync(string key, string start = "-", string end = "+", long? count = null, CancellationToken cancellationToken = default);

    /// <summary>XREVRANGE：按 ID 区间反向读取条目</summary>
    ValueTask<RedisResult[]> XRevRangeAsync(string key, string end = "+", string start = "-", long? count = null, CancellationToken cancellationToken = default);

    /// <summary>XREAD：读取新条目，可阻塞</summary>
    ValueTask<RedisResult[]> XReadAsync(IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, CancellationToken cancellationToken = default);

    /// <summary>XREADGROUP：以消费者组身份读取</summary>
    ValueTask<RedisResult[]> XReadGroupAsync(string group, string consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, bool noAck = false, CancellationToken cancellationToken = default);

    /// <summary>XGROUP CREATE：创建消费者组</summary>
    ValueTask<bool> XGroupCreateAsync(string key, string group, string id = "$", bool mkStream = false, CancellationToken cancellationToken = default);

    /// <summary>XACK：确认条目，返回确认数</summary>
    ValueTask<long> XAckAsync(string key, string group, params string[] ids);

    /// <summary>XDEL：删除条目，返回删除数</summary>
    ValueTask<long> XDelAsync(string key, params string[] ids);

    /// <summary>XTRIM：按 MAXLEN/MINID 裁剪流</summary>
    ValueTask<long> XTrimAsync(string key, long maxLen, bool approximate = true, CancellationToken cancellationToken = default);

    /// <summary>XADD 带裁剪（MAXLEN/MINID，可带 ~ 与 LIMIT）与 NOMKSTREAM；流不存在且 noMkStream=true 时返回 nil。NOMKSTREAM/MINID/LIMIT 需 Redis 6.2+。</summary>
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

    /// <summary>XINFO GROUPS：消费者组列表</summary>
    ValueTask<RedisResult[]> XInfoGroupsAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>XINFO CONSUMERS：组内消费者列表</summary>
    ValueTask<RedisResult[]> XInfoConsumersAsync(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XGROUP SETID：重设组的最后交付 ID</summary>
    ValueTask<bool> XGroupSetIdAsync(string key, string group, string id, CancellationToken cancellationToken = default);

    /// <summary>XGROUP CREATECONSUMER（6.2+）：显式创建消费者</summary>
    ValueTask<bool> XGroupCreateConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default);

    /// <summary>XGROUP DELCONSUMER：返回该消费者被丢弃的待确认条目数。</summary>
    ValueTask<long> XGroupDelConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default);

    /// <summary>XGROUP DESTROY：删除消费者组</summary>
    ValueTask<long> XGroupDestroyAsync(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XSETID：重设流的最后 ID（不删除条目）。</summary>
    ValueTask<bool> XSetIdAsync(string key, string lastId, CancellationToken cancellationToken = default);

    // ---- Script ---------------------------------------------------------------------------

    /// <summary>EVAL：执行 Lua 脚本</summary>
    ValueTask<RedisValue> EvalAsync(
        string script,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    /// <summary>EVAL：执行 Lua 脚本</summary>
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

    /// <summary>EVALSHA：按脚本摘要执行</summary>
    ValueTask<RedisValue> EvalShaAsync(
        string sha1,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    /// <summary>SCRIPT LOAD：把脚本载入服务器缓存，返回 sha1</summary>
    ValueTask<RedisValue> ScriptLoadAsync(string script, CancellationToken cancellationToken = default);

    /// <summary>逐主节点 SCRIPT LOAD（集群下脚本缓存是节点本地状态），返回 sha1。</summary>
    ValueTask<string> ScriptLoadAllMastersAsync(string script, CancellationToken cancellationToken = default);

    /// <summary>逐主节点 FUNCTION LOAD（7.0+），返回库名。</summary>
    ValueTask<string> FunctionLoadAllMastersAsync(string libraryCode, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>SCRIPT EXISTS：查询脚本是否已在缓存</summary>
    ValueTask<bool[]> ScriptExistsAsync(params string[] sha1s);

    /// <summary>SCRIPT FLUSH：清空脚本缓存</summary>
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

    /// <summary>FUNCTION DELETE：删除函数库</summary>
    ValueTask<bool> FunctionDeleteAsync(string libraryName, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION LIST：嵌套数组；withCode=true 附带源码。</summary>
    ValueTask<RedisResult> FunctionListAsync(string? libraryName = null, bool withCode = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION DUMP：导出全部函数库的二进制载荷。</summary>
    ValueTask<RedisValue> FunctionDumpAsync(CancellationToken cancellationToken = default);

    /// <summary>FUNCTION RESTORE：policy 取 FLUSH / APPEND / REPLACE。</summary>
    ValueTask<bool> FunctionRestoreAsync(RedisValueInput payload, string? policy = null, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION FLUSH：清空函数库</summary>
    ValueTask<bool> FunctionFlushAsync(bool async = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION STATS：运行中函数与引擎统计（嵌套数组）。</summary>
    ValueTask<RedisResult> FunctionStatsAsync(CancellationToken cancellationToken = default);

    // ---- Server ---------------------------------------------------------------------------

    /// <summary>PING：连通性探测</summary>
    ValueTask<bool> PingAsync(CancellationToken cancellationToken = default);

    /// <summary>INFO：服务器信息（分节返回，节点本地）</summary>
    ValueTask<RedisValue> InfoAsync(string section = "server", CancellationToken cancellationToken = default);

    /// <summary>DBSIZE：当前库键数（节点本地）</summary>
    ValueTask<long> DbSizeAsync(CancellationToken cancellationToken = default);

    /// <summary>FLUSHDB：清空当前库</summary>
    ValueTask FlushDbAsync(CancellationToken cancellationToken = default);

    /// <summary>TIME：服务器 Unix 秒 + 微秒</summary>
    ValueTask<(long Seconds, long Microseconds)> TimeAsync(CancellationToken cancellationToken = default);

    /// <summary>CONFIG GET：读服务器配置项</summary>
    ValueTask<Dictionary<string, string>> ConfigGetAsync(string parameter, CancellationToken cancellationToken = default);

    /// <summary>CONFIG SET：改服务器配置项</summary>
    ValueTask<bool> ConfigSetAsync(string parameter, string value, CancellationToken cancellationToken = default);

    /// <summary>CLIENT SETNAME：给本连接命名</summary>
    ValueTask<bool> ClientSetNameAsync(string name, CancellationToken cancellationToken = default);

    /// <summary>CLIENT GETNAME：读本连接名</summary>
    ValueTask<RedisValue> ClientGetNameAsync(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER INFO：集群状态（节点本地）</summary>
    ValueTask<RedisValue> ClusterInfoAsync(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER NODES：节点表</summary>
    ValueTask<RedisValue> ClusterNodesAsync(CancellationToken cancellationToken = default);

    // ---- 集群扇出遍历 / CLUSTER 子命令 / 分片 PubSub -----------------------------------------

    /// <summary>
    /// 遍历整个键空间：集群下自动扇出到全部主节点逐槽走完游标（既有 <see cref="ScanAsync"/> 只打到一个节点）。
    /// type 为 SCAN TYPE 过滤（Redis 6.0+）。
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

    /// <summary>CLUSTER COUNTKEYSINSLOT：按槽路由到持有节点后统计键数</summary>
    ValueTask<long> ClusterCountKeysInSlotAsync(int slot, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER GETKEYSINSLOT：按槽路由到持有节点后取键</summary>
    ValueTask<RedisValue[]> ClusterGetKeysInSlotAsync(int slot, long count, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER REPLICAS：某主节点的副本</summary>
    ValueTask<RedisValue[]> ClusterReplicasAsync(string nodeId, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER MYID：本节点 ID</summary>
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

    /// <summary>SLOWLOG LEN：慢日志条数</summary>
    ValueTask<long> SlowLogLenAsync(CancellationToken cancellationToken = default);

    /// <summary>SLOWLOG RESET：清空慢日志</summary>
    ValueTask<bool> SlowLogResetAsync(CancellationToken cancellationToken = default);

    /// <summary>ACL WHOAMI（Redis 6.0+）。</summary>
    ValueTask<RedisValue> AclWhoAmIAsync(CancellationToken cancellationToken = default);

    /// <summary>ACL LIST：用户规则列表</summary>
    ValueTask<RedisValue[]> AclListAsync(CancellationToken cancellationToken = default);

    /// <summary>ACL GETUSER：扁平 map 数组。</summary>
    ValueTask<RedisResult> AclGetUserAsync(string username, CancellationToken cancellationToken = default);

    /// <summary>ACL CAT：category 为空时列出全部分类。</summary>
    ValueTask<RedisValue[]> AclCatAsync(string? category = null, CancellationToken cancellationToken = default);

    /// <summary>CLIENT LIST：连接列表（节点本地）</summary>
    ValueTask<RedisValue> ClientListAsync(CancellationToken cancellationToken = default);

    /// <summary>CLIENT ID：本连接 ID</summary>
    ValueTask<long> ClientIdAsync(CancellationToken cancellationToken = default);

    /// <summary>CLIENT INFO（6.2+）：本连接详情</summary>
    ValueTask<RedisValue> ClientInfoAsync(CancellationToken cancellationToken = default);

    /// <summary>CLIENT GETREDIR：-1 表示未开启键空间通知重定向。</summary>
    ValueTask<long> ClientGetRedirAsync(CancellationToken cancellationToken = default);

    /// <summary>CLIENT UNBLOCK：timeout=true 按超时解除，否则按错误解除。</summary>
    ValueTask<bool> ClientUnblockAsync(long clientId, bool timeout = false, CancellationToken cancellationToken = default);

    /// <summary>COMMAND COUNT：服务器命令数</summary>
    ValueTask<long> CommandCountAsync(CancellationToken cancellationToken = default);

    /// <summary>COMMAND INFO：命令元信息</summary>
    ValueTask<RedisResult> CommandInfoAsync(IEnumerable<string> commands, CancellationToken cancellationToken = default);

    /// <summary>LATENCY LATEST：最新延迟事件</summary>
    ValueTask<RedisResult> LatencyLatestAsync(CancellationToken cancellationToken = default);

    /// <summary>LATENCY HISTORY：某事件的延迟序列</summary>
    ValueTask<RedisResult> LatencyHistoryAsync(string eventName, CancellationToken cancellationToken = default);

    /// <summary>LATENCY RESET：返回被重置的事件数。</summary>
    ValueTask<long> LatencyResetAsync(IEnumerable<string>? eventNames = null, CancellationToken cancellationToken = default);

    // ---- Pub/Sub ---------------------------------------------------------------------------

    /// <summary>PUBLISH：向频道投递消息，返回收到消息的订阅者数</summary>
    ValueTask<long> PublishAsync(string channel, string message, CancellationToken cancellationToken = default);

    /// <summary>创建专用订阅者（独占连接）；回调 onMessage(频道, 内容)、onPatternMessage(模式, 频道, 内容)。</summary>
    ValueTask<QuickRedisSubscriber> SubscribeAsync(
        Action<string, RedisValue> onMessage,
        Action<string, string, RedisValue>? onPatternMessage = null,
        CancellationToken cancellationToken = default
    );

    /// <summary>SSUBSCRIBE（7.0+）：按频道槽建立已订阅的专用订阅者；跨分片订阅需每个分片各建一个。</summary>
    ValueTask<QuickRedisSubscriber> ShardSubscribeAsync(
        string channel,
        Action<string, RedisValue> onMessage,
        CancellationToken cancellationToken = default
    );

    /// <summary>SUBSCRIBE 的等确认版本：服务端拒绝（ACL、订阅数上限、非法参数）时当场抛，而不是给一个静默空转的订阅者。</summary>
    ValueTask<QuickRedisSubscriber> SubscribeAndWaitAsync(
        IReadOnlyList<string> channels,
        Action<string, RedisValue> onMessage,
        Action<string, string, RedisValue>? onPatternMessage = null,
        CancellationToken cancellationToken = default
    );

    /// <summary>PUBSUB CHANNELS：活跃频道（节点本地）</summary>
    ValueTask<RedisValue[]> PubSubChannelsAsync(string? pattern = null, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB NUMSUB：频道的订阅者数</summary>
    ValueTask<RedisValue[]> PubSubNumSubAsync(IEnumerable<string> channels, CancellationToken cancellationToken = default);

    // ---- Transaction / Pipeline -------------------------------------------------------------

    /// <summary>开启事务（独占连接，可选 WATCH）</summary>
    ValueTask<QuickRedisTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default);

    /// <summary>开启事务（独占连接，可选 WATCH）</summary>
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
