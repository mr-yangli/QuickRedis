namespace QuickRedis;

/// <summary>
/// 同步命令面：与 <see cref="IRedisClient"/> 的异步命令一一对应，但全部走独占连接真同步 I/O
/// （直接 socket 读写，零 Task/状态机/线程池跳转，非 sync-over-async）。
/// 与异步面一样继承 <see cref="IRedisSerializationProvider"/>，同步泛型扩展无需运行时类型判断。
/// 通过 <see cref="IRedisClient.Sync"/> 获取，与异步视图共用同一连接池与拓扑。
/// 适用于控制台工具、批处理、启动路径与遗留同步上下文；高并发 Web 场景请用异步接口
/// （多路复用合并写的吞吐是同步模型的结构性优势）。
/// 订阅（需要常驻接收循环）不在此面；发布（PUBLISH）支持。
/// </summary>
public interface ISyncRedisClient : IRedisSerializationProvider
{
    RedisTopology Topology { get; }

    // ---- 分布式锁 ------------------------------------------------------------------------

    /// <summary>
    /// 同步获取分布式锁（与 <see cref="IRedisClient.AcquireAsync"/> 对应）：SET NX PX 获取、Lua 属主校验释放，
    /// refreshInterval 启用看门狗续期。返回 null 表示等待超时；拿到的 <see cref="QuickRedisLock"/> 同时实现
    /// IDisposable 与 IAsyncDisposable。
    /// </summary>
    QuickRedisLock? Acquire(
        string key,
        TimeSpan lockTimeout,
        TimeSpan? waitTimeout = null,
        TimeSpan? refreshInterval = null,
        CancellationToken cancellationToken = default
    );

    // ---- String ------------------------------------------------------------------------

    RedisValue Get(string key, CancellationToken cancellationToken = default);

    bool Set(
        string key,
        RedisValueInput value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool keepTtl = false,
        CancellationToken cancellationToken = default
    );

    bool SetNx(string key, RedisValueInput value, int expireSeconds, CancellationToken cancellationToken = default);

    bool SetEx(string key, RedisValueInput value, TimeSpan expiry, CancellationToken cancellationToken = default);

    long Incr(string key, CancellationToken cancellationToken = default);

    long IncrBy(string key, long value, CancellationToken cancellationToken = default);

    RedisValue IncrByFloat(string key, double value, CancellationToken cancellationToken = default);

    long Decr(string key, CancellationToken cancellationToken = default);

    long DecrBy(string key, long value, CancellationToken cancellationToken = default);

    long Append(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    long StrLen(string key, CancellationToken cancellationToken = default);

    RedisValue GetSet(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    RedisValue GetDel(string key, CancellationToken cancellationToken = default);

    RedisValue GetEx(string key, TimeSpan? expiry = null, bool persist = false, CancellationToken cancellationToken = default);

    RedisValue GetRange(string key, long start, long end, CancellationToken cancellationToken = default);

    long SetRange(string key, long offset, RedisValueInput value, CancellationToken cancellationToken = default);

    RedisValue[] MGet(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    void MSet(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    bool MSetNx(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    // ---- Hash --------------------------------------------------------------------------

    RedisValue HGet(string key, string field, CancellationToken cancellationToken = default);

    long HSet(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    bool HSetNx(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    void HMSet(string key, IReadOnlyDictionary<string, RedisValueInput> fields, CancellationToken cancellationToken = default);

    void HMSet(string key, IReadOnlyDictionary<string, string> fields, CancellationToken cancellationToken = default);

    RedisValue[] HMGet(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    Dictionary<string, RedisValue> HGetAll(string key, CancellationToken cancellationToken = default);

    long HDel(string key, params string[] fields);

    long HDel(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    bool HExists(string key, string field, CancellationToken cancellationToken = default);

    long HLen(string key, CancellationToken cancellationToken = default);

    RedisValue[] HKeys(string key, CancellationToken cancellationToken = default);

    RedisValue[] HVals(string key, CancellationToken cancellationToken = default);

    long HIncrBy(string key, string field, long value, CancellationToken cancellationToken = default);

    RedisValue HIncrByFloat(string key, string field, double value, CancellationToken cancellationToken = default);

    long HStrLen(string key, string field, CancellationToken cancellationToken = default);

    RedisValue[] HRandField(string key, int count, bool withValues = false, CancellationToken cancellationToken = default);

    (long Cursor, RedisValue[] Items) HScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Key ---------------------------------------------------------------------------

    long Del(params string[] keys);

    long Del(IEnumerable<string> keys, CancellationToken cancellationToken);

    long Unlink(params string[] keys);

    bool Exists(string key, CancellationToken cancellationToken = default);

    long ExistsMany(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    bool Expire(string key, TimeSpan expiry, CancellationToken cancellationToken = default);

    bool ExpireAt(string key, DateTimeOffset when, CancellationToken cancellationToken = default);

    long ExpireTime(string key, CancellationToken cancellationToken = default);

    long PExpireTime(string key, CancellationToken cancellationToken = default);

    bool Persist(string key, CancellationToken cancellationToken = default);

    /// <summary>剩余存活时间（毫秒，PTTL）：-1 永不过期，-2 不存在。</summary>
    long Ttl(string key, CancellationToken cancellationToken = default);

    RedisValue Type(string key, CancellationToken cancellationToken = default);

    bool Rename(string key, string newKey, CancellationToken cancellationToken = default);

    bool RenameNx(string key, string newKey, CancellationToken cancellationToken = default);

    RedisValue[] Keys(string pattern, CancellationToken cancellationToken = default);

    (long Cursor, RedisValue[] Items) Scan(long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    RedisValue RandomKey(CancellationToken cancellationToken = default);

    long Touch(params string[] keys);

    bool Copy(string source, string destination, bool replace = false, CancellationToken cancellationToken = default);

    RedisValue Dump(string key, CancellationToken cancellationToken = default);

    bool Restore(string key, long ttlMilliseconds, RedisValueInput payload, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>EXPIRE 带条件（Redis 7.0+）。</summary>
    bool Expire(string key, TimeSpan expiry, ExpireCondition condition, CancellationToken cancellationToken = default);

    /// <summary>PEXPIRE（毫秒）带条件（Redis 7.0+）。</summary>
    bool PExpire(string key, long milliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default);

    /// <summary>EXPIREAT 带条件（Redis 7.0+）。</summary>
    bool ExpireAt(string key, DateTimeOffset when, ExpireCondition condition, CancellationToken cancellationToken = default);

    /// <summary>PEXPIREAT（Unix 毫秒）带条件（Redis 7.0+）。</summary>
    bool PExpireAt(string key, long unixMilliseconds, ExpireCondition condition = ExpireCondition.None, CancellationToken cancellationToken = default);

    /// <summary>SET 扩展选项：XX / EXAT / PXAT / KEEPTTL。</summary>
    bool Set(string key, RedisValueInput value, SetOptions options, CancellationToken cancellationToken = default);

    /// <summary>SET … GET（Redis 6.2+）：写入并返回旧值。</summary>
    RedisValue SetGet(string key, RedisValueInput value, TimeSpan? expiry = null, bool onlyIfNotExists = false, bool onlyIfExists = false, CancellationToken cancellationToken = default);

    /// <summary>GETEX … EXAT（Unix 秒）。</summary>
    RedisValue GetEx(string key, DateTimeOffset expireAt, CancellationToken cancellationToken = default);

    /// <summary>GETEX … PXAT（Unix 毫秒）。</summary>
    RedisValue GetEx(string key, long expireAtUnixMilliseconds, CancellationToken cancellationToken = default);

    /// <summary>COPY 到指定 db。</summary>
    bool Copy(string source, string destination, int database, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>OBJECT ENCODING。</summary>
    RedisValue ObjectEncoding(string key, CancellationToken cancellationToken = default);

    long ObjectIdleTime(string key, CancellationToken cancellationToken = default);

    long ObjectRefCount(string key, CancellationToken cancellationToken = default);

    /// <summary>OBJECT FREQ：需 LFU 策略。</summary>
    long ObjectFreq(string key, CancellationToken cancellationToken = default);

    /// <summary>MEMORY USAGE：键不存在时 null。</summary>
    long? MemoryUsage(string key, long? samples = null, CancellationToken cancellationToken = default);

    RedisValue MemoryDoctor(CancellationToken cancellationToken = default);

    RedisResult MemoryStats(CancellationToken cancellationToken = default);

    /// <summary>SORT：写入目标键请用 SortStore。</summary>
    RedisValue[] Sort(string key, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default);

    /// <summary>SORT … STORE：返回写入元素数。</summary>
    long SortStore(string key, string destination, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default);

    /// <summary>PTTL：剩余毫秒。</summary>
    long PTtl(string key, CancellationToken cancellationToken = default);

    /// <summary>SORT_RO（Redis 7.0+）。</summary>
    RedisValue[] SortRo(string key, string? by = null, IReadOnlyList<string>? get = null, long? offset = null, long? count = null, bool alpha = false, bool desc = false, CancellationToken cancellationToken = default);

    /// <summary>LCS（Redis 7.0+）。</summary>
    RedisValue Lcs(string key1, string key2, CancellationToken cancellationToken = default);

    /// <summary>LCS IDX（Redis 7.0+）。</summary>
    RedisResult LcsIdx(string key1, string key2, long? minMatchLen = null, bool withMatchLen = false, CancellationToken cancellationToken = default);

    /// <summary>WAIT：返回已确认副本数。</summary>
    long Wait(long numReplicas, TimeSpan timeout, CancellationToken cancellationToken = default);

    /// <summary>FLUSHALL。</summary>
    bool FlushAll(bool async = false, CancellationToken cancellationToken = default);

    /// <summary>SWAPDB。</summary>
    bool SwapDb(int database1, int database2, CancellationToken cancellationToken = default);

    // ---- List --------------------------------------------------------------------------

    long LPush(string key, params string[] values);

    long RPush(string key, params string[] values);

    long LPushX(string key, params string[] values);

    long RPushX(string key, params string[] values);

    RedisValue LPop(string key, CancellationToken cancellationToken = default);

    RedisValue RPop(string key, CancellationToken cancellationToken = default);

    (string Key, RedisValue Value)? BLPop(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    (string Key, RedisValue Value)? BRPop(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    long LLen(string key, CancellationToken cancellationToken = default);

    RedisValue[] LRange(string key, long start, long stop, CancellationToken cancellationToken = default);

    RedisValue LIndex(string key, long index, CancellationToken cancellationToken = default);

    long LRem(string key, long count, string value, CancellationToken cancellationToken = default);

    bool LSet(string key, long index, string value, CancellationToken cancellationToken = default);

    bool LTrim(string key, long start, long stop, CancellationToken cancellationToken = default);

    long LInsert(string key, bool before, string pivot, string value, CancellationToken cancellationToken = default);

    RedisValue LMove(string source, string destination, RedisListSide from, RedisListSide to, CancellationToken cancellationToken = default);

    RedisValue RPopLPush(string source, string destination, CancellationToken cancellationToken = default);

    long? LPos(string key, string element, long? rank = null, long? maxLen = null, CancellationToken cancellationToken = default);

    /// <summary>LPOP 带 count（Redis 6.2+）。</summary>
    RedisValue[] LPop(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>RPOP 带 count（Redis 6.2+）。</summary>
    RedisValue[] RPop(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>LPOS COUNT（Redis 6.0.6+）：返回最多 count 个匹配下标。</summary>
    long[] LPosCount(string key, string element, int count, long? rank = null, long? maxLen = null, CancellationToken cancellationToken = default);

    /// <summary>BLMOVE（Redis 6.2+）：阻塞版 LMOVE，超时返回 nil。</summary>
    RedisValue BLMove(string source, string destination, RedisListSide from, RedisListSide to, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>LMPOP（Redis 7.0+）。</summary>
    (string Key, RedisValue[] Values)? LMPop(IEnumerable<string> keys, RedisListSide side, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>BLMPOP（Redis 7.0+）：阻塞版 LMPOP。</summary>
    (string Key, RedisValue[] Values)? BLMPop(double timeoutSeconds, IEnumerable<string> keys, RedisListSide side, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>ZMPOP（Redis 7.0+）。</summary>
    (string Key, (string Member, double Score)[] Items)? ZMPop(IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default);

    // ---- Set ---------------------------------------------------------------------------

    long SAdd(string key, params string[] members);

    long SRem(string key, params string[] members);

    RedisValue[] SMembers(string key, CancellationToken cancellationToken = default);

    bool SIsMember(string key, string member, CancellationToken cancellationToken = default);

    bool[] SMIsMember(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    long SCard(string key, CancellationToken cancellationToken = default);

    RedisValue SPop(string key, CancellationToken cancellationToken = default);

    /// <summary>SPOP 带 count：随机弹出多个成员。</summary>
    RedisValue[] SPop(string key, int count, CancellationToken cancellationToken = default);

    RedisValue[] SRandMember(string key, int count, CancellationToken cancellationToken = default);

    RedisValue[] SUnion(params string[] keys);

    RedisValue[] SInter(params string[] keys);

    RedisValue[] SDiff(params string[] keys);

    bool SMove(string source, string destination, string member, CancellationToken cancellationToken = default);

    long SUnionStore(string destination, params string[] keys);

    long SInterStore(string destination, params string[] keys);

    long SDiffStore(string destination, params string[] keys);

    long SInterCard(IEnumerable<string> keys, long? limit = null, CancellationToken cancellationToken = default);

    (long Cursor, RedisValue[] Items) SScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Sorted Set ---------------------------------------------------------------------

    long ZAdd(string key, IEnumerable<KeyValuePair<double, string>> members, CancellationToken cancellationToken = default);

    long ZRem(string key, params string[] members);

    RedisValue ZScore(string key, string member, CancellationToken cancellationToken = default);

    RedisValue[] ZMScore(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    long ZCard(string key, CancellationToken cancellationToken = default);

    long ZCount(string key, string min, string max, CancellationToken cancellationToken = default);

    RedisValue[] ZRange(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    RedisValue[] ZRevRange(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    RedisValue[] ZRangeByScore(string key, string min, string max, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    RedisValue[] ZRevRangeByScore(string key, string max, string min, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZRANK：成员排名（0 起）；成员不存在返回 null。</summary>
    long? ZRank(string key, string member, CancellationToken cancellationToken = default);

    long? ZRevRank(string key, string member, CancellationToken cancellationToken = default);

    RedisValue ZIncrBy(string key, double increment, string member, CancellationToken cancellationToken = default);

    RedisValue[] ZPopMin(string key, int count = 1, CancellationToken cancellationToken = default);

    RedisValue[] ZPopMax(string key, int count = 1, CancellationToken cancellationToken = default);

    RedisValue[] ZRandMember(string key, int count, bool withScores = false, CancellationToken cancellationToken = default);

    long ZRemRangeByScore(string key, string min, string max, CancellationToken cancellationToken = default);

    long ZRemRangeByRank(string key, long start, long stop, CancellationToken cancellationToken = default);

    long ZUnionStore(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    long ZInterStore(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    (long Cursor, RedisValue[] Items) ZScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>带修饰符的 ZADD（NX/XX/GT/LT/CH）；GT/LT 需 Redis 6.2+，INCR 请用 ZAddIncr。</summary>
    long ZAdd(string key, IEnumerable<KeyValuePair<double, string>> members, ZAddFlags flags, CancellationToken cancellationToken = default);

    /// <summary>ZADD INCR：累加单个成员分数；NX/XX 条件不满足时返回 nil。</summary>
    RedisValue ZAddIncr(string key, double increment, string member, ZAddFlags flags = ZAddFlags.None, CancellationToken cancellationToken = default);

    /// <summary>ZDIFF（Redis 6.2+）。</summary>
    RedisValue[] ZDiff(IReadOnlyList<string> keys, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZUNION（Redis 6.2+）。</summary>
    RedisValue[] ZUnion(IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZINTER（Redis 6.2+）。</summary>
    RedisValue[] ZInter(IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZDIFFSTORE（Redis 6.2+）。</summary>
    long ZDiffStore(string destination, IReadOnlyList<string> keys, CancellationToken cancellationToken = default);

    /// <summary>ZRANGESTORE（Redis 6.2+）：LIMIT 只在 byScore=true 时有效且需成对给出。</summary>
    long ZRangeStore(string destination, string source, string start, string stop, bool byScore = false, bool rev = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZRANGEBYLEX：字典序区间（要求成员分数相同）。</summary>
    RedisValue[] ZRangeByLex(string key, string min, string max, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANGEBYLEX：字典序反向（max 在前）。</summary>
    RedisValue[] ZRevRangeByLex(string key, string max, string min, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    long ZLexCount(string key, string min, string max, CancellationToken cancellationToken = default);

    long ZRemRangeByLex(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMIN：阻塞弹出最小成员，超时返回 null。</summary>
    (string Key, string Member, double Score)? BZPopMin(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMAX：阻塞弹出最大成员，超时返回 null。</summary>
    (string Key, string Member, double Score)? BZPopMax(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZMPOP（Redis 7.0+）：从第一个非空集合阻塞弹出 count 个成员。</summary>
    (string Key, (string Member, double Score)[] Items)? BZMPOP(double timeoutSeconds, IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default);

    // ---- Bitmap / HyperLogLog / Geo -------------------------------------------------------

    bool SetBit(string key, long offset, bool value, CancellationToken cancellationToken = default);

    bool GetBit(string key, long offset, CancellationToken cancellationToken = default);

    long BitCount(string key, CancellationToken cancellationToken = default);

    long BitCount(string key, long start, long end, CancellationToken cancellationToken = default);

    long BitPos(string key, bool bit, long? start = null, long? end = null, CancellationToken cancellationToken = default);

    long BitOp(string operation, string destination, params string[] keys);

    long PfAdd(string key, params string[] elements);

    long PfCount(params string[] keys);

    bool PfMerge(string destination, params string[] sources);

    long GeoAdd(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, CancellationToken cancellationToken = default);

    RedisValue GeoDistance(string key, string member1, string member2, string unit = "km", CancellationToken cancellationToken = default);

    (double Longitude, double Latitude)?[] GeoPos(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    RedisValue[] GeoHash(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>GEOADD 带 NX/XX/CH。</summary>
    long GeoAdd(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, bool nx, bool xx, bool ch = false, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCH（Redis 6.2+）：经纬度圆心 + 半径。</summary>
    GeoSearchResult[] GeoSearch(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCH（Redis 6.2+）：成员圆心 + 半径。</summary>
    GeoSearchResult[] GeoSearchFromMember(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCH（Redis 6.2+）：经纬度中心 + 矩形。</summary>
    GeoSearchResult[] GeoSearchByBox(string key, double longitude, double latitude, double width, double height, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEOSEARCHSTORE（Redis 6.2+）。</summary>
    long GeoSearchStore(string destination, string source, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUS（Redis 3.2+）。</summary>
    GeoSearchResult[] GeoRadius(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUSBYMEMBER。</summary>
    GeoSearchResult[] GeoRadiusByMember(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUS … STORE。</summary>
    long GeoRadiusStore(string destination, string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>BITFIELD：GET/SET/INCRBY 子操作序列。</summary>
    RedisValue[] BitField(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default);

    /// <summary>BITFIELD_RO（Redis 6.2+）：只允许 GET。</summary>
    RedisValue[] BitFieldRo(string key, IReadOnlyList<BitFieldOperation> operations, CancellationToken cancellationToken = default);

    /// <summary>BITCOUNT 带索引单位（Redis 7.0+）。</summary>
    long BitCount(string key, long start, long end, bool bitIndex, CancellationToken cancellationToken = default);

    /// <summary>BITPOS 带索引单位（Redis 7.0+）。</summary>
    long BitPos(string key, bool bit, long start, long end, bool bitIndex, CancellationToken cancellationToken = default);

    // ---- Stream ---------------------------------------------------------------------------

    /// <summary>追加流条目，返回条目 ID（如 "1638126030001-0"）。</summary>
    RedisValue XAdd(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string? id = null,
        CancellationToken cancellationToken = default
    );

    RedisValue XAdd(string key, string field, string value, CancellationToken cancellationToken = default);

    long XLen(string key, CancellationToken cancellationToken = default);

    RedisResult[] XRange(string key, string start = "-", string end = "+", long? count = null, CancellationToken cancellationToken = default);

    RedisResult[] XRevRange(string key, string end = "+", string start = "-", long? count = null, CancellationToken cancellationToken = default);

    /// <summary>跨流读取（XREAD）；blockMs 非 null 时同步阻塞等待。</summary>
    RedisResult[] XRead(IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, CancellationToken cancellationToken = default);

    /// <summary>消费组读取（XREADGROUP）；blockMs 非 null 时同步阻塞等待。</summary>
    RedisResult[] XReadGroup(string group, string consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, bool noAck = false, CancellationToken cancellationToken = default);

    bool XGroupCreate(string key, string group, string id = "$", bool mkStream = false, CancellationToken cancellationToken = default);

    long XAck(string key, string group, params string[] ids);

    long XDel(string key, params string[] ids);

    long XTrim(string key, long maxLen, bool approximate = true, CancellationToken cancellationToken = default);

    /// <summary>XADD 带裁剪与 NOMKSTREAM；流不存在且 noMkStream=true 时返回 nil。</summary>
    RedisValue XAdd(string key, IEnumerable<KeyValuePair<string, RedisValueInput>> entries, string? id, StreamTrimOptions? trim, bool noMkStream = false, CancellationToken cancellationToken = default);

    /// <summary>XTRIM 按 MAXLEN/MINID 裁剪（MINID/LIMIT 需 Redis 6.2+）。</summary>
    long XTrim(string key, StreamTrimOptions trim, CancellationToken cancellationToken = default);

    /// <summary>XPENDING 摘要。</summary>
    StreamPendingSummary XPending(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XPENDING 明细（IDLE 需 Redis 6.2+）。</summary>
    StreamPendingEntry[] XPending(string key, string group, string start, string end, long count, string? consumer = null, long? idleMs = null, CancellationToken cancellationToken = default);

    /// <summary>XCLAIM：转交待确认条目；justId=true 时回复元素是 ID 标量。</summary>
    RedisResult[] XClaim(string key, string group, string consumer, long minIdleMs, IEnumerable<string> ids, long? idleMs = null, long? timeUnixMs = null, long? retryCount = null, bool force = false, bool justId = false, CancellationToken cancellationToken = default);

    /// <summary>XAUTOCLAIM（Redis 6.2+）。</summary>
    (string NextCursor, RedisResult[] Entries, string[] DeletedIds) XAutoClaim(string key, string group, string consumer, long minIdleMs, string start = "0-0", long? count = null, bool justId = false, CancellationToken cancellationToken = default);

    /// <summary>XINFO STREAM。</summary>
    RedisResult XInfoStream(string key, CancellationToken cancellationToken = default);

    RedisResult[] XInfoGroups(string key, CancellationToken cancellationToken = default);

    RedisResult[] XInfoConsumers(string key, string group, CancellationToken cancellationToken = default);

    bool XGroupSetId(string key, string group, string id, CancellationToken cancellationToken = default);

    bool XGroupCreateConsumer(string key, string group, string consumer, CancellationToken cancellationToken = default);

    /// <summary>XGROUP DELCONSUMER：返回该消费者被丢弃的待确认条目数。</summary>
    long XGroupDelConsumer(string key, string group, string consumer, CancellationToken cancellationToken = default);

    long XGroupDestroy(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XSETID：重设流的最后 ID。</summary>
    bool XSetId(string key, string lastId, CancellationToken cancellationToken = default);

    // ---- Script ---------------------------------------------------------------------------

    RedisValue Eval(string script, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    RedisValue Eval(string script, CancellationToken cancellationToken = default);

    /// <summary>预编码脚本的 EVAL（热路径：脚本字节只编码一次）；无 key 传 <see cref="string.Empty"/>；标量/表均保真。</summary>
    RedisResult EvalScript(byte[] script, string key, IReadOnlyList<RedisValueInput>? arguments = null, CancellationToken cancellationToken = default);

    RedisValue EvalSha(string sha1, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    RedisValue ScriptLoad(string script, CancellationToken cancellationToken = default);

    bool[] ScriptExists(params string[] sha1s);

    bool ScriptFlush(CancellationToken cancellationToken = default);

    /// <summary>EVALSHA + NOSCRIPT 自动重载：服务器脚本缓存被清空时用脚本原文重新 LOAD 并重试一次。</summary>
    RedisValue EvalSha(
        string sha1,
        string script,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    );

    /// <summary>SCRIPT KILL：终止当前正在执行的只读脚本。</summary>
    bool ScriptKill(CancellationToken cancellationToken = default);

    /// <summary>带取消令牌的 SCRIPT EXISTS（params 必须是尾参，故 ct 位于其前）。</summary>
    bool[] ScriptExists(CancellationToken cancellationToken, params string[] sha1s);

    // ---- Function（Redis 7.0+；节点本地状态，集群下需逐主节点执行）--------------------------

    /// <summary>FCALL：按第一个 key 定槽，保留完整回复结构。</summary>
    RedisResult Fcall(string function, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    /// <summary>FCALL_RO：只读函数副本。</summary>
    RedisResult FcallRo(string function, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION LOAD：载入函数库并返回库名。</summary>
    RedisValue FunctionLoad(string libraryCode, bool replace = false, CancellationToken cancellationToken = default);

    bool FunctionDelete(string libraryName, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION LIST：嵌套数组；withCode=true 附带源码。</summary>
    RedisResult FunctionList(string? libraryName = null, bool withCode = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION DUMP：导出函数库二进制载荷。</summary>
    RedisValue FunctionDump(CancellationToken cancellationToken = default);

    /// <summary>FUNCTION RESTORE：policy 取 FLUSH / APPEND / REPLACE。</summary>
    bool FunctionRestore(RedisValueInput payload, string? policy = null, CancellationToken cancellationToken = default);

    bool FunctionFlush(bool async = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION STATS：运行中函数与引擎统计。</summary>
    RedisResult FunctionStats(CancellationToken cancellationToken = default);

    // ---- Server ---------------------------------------------------------------------------

    bool Ping(CancellationToken cancellationToken = default);

    RedisValue Info(string section = "server", CancellationToken cancellationToken = default);

    long DbSize(CancellationToken cancellationToken = default);

    void FlushDb(CancellationToken cancellationToken = default);

    (long Seconds, long Microseconds) Time(CancellationToken cancellationToken = default);

    Dictionary<string, string> ConfigGet(string parameter, CancellationToken cancellationToken = default);

    bool ConfigSet(string parameter, string value, CancellationToken cancellationToken = default);

    bool ClientSetName(string name, CancellationToken cancellationToken = default);

    RedisValue ClientGetName(CancellationToken cancellationToken = default);

    RedisValue ClusterInfo(CancellationToken cancellationToken = default);

    RedisValue ClusterNodes(CancellationToken cancellationToken = default);

    // ---- 集群扇出遍历 / CLUSTER 子命令 / 分片 PubSub -----------------------------------------

    /// <summary>同步版全键空间遍历：集群下扇出到全部主节点（既有 Scan 只打到一个节点）。</summary>
    string[] ScanKeys(string? match = null, long count = 100, string? type = null, CancellationToken cancellationToken = default);

    RedisResult ClusterSlots(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER SHARDS（Redis 7.0+）。</summary>
    RedisResult ClusterShards(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER KEYSLOT：服务器真值槽位。</summary>
    long ClusterKeySlot(string key, CancellationToken cancellationToken = default);

    long ClusterCountKeysInSlot(int slot, CancellationToken cancellationToken = default);

    RedisValue[] ClusterGetKeysInSlot(int slot, long count, CancellationToken cancellationToken = default);

    RedisValue[] ClusterReplicas(string nodeId, CancellationToken cancellationToken = default);

    RedisValue ClusterMyId(CancellationToken cancellationToken = default);

    /// <summary>SPUBLISH（Redis 7.0+）。</summary>
    long SPublish(string channel, string message, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB SHARDCHANNELS（Redis 7.0+）。</summary>
    RedisValue[] PubSubShardChannels(string? pattern = null, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB SHARDNUMSUB（Redis 7.0+）。</summary>
    RedisResult PubSubShardNumSub(IEnumerable<string> channels, CancellationToken cancellationToken = default);

    long PubSubNumPat(CancellationToken cancellationToken = default);

    // ---- SLOWLOG / ACL / CLIENT / COMMAND / LATENCY ------------------------------------------

    RedisResult SlowLogGet(long? count = null, CancellationToken cancellationToken = default);

    long SlowLogLen(CancellationToken cancellationToken = default);

    bool SlowLogReset(CancellationToken cancellationToken = default);

    /// <summary>ACL WHOAMI（Redis 6.0+）。</summary>
    RedisValue AclWhoAmI(CancellationToken cancellationToken = default);

    RedisValue[] AclList(CancellationToken cancellationToken = default);

    RedisResult AclGetUser(string username, CancellationToken cancellationToken = default);

    RedisValue[] AclCat(string? category = null, CancellationToken cancellationToken = default);

    RedisValue ClientList(CancellationToken cancellationToken = default);

    long ClientId(CancellationToken cancellationToken = default);

    RedisValue ClientInfo(CancellationToken cancellationToken = default);

    long ClientGetRedir(CancellationToken cancellationToken = default);

    bool ClientUnblock(long clientId, bool timeout = false, CancellationToken cancellationToken = default);

    long CommandCount(CancellationToken cancellationToken = default);

    RedisResult CommandInfo(IEnumerable<string> commands, CancellationToken cancellationToken = default);

    RedisResult LatencyLatest(CancellationToken cancellationToken = default);

    RedisResult LatencyHistory(string eventName, CancellationToken cancellationToken = default);

    long LatencyReset(IEnumerable<string>? eventNames = null, CancellationToken cancellationToken = default);

    // ---- Pub/Sub ---------------------------------------------------------------------------

    /// <summary>发布消息，返回收到消息的订阅者数量。</summary>
    long Publish(string channel, string message, CancellationToken cancellationToken = default);

    RedisValue[] PubSubChannels(string? pattern = null, CancellationToken cancellationToken = default);

    RedisValue[] PubSubNumSub(IEnumerable<string> channels, CancellationToken cancellationToken = default);

    // ---- Transaction / Pipeline -------------------------------------------------------------

    /// <summary>开启同步事务（独占一条连接，MULTI → 命令入队 → EXEC）。</summary>
    QuickRedisTransactionSync BeginTransaction(CancellationToken cancellationToken = default);

    /// <summary>开启同步事务并先 WATCH 指定 key：EXEC 前被监视 key 被改动时事务中止（Exec 返回 null）。</summary>
    QuickRedisTransactionSync BeginTransaction(IEnumerable<string> watchKeys, CancellationToken cancellationToken = default);

    /// <summary>同步管道：一次性发送多条命令并按顺序读取回复（同一路由节点）。</summary>
    RedisResult[] Pipeline(IReadOnlyList<string[]> commands, CancellationToken cancellationToken = default);

    /// <summary>原始命令直通（参数已构造时避免为每个命令定义同步重载）：write 标记路由语义。</summary>
    RedisResult Execute(string key, bool write, params string[] arguments);

    /// <summary>带取消令牌的重载（params 必须是尾参，故 ct 位于其前）。</summary>
    RedisResult Execute(string key, bool write, CancellationToken cancellationToken, params string[] arguments);

    /// <summary>联合类型参数直通。</summary>
    RedisResult ExecuteInputs(string key, bool write, params RedisValueInput[] arguments);

    /// <summary>带取消令牌的重载。</summary>
    RedisResult ExecuteInputs(string key, bool write, CancellationToken cancellationToken, params RedisValueInput[] arguments);
}
