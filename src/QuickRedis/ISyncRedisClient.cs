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
    /// <summary>当前客户端的拓扑类型</summary>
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

    /// <summary>GET：读取字符串值；键不存在返回 nil</summary>
    RedisValue Get(string key, CancellationToken cancellationToken = default);

    /// <summary>SET：写入字符串值，可带过期/NX/XX/KEEPTTL；返回是否写入</summary>
    bool Set(
        string key,
        RedisValueInput value,
        TimeSpan? expiry = null,
        bool onlyIfNotExists = false,
        bool keepTtl = false,
        CancellationToken cancellationToken = default
    );

    /// <summary>SETNX：仅在键不存在时写入并设过期</summary>
    bool SetNx(string key, RedisValueInput value, int expireSeconds, CancellationToken cancellationToken = default);

    /// <summary>SETEX：写入并设置过期秒数</summary>
    bool SetEx(string key, RedisValueInput value, TimeSpan expiry, CancellationToken cancellationToken = default);

    /// <summary>INCR：整数自增 1</summary>
    long Incr(string key, CancellationToken cancellationToken = default);

    /// <summary>INCRBY：整数按增量变化</summary>
    long IncrBy(string key, long value, CancellationToken cancellationToken = default);

    /// <summary>INCRBYFLOAT：浮点增量变化</summary>
    RedisValue IncrByFloat(string key, double value, CancellationToken cancellationToken = default);

    /// <summary>DECR：整数自减 1</summary>
    long Decr(string key, CancellationToken cancellationToken = default);

    /// <summary>DECRBY：整数按减量变化</summary>
    long DecrBy(string key, long value, CancellationToken cancellationToken = default);

    /// <summary>APPEND：追加到字符串尾部，返回新长度</summary>
    long Append(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>STRLEN：字符串长度（字节）</summary>
    long StrLen(string key, CancellationToken cancellationToken = default);

    /// <summary>GETSET：写入新值并返回旧值</summary>
    RedisValue GetSet(string key, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>GETDEL（6.2+）：取值并删除键</summary>
    RedisValue GetDel(string key, CancellationToken cancellationToken = default);

    /// <summary>GETEX：取值并按需设置过期</summary>
    RedisValue GetEx(string key, TimeSpan? expiry = null, bool persist = false, CancellationToken cancellationToken = default);

    /// <summary>GETRANGE：取子串（含端点，支持负下标）</summary>
    RedisValue GetRange(string key, long start, long end, CancellationToken cancellationToken = default);

    /// <summary>SETRANGE：从偏移处覆写子串</summary>
    long SetRange(string key, long offset, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>MGET：批量取值，缺失位置为 nil（集群下需同槽）</summary>
    RedisValue[] MGet(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    /// <summary>MSET：批量写入（集群下需同槽）</summary>
    void MSet(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    /// <summary>MSETNX：批量写入，任一键已存在则整批不写</summary>
    bool MSetNx(IEnumerable<KeyValuePair<string, RedisValueInput>> items, CancellationToken cancellationToken = default);

    // ---- Hash --------------------------------------------------------------------------

    /// <summary>HGET：取哈希字段值</summary>
    RedisValue HGet(string key, string field, CancellationToken cancellationToken = default);

    /// <summary>HSET：设置哈希字段，返回新增字段数</summary>
    long HSet(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>HSETNX：字段已存在时不覆盖</summary>
    bool HSetNx(string key, string field, RedisValueInput value, CancellationToken cancellationToken = default);

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
    void HMSet(string key, IReadOnlyDictionary<string, RedisValueInput> fields, CancellationToken cancellationToken = default);

    /// <summary>HSET 批量：一次设置多个字段（发 HSET；HMSET 自 4.0 起废弃，两面统一）</summary>
    void HMSet(string key, IReadOnlyDictionary<string, string> fields, CancellationToken cancellationToken = default);

    /// <summary>HMGET：批量取字段，缺失为 nil</summary>
    RedisValue[] HMGet(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    /// <summary>HGETALL：取全部字段与值</summary>
    Dictionary<string, RedisValue> HGetAll(string key, CancellationToken cancellationToken = default);

    /// <summary>HDEL：删除字段，返回删除数</summary>
    long HDel(string key, params string[] fields);

    /// <summary>HDEL：删除字段，返回删除数</summary>
    long HDel(string key, IEnumerable<string> fields, CancellationToken cancellationToken = default);

    /// <summary>HEXISTS：字段是否存在</summary>
    bool HExists(string key, string field, CancellationToken cancellationToken = default);

    /// <summary>HLEN：字段数量</summary>
    long HLen(string key, CancellationToken cancellationToken = default);

    /// <summary>HKEYS：全部字段名</summary>
    RedisValue[] HKeys(string key, CancellationToken cancellationToken = default);

    /// <summary>HVALS：全部字段值</summary>
    RedisValue[] HVals(string key, CancellationToken cancellationToken = default);

    /// <summary>HINCRBY：哈希字段整数增减</summary>
    long HIncrBy(string key, string field, long value, CancellationToken cancellationToken = default);

    /// <summary>HINCRBYFLOAT：哈希字段浮点增减</summary>
    RedisValue HIncrByFloat(string key, string field, double value, CancellationToken cancellationToken = default);

    /// <summary>HSTRLEN：字段值的长度</summary>
    long HStrLen(string key, string field, CancellationToken cancellationToken = default);

    /// <summary>HRANDFIELD（6.2+）：随机取字段</summary>
    RedisValue[] HRandField(string key, int count, bool withValues = false, CancellationToken cancellationToken = default);

    /// <summary>HSCAN：增量遍历哈希字段</summary>
    (long Cursor, RedisValue[] Items) HScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Key ---------------------------------------------------------------------------

    /// <summary>DEL：删除键，返回删除数</summary>
    long Del(params string[] keys);

    /// <summary>DEL：删除键，返回删除数</summary>
    long Del(IEnumerable<string> keys, CancellationToken cancellationToken);

    /// <summary>UNLINK：异步删除（后台回收），返回删除数</summary>
    long Unlink(params string[] keys);

    /// <summary>EXISTS：键是否存在</summary>
    bool Exists(string key, CancellationToken cancellationToken = default);

    /// <summary>EXISTS：批量统计存在的键数</summary>
    long ExistsMany(IEnumerable<string> keys, CancellationToken cancellationToken = default);

    /// <summary>EXPIRE：设置相对过期</summary>
    bool Expire(string key, TimeSpan expiry, CancellationToken cancellationToken = default);

    /// <summary>EXPIREAT：设置绝对过期时刻</summary>
    bool ExpireAt(string key, DateTimeOffset when, CancellationToken cancellationToken = default);

    /// <summary>EXPIRETIME（7.0+）：过期时刻的 Unix 秒</summary>
    long ExpireTime(string key, CancellationToken cancellationToken = default);

    /// <summary>PEXPIRETIME（7.0+）：过期时刻的 Unix 毫秒</summary>
    long PExpireTime(string key, CancellationToken cancellationToken = default);

    /// <summary>PERSIST：移除过期时间</summary>
    bool Persist(string key, CancellationToken cancellationToken = default);

    /// <summary>剩余存活时间（毫秒，PTTL）：-1 永不过期，-2 不存在。</summary>
    long Ttl(string key, CancellationToken cancellationToken = default);

    /// <summary>TYPE：键的数据类型</summary>
    RedisValue Type(string key, CancellationToken cancellationToken = default);

    /// <summary>RENAME：重命名（覆盖已有目标键）</summary>
    bool Rename(string key, string newKey, CancellationToken cancellationToken = default);

    /// <summary>RENAMENX：目标键不存在时才重命名</summary>
    bool RenameNx(string key, string newKey, CancellationToken cancellationToken = default);

    /// <summary>KEYS：按模式列出键（阻塞式，生产慎用；集群下只打到路由节点）</summary>
    RedisValue[] Keys(string pattern, CancellationToken cancellationToken = default);

    /// <summary>SCAN：增量遍历当前节点的键空间</summary>
    (long Cursor, RedisValue[] Items) Scan(long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>RANDOMKEY：随机取一个键</summary>
    RedisValue RandomKey(CancellationToken cancellationToken = default);

    /// <summary>TOUCH：批量刷新访问时长（LFU/LRU 语义）</summary>
    long Touch(params string[] keys);

    /// <summary>COPY（6.2+）：复制键到目标名/目标库</summary>
    bool Copy(string source, string destination, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>DUMP：导出键的二进制序列化表示</summary>
    RedisValue Dump(string key, CancellationToken cancellationToken = default);

    /// <summary>RESTORE：从 DUMP 载荷重建键</summary>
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

    /// <summary>OBJECT IDLETIME：空闲秒数</summary>
    long ObjectIdleTime(string key, CancellationToken cancellationToken = default);

    /// <summary>OBJECT REFCOUNT：引用计数</summary>
    long ObjectRefCount(string key, CancellationToken cancellationToken = default);

    /// <summary>OBJECT FREQ：需 LFU 策略。</summary>
    long ObjectFreq(string key, CancellationToken cancellationToken = default);

    /// <summary>MEMORY USAGE：键不存在时 null。</summary>
    long? MemoryUsage(string key, long? samples = null, CancellationToken cancellationToken = default);

    /// <summary>MEMORY DOCTOR：内存诊断文本</summary>
    RedisValue MemoryDoctor(CancellationToken cancellationToken = default);

    /// <summary>MEMORY STATS：内存统计</summary>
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

    /// <summary>LPUSH：左端入列，返回新长度</summary>
    long LPush(string key, params string[] values);

    /// <summary>RPUSH：右端入列，返回新长度</summary>
    long RPush(string key, params string[] values);

    /// <summary>LPUSHX：键存在时才左端入列</summary>
    long LPushX(string key, params string[] values);

    /// <summary>RPUSHX：键存在时才右端入列</summary>
    long RPushX(string key, params string[] values);

    /// <summary>LPOP：左端弹出</summary>
    RedisValue LPop(string key, CancellationToken cancellationToken = default);

    /// <summary>RPOP：右端弹出</summary>
    RedisValue RPop(string key, CancellationToken cancellationToken = default);

    /// <summary>BLPOP：阻塞式左端弹出，超时返回 null</summary>
    (string Key, RedisValue Value)? BLPop(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BRPOP：阻塞式右端弹出，超时返回 null</summary>
    (string Key, RedisValue Value)? BRPop(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>LLEN：列表长度</summary>
    long LLen(string key, CancellationToken cancellationToken = default);

    /// <summary>LRANGE：按下标区间取元素</summary>
    RedisValue[] LRange(string key, long start, long stop, CancellationToken cancellationToken = default);

    /// <summary>LINDEX：按下标取元素（支持负下标）</summary>
    RedisValue LIndex(string key, long index, CancellationToken cancellationToken = default);

    /// <summary>LREM：按值删除元素，count 控制方向与数量</summary>
    long LRem(string key, long count, string value, CancellationToken cancellationToken = default);

    /// <summary>LSET：按下标覆写元素</summary>
    bool LSet(string key, long index, string value, CancellationToken cancellationToken = default);

    /// <summary>LTRIM：裁剪到指定区间</summary>
    bool LTrim(string key, long start, long stop, CancellationToken cancellationToken = default);

    /// <summary>LINSERT：在基准元素前/后插入</summary>
    long LInsert(string key, bool before, string pivot, string value, CancellationToken cancellationToken = default);

    /// <summary>LMOVE（6.2+）：在两列表之间原子搬运一个元素</summary>
    RedisValue LMove(string source, string destination, RedisListSide from, RedisListSide to, CancellationToken cancellationToken = default);

    /// <summary>RPOPLPUSH：右端弹出并左端压入目标列表</summary>
    RedisValue RPopLPush(string source, string destination, CancellationToken cancellationToken = default);

    /// <summary>LPOS（6.0.6+）：查元素下标</summary>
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

    /// <summary>SADD：添加成员，返回新增数</summary>
    long SAdd(string key, params string[] members);

    /// <summary>SREM：删除成员，返回删除数</summary>
    long SRem(string key, params string[] members);

    /// <summary>SMEMBERS：全部成员</summary>
    RedisValue[] SMembers(string key, CancellationToken cancellationToken = default);

    /// <summary>SISMEMBER：成员是否存在</summary>
    bool SIsMember(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>SMISMEMBER（6.2+）：批量判断成员是否存在</summary>
    bool[] SMIsMember(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>SCARD：成员数</summary>
    long SCard(string key, CancellationToken cancellationToken = default);

    /// <summary>SPOP：随机弹出成员</summary>
    RedisValue SPop(string key, CancellationToken cancellationToken = default);

    /// <summary>SPOP 带 count：随机弹出多个成员。</summary>
    RedisValue[] SPop(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>SRANDMEMBER：随机取成员（不删除）</summary>
    RedisValue[] SRandMember(string key, int count, CancellationToken cancellationToken = default);

    /// <summary>SUNION：并集</summary>
    RedisValue[] SUnion(params string[] keys);

    /// <summary>SINTER：交集</summary>
    RedisValue[] SInter(params string[] keys);

    /// <summary>SDIFF：差集</summary>
    RedisValue[] SDiff(params string[] keys);

    /// <summary>SMOVE：在两集合间原子移动成员</summary>
    bool SMove(string source, string destination, string member, CancellationToken cancellationToken = default);

    /// <summary>SUNIONSTORE：并集写入目标键</summary>
    long SUnionStore(string destination, params string[] keys);

    /// <summary>SINTERSTORE：交集写入目标键</summary>
    long SInterStore(string destination, params string[] keys);

    /// <summary>SDIFFSTORE：差集写入目标键</summary>
    long SDiffStore(string destination, params string[] keys);

    /// <summary>SINTERCARD（7.0+）：交集基数，可限量</summary>
    long SInterCard(IEnumerable<string> keys, long? limit = null, CancellationToken cancellationToken = default);

    /// <summary>SSCAN：增量遍历集合成员</summary>
    (long Cursor, RedisValue[] Items) SScan(string key, long cursor = 0, string? match = null, long? count = null, CancellationToken cancellationToken = default);

    // ---- Sorted Set ---------------------------------------------------------------------

    /// <summary>ZADD：添加/更新成员分数，返回新增数</summary>
    long ZAdd(string key, IEnumerable<KeyValuePair<double, string>> members, CancellationToken cancellationToken = default);

    /// <summary>ZREM：删除成员，返回删除数</summary>
    long ZRem(string key, params string[] members);

    /// <summary>ZSCORE：取成员分数</summary>
    RedisValue ZScore(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>ZMSCORE（6.2+）：批量取分数</summary>
    RedisValue[] ZMScore(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>ZCARD：成员数</summary>
    long ZCard(string key, CancellationToken cancellationToken = default);

    /// <summary>ZCOUNT：分数区间内成员数</summary>
    long ZCount(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>ZRANGE：按排名区间取成员</summary>
    RedisValue[] ZRange(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANGE：按排名区间反向取成员</summary>
    RedisValue[] ZRevRange(string key, long start, long stop, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZRANGEBYSCORE：按分数区间取成员</summary>
    RedisValue[] ZRangeByScore(string key, string min, string max, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANGEBYSCORE：按分数区间反向取成员</summary>
    RedisValue[] ZRevRangeByScore(string key, string max, string min, bool withScores = false, long? offset = null, long? count = null, CancellationToken cancellationToken = default);

    /// <summary>ZRANK：成员排名（0 起）；成员不存在返回 null。</summary>
    long? ZRank(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>ZREVRANK：成员反向排名，不存在返回 null</summary>
    long? ZRevRank(string key, string member, CancellationToken cancellationToken = default);

    /// <summary>ZINCRBY：累加成员分数并返回新分数</summary>
    RedisValue ZIncrBy(string key, double increment, string member, CancellationToken cancellationToken = default);

    /// <summary>ZPOPMIN：弹出最小成员</summary>
    RedisValue[] ZPopMin(string key, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>ZPOPMAX：弹出最大成员</summary>
    RedisValue[] ZPopMax(string key, int count = 1, CancellationToken cancellationToken = default);

    /// <summary>ZRANDMEMBER（6.2+）：随机取成员</summary>
    RedisValue[] ZRandMember(string key, int count, bool withScores = false, CancellationToken cancellationToken = default);

    /// <summary>ZREMRANGEBYSCORE：按分数区间删除</summary>
    long ZRemRangeByScore(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>ZREMRANGEBYRANK：按排名区间删除</summary>
    long ZRemRangeByRank(string key, long start, long stop, CancellationToken cancellationToken = default);

    /// <summary>ZUNIONSTORE：并集写入目标键</summary>
    long ZUnionStore(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    /// <summary>ZINTERSTORE：交集写入目标键</summary>
    long ZInterStore(string destination, IReadOnlyList<string> keys, IReadOnlyList<double>? weights = null, string? aggregate = null, CancellationToken cancellationToken = default);

    /// <summary>ZSCAN：增量遍历排序集成员</summary>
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

    /// <summary>ZLEXCOUNT：字典序区间内成员数</summary>
    long ZLexCount(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>ZREMRANGEBYLEX：按字典序区间删除</summary>
    long ZRemRangeByLex(string key, string min, string max, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMIN：阻塞弹出最小成员，超时返回 null。</summary>
    (string Key, string Member, double Score)? BZPopMin(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZPOPMAX：阻塞弹出最大成员，超时返回 null。</summary>
    (string Key, string Member, double Score)? BZPopMax(IEnumerable<string> keys, double timeoutSeconds, CancellationToken cancellationToken = default);

    /// <summary>BZMPOP（Redis 7.0+）：从第一个非空集合阻塞弹出 count 个成员。</summary>
    (string Key, (string Member, double Score)[] Items)? BZMPOP(double timeoutSeconds, IEnumerable<string> keys, bool min, int count = 1, CancellationToken cancellationToken = default);

    // ---- Bitmap / HyperLogLog / Geo -------------------------------------------------------

    /// <summary>SETBIT：置指定位，返回旧值</summary>
    bool SetBit(string key, long offset, bool value, CancellationToken cancellationToken = default);

    /// <summary>GETBIT：读取指定位</summary>
    bool GetBit(string key, long offset, CancellationToken cancellationToken = default);

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
    long BitCount(string key, CancellationToken cancellationToken = default);

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
    long BitCount(string key, long start, long end, CancellationToken cancellationToken = default);

    /// <summary>BITPOS：查第一个指定位的下标，未找到返回 -1</summary>
    long BitPos(string key, bool bit, long? start = null, long? end = null, CancellationToken cancellationToken = default);

    /// <summary>BITOP：AND/OR/XOR/NOT 位运算写入目标键</summary>
    long BitOp(string operation, string destination, params string[] keys);

    /// <summary>PFADD：向 HyperLogLog 添加元素</summary>
    long PfAdd(string key, params string[] elements);

    /// <summary>PFCOUNT：估算基数</summary>
    long PfCount(params string[] keys);

    /// <summary>PFMERGE：合并多个 HyperLogLog</summary>
    bool PfMerge(string destination, params string[] sources);

    /// <summary>GEOADD：添加地理坐标，可带 NX/XX/CH</summary>
    long GeoAdd(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, CancellationToken cancellationToken = default);

    /// <summary>GEODIST：两点间距离</summary>
    RedisValue GeoDistance(string key, string member1, string member2, string unit = "km", CancellationToken cancellationToken = default);

    /// <summary>GEOPOS：取成员经纬度</summary>
    (double Longitude, double Latitude)?[] GeoPos(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    /// <summary>GEOHASH：取成员的 geohash 字符串</summary>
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

    /// <summary>GEORADIUS_RO：只读版（3.4+），主从/哨兵下可落到副本。</summary>
    GeoSearchResult[] GeoRadiusRo(string key, double longitude, double latitude, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>GEORADIUSBYMEMBER_RO：只读版（3.4+），主从/哨兵下可落到副本。</summary>
    GeoSearchResult[] GeoRadiusByMemberRo(string key, string member, double radius, string unit = "km", GeoSearchOptions? options = null, CancellationToken cancellationToken = default);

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

    /// <summary>XADD：追加流条目，返回条目 ID</summary>
    RedisValue XAdd(string key, string field, string value, CancellationToken cancellationToken = default);

    /// <summary>XLEN：流长度</summary>
    long XLen(string key, CancellationToken cancellationToken = default);

    /// <summary>XRANGE：按 ID 区间正序读取条目</summary>
    RedisResult[] XRange(string key, string start = "-", string end = "+", long? count = null, CancellationToken cancellationToken = default);

    /// <summary>XREVRANGE：按 ID 区间反向读取条目</summary>
    RedisResult[] XRevRange(string key, string end = "+", string start = "-", long? count = null, CancellationToken cancellationToken = default);

    /// <summary>跨流读取（XREAD）；blockMs 非 null 时同步阻塞等待。</summary>
    RedisResult[] XRead(IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, CancellationToken cancellationToken = default);

    /// <summary>消费组读取（XREADGROUP）；blockMs 非 null 时同步阻塞等待。</summary>
    RedisResult[] XReadGroup(string group, string consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, bool noAck = false, CancellationToken cancellationToken = default);

    /// <summary>XGROUP CREATE：创建消费者组</summary>
    bool XGroupCreate(string key, string group, string id = "$", bool mkStream = false, CancellationToken cancellationToken = default);

    /// <summary>XACK：确认条目，返回确认数</summary>
    long XAck(string key, string group, params string[] ids);

    /// <summary>XDEL：删除条目，返回删除数</summary>
    long XDel(string key, params string[] ids);

    /// <summary>XTRIM：按 MAXLEN/MINID 裁剪流</summary>
    long XTrim(string key, long maxLen, bool approximate = true, CancellationToken cancellationToken = default);

    /// <summary>XADD 带裁剪与 NOMKSTREAM；流不存在且 noMkStream=true 时返回 nil。NOMKSTREAM/MINID/LIMIT 需 Redis 6.2+。</summary>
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

    /// <summary>XINFO GROUPS：消费者组列表</summary>
    RedisResult[] XInfoGroups(string key, CancellationToken cancellationToken = default);

    /// <summary>XINFO CONSUMERS：组内消费者列表</summary>
    RedisResult[] XInfoConsumers(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XGROUP SETID：重设组的最后交付 ID</summary>
    bool XGroupSetId(string key, string group, string id, CancellationToken cancellationToken = default);

    /// <summary>XGROUP CREATECONSUMER（6.2+）：显式创建消费者</summary>
    bool XGroupCreateConsumer(string key, string group, string consumer, CancellationToken cancellationToken = default);

    /// <summary>XGROUP DELCONSUMER：返回该消费者被丢弃的待确认条目数。</summary>
    long XGroupDelConsumer(string key, string group, string consumer, CancellationToken cancellationToken = default);

    /// <summary>XGROUP DESTROY：删除消费者组</summary>
    long XGroupDestroy(string key, string group, CancellationToken cancellationToken = default);

    /// <summary>XSETID：重设流的最后 ID。</summary>
    bool XSetId(string key, string lastId, CancellationToken cancellationToken = default);

    // ---- Script ---------------------------------------------------------------------------

    /// <summary>EVAL：执行 Lua 脚本</summary>
    RedisValue Eval(string script, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    /// <summary>EVAL：执行 Lua 脚本</summary>
    RedisValue Eval(string script, CancellationToken cancellationToken = default);

    /// <summary>预编码脚本的 EVAL（热路径：脚本字节只编码一次）；无 key 传 <see cref="string.Empty"/>；标量/表均保真。</summary>
    RedisResult EvalScript(byte[] script, string key, IReadOnlyList<RedisValueInput>? arguments = null, CancellationToken cancellationToken = default);

    /// <summary>EVALSHA：按脚本摘要执行</summary>
    RedisValue EvalSha(string sha1, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    /// <summary>SCRIPT LOAD：把脚本载入服务器缓存，返回 sha1</summary>
    RedisValue ScriptLoad(string script, CancellationToken cancellationToken = default);

    /// <summary>逐主节点 SCRIPT LOAD（集群下脚本缓存是节点本地状态），返回 sha1。</summary>
    string ScriptLoadAllMasters(string script, CancellationToken cancellationToken = default);

    /// <summary>逐主节点 FUNCTION LOAD（7.0+），返回库名。</summary>
    string FunctionLoadAllMasters(string libraryCode, bool replace = false, CancellationToken cancellationToken = default);

    /// <summary>SCRIPT EXISTS：查询脚本是否已在缓存</summary>
    bool[] ScriptExists(params string[] sha1s);

    /// <summary>SCRIPT FLUSH：清空脚本缓存</summary>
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

    /// <summary>FUNCTION DELETE：删除函数库</summary>
    bool FunctionDelete(string libraryName, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION LIST：嵌套数组；withCode=true 附带源码。</summary>
    RedisResult FunctionList(string? libraryName = null, bool withCode = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION DUMP：导出函数库二进制载荷。</summary>
    RedisValue FunctionDump(CancellationToken cancellationToken = default);

    /// <summary>FUNCTION RESTORE：policy 取 FLUSH / APPEND / REPLACE。</summary>
    bool FunctionRestore(RedisValueInput payload, string? policy = null, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION FLUSH：清空函数库</summary>
    bool FunctionFlush(bool async = false, CancellationToken cancellationToken = default);

    /// <summary>FUNCTION STATS：运行中函数与引擎统计。</summary>
    RedisResult FunctionStats(CancellationToken cancellationToken = default);

    // ---- Server ---------------------------------------------------------------------------

    /// <summary>PING：连通性探测</summary>
    bool Ping(CancellationToken cancellationToken = default);

    /// <summary>INFO：服务器信息（分节返回，节点本地）</summary>
    RedisValue Info(string section = "server", CancellationToken cancellationToken = default);

    /// <summary>DBSIZE：当前库键数（节点本地）</summary>
    long DbSize(CancellationToken cancellationToken = default);

    /// <summary>FLUSHDB：清空当前库</summary>
    void FlushDb(CancellationToken cancellationToken = default);

    /// <summary>TIME：服务器 Unix 秒 + 微秒</summary>
    (long Seconds, long Microseconds) Time(CancellationToken cancellationToken = default);

    /// <summary>CONFIG GET：读服务器配置项</summary>
    Dictionary<string, string> ConfigGet(string parameter, CancellationToken cancellationToken = default);

    /// <summary>CONFIG SET：改服务器配置项</summary>
    bool ConfigSet(string parameter, string value, CancellationToken cancellationToken = default);

    /// <summary>CLIENT SETNAME：给本连接命名</summary>
    bool ClientSetName(string name, CancellationToken cancellationToken = default);

    /// <summary>CLIENT GETNAME：读本连接名</summary>
    RedisValue ClientGetName(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER INFO：集群状态（节点本地）</summary>
    RedisValue ClusterInfo(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER NODES：节点表</summary>
    RedisValue ClusterNodes(CancellationToken cancellationToken = default);

    // ---- 集群扇出遍历 / CLUSTER 子命令 / 分片 PubSub -----------------------------------------

    /// <summary>同步版全键空间遍历：集群下扇出到全部主节点（既有 Scan 只打到一个节点）。</summary>
    string[] ScanKeys(string? match = null, long count = 100, string? type = null, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER SLOTS：槽区间与节点</summary>
    RedisResult ClusterSlots(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER SHARDS（Redis 7.0+）。</summary>
    RedisResult ClusterShards(CancellationToken cancellationToken = default);

    /// <summary>CLUSTER KEYSLOT：服务器真值槽位。</summary>
    long ClusterKeySlot(string key, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER COUNTKEYSINSLOT：按槽路由到持有节点后统计键数</summary>
    long ClusterCountKeysInSlot(int slot, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER GETKEYSINSLOT：按槽路由到持有节点后取键</summary>
    RedisValue[] ClusterGetKeysInSlot(int slot, long count, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER REPLICAS：某主节点的副本</summary>
    RedisValue[] ClusterReplicas(string nodeId, CancellationToken cancellationToken = default);

    /// <summary>CLUSTER MYID：本节点 ID</summary>
    RedisValue ClusterMyId(CancellationToken cancellationToken = default);

    /// <summary>SPUBLISH（Redis 7.0+）。</summary>
    long SPublish(string channel, string message, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB SHARDCHANNELS（Redis 7.0+）。</summary>
    RedisValue[] PubSubShardChannels(string? pattern = null, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB SHARDNUMSUB（Redis 7.0+）。</summary>
    RedisResult PubSubShardNumSub(IEnumerable<string> channels, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB NUMPAT：活跃模式订阅数</summary>
    long PubSubNumPat(CancellationToken cancellationToken = default);

    // ---- SLOWLOG / ACL / CLIENT / COMMAND / LATENCY ------------------------------------------

    /// <summary>SLOWLOG GET：慢日志条目</summary>
    RedisResult SlowLogGet(long? count = null, CancellationToken cancellationToken = default);

    /// <summary>SLOWLOG LEN：慢日志条数</summary>
    long SlowLogLen(CancellationToken cancellationToken = default);

    /// <summary>SLOWLOG RESET：清空慢日志</summary>
    bool SlowLogReset(CancellationToken cancellationToken = default);

    /// <summary>ACL WHOAMI（Redis 6.0+）。</summary>
    RedisValue AclWhoAmI(CancellationToken cancellationToken = default);

    /// <summary>ACL LIST：用户规则列表</summary>
    RedisValue[] AclList(CancellationToken cancellationToken = default);

    /// <summary>ACL GETUSER：单个用户的规则</summary>
    RedisResult AclGetUser(string username, CancellationToken cancellationToken = default);

    /// <summary>ACL CAT：命令分类</summary>
    RedisValue[] AclCat(string? category = null, CancellationToken cancellationToken = default);

    /// <summary>CLIENT LIST：连接列表（节点本地）</summary>
    RedisValue ClientList(CancellationToken cancellationToken = default);

    /// <summary>CLIENT ID：本连接 ID</summary>
    long ClientId(CancellationToken cancellationToken = default);

    /// <summary>CLIENT INFO（6.2+）：本连接详情</summary>
    RedisValue ClientInfo(CancellationToken cancellationToken = default);

    /// <summary>CLIENT GETREDIR（6.0+）：键空间通知重定向目标</summary>
    long ClientGetRedir(CancellationToken cancellationToken = default);

    /// <summary>CLIENT UNBLOCK：解除某连接的阻塞</summary>
    bool ClientUnblock(long clientId, bool timeout = false, CancellationToken cancellationToken = default);

    /// <summary>COMMAND COUNT：服务器命令数</summary>
    long CommandCount(CancellationToken cancellationToken = default);

    /// <summary>COMMAND INFO：命令元信息</summary>
    RedisResult CommandInfo(IEnumerable<string> commands, CancellationToken cancellationToken = default);

    /// <summary>LATENCY LATEST：最新延迟事件</summary>
    RedisResult LatencyLatest(CancellationToken cancellationToken = default);

    /// <summary>LATENCY HISTORY：某事件的延迟序列</summary>
    RedisResult LatencyHistory(string eventName, CancellationToken cancellationToken = default);

    /// <summary>LATENCY RESET：重置延迟统计</summary>
    long LatencyReset(IEnumerable<string>? eventNames = null, CancellationToken cancellationToken = default);

    // ---- Pub/Sub ---------------------------------------------------------------------------

    /// <summary>发布消息，返回收到消息的订阅者数量。</summary>
    long Publish(string channel, string message, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB CHANNELS：活跃频道（节点本地）</summary>
    RedisValue[] PubSubChannels(string? pattern = null, CancellationToken cancellationToken = default);

    /// <summary>PUBSUB NUMSUB：频道的订阅者数</summary>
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
