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

    // ---- Set ---------------------------------------------------------------------------

    long SAdd(string key, params string[] members);

    long SRem(string key, params string[] members);

    RedisValue[] SMembers(string key, CancellationToken cancellationToken = default);

    bool SIsMember(string key, string member, CancellationToken cancellationToken = default);

    bool[] SMIsMember(string key, IEnumerable<string> members, CancellationToken cancellationToken = default);

    long SCard(string key, CancellationToken cancellationToken = default);

    RedisValue SPop(string key, CancellationToken cancellationToken = default);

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

    long ZRank(string key, string member, CancellationToken cancellationToken = default);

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

    // ---- Script ---------------------------------------------------------------------------

    RedisValue Eval(string script, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    RedisValue Eval(string script, CancellationToken cancellationToken = default);

    /// <summary>预编码脚本的 EVAL（热路径：脚本字节只编码一次）；无 key 传 <see cref="string.Empty"/>；标量/表均保真。</summary>
    RedisResult EvalScript(byte[] script, string key, IReadOnlyList<RedisValueInput>? arguments = null, CancellationToken cancellationToken = default);

    RedisValue EvalSha(string sha1, IReadOnlyList<string> keys, IReadOnlyList<string> arguments, CancellationToken cancellationToken = default);

    RedisValue ScriptLoad(string script, CancellationToken cancellationToken = default);

    bool[] ScriptExists(params string[] sha1s);

    bool ScriptFlush(CancellationToken cancellationToken = default);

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
