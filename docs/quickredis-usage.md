# QuickRedis 使用文档

## 连接串

兼容 FreeRedis / StackExchange.Redis 的常见写法：

```
host:port,password=...,user=...,defaultDatabase=12,minPoolSize=1,maxPoolSize=32,connectTimeout=5000,receiveTimeout=5000,ssl=false,idleseconds=300,name=myapp
```

IPv6 用方括号：`[::1]:6379`（`HostAndPort` 也会带方括号回显，便于直接对比与回连）。

`RedisEndPoint.Parse` 解析，`RedisOptions` 提供四种拓扑的快捷工厂。**取值非法一律在解析或 `Create` 时报错，不留到建连时才炸**：

- 主机段为空、含空格/逗号/`=` 直接拒绝——`"password=secret"` 这种漏写主机的串以前会被当成主机名解析成 `host="password=secret"` 连出去。
- 端口必须 1-65535；`defaultDatabase` 不能为负；`minPoolSize ≥ 1` 且 `maxPoolSize ≥ minPoolSize`（此前 `maxPoolSize=0` 会拖到 `SemaphoreSlim` 构造才抛无上下文的 `ArgumentOutOfRangeException`）；三个超时与 `idleseconds` 不能为负（0 表示不限/关闭）。
- 数值项非整数、`ssl` 非 true/false、出现未知选项（如把 `receiveTimeout` 拼成 `recivetimeout`）都抛 `FormatException` 并指名该项——未知选项过去被静默跳过，拼错等于配置没生效。
- 报错信息只标注来源（"来自连接串"），不回显整串，避免把口令写进日志。

- `ssl=true` 走 `SslStream`（TLS 客户端握手，目标主机名取连接串 host）。
- `connectTimeout` 生效于 TCP 连接与 TLS 握手；`receiveTimeout` 同时约束同步读与异步路径：多路复用连接上最早在途命令等待超过该值即判死整条连接并抛 `TimeoutException`（半开连接/服务端不回包不再永久挂起），异步独占连接的非阻塞读与建连握手也以它封顶；设为 0 关闭该限制。同步面的阻塞命令（`BLPop`/`BZPopMin`/`BLMove`/`XRead BLOCK` 等）在独占连接上等待期间会临时放开该超时、读完恢复，因此合法的长阻塞不会被 5 秒掐断（此前 `Sync.BLPop(keys, 30)` 会在 5.0s 抛 `IOException`）；阻塞期间传入的取消令牌会关闭底层传输以打断同步阻塞读（连接随之判死），异步阻塞命令则直接由取消令牌中断（不套 `receiveTimeout`，等待时长以服务器端阻塞参数为准）。
- `minPoolSize` 在首次使用时后台补齐多路复用连接；`maxPoolSize` 是多路复用连接与独占连接各自的上限。
- `idleseconds`（默认 300，0 关闭）：空闲连接逐出。突发期撑起的连接超过该时长无使用后由后台清扫逐出（共享逐出到 `minPoolSize` 下限，独占空闲全逐出——突发资源重连成本低），回收 socket 与每连接缓冲（读 4KB + 写缓冲 ≤16KB）；在用与刚被选中的连接不会误逐（Pick 预留即 Touch）。突发型应用保持默认，常驻高吞吐应用可设 0 关闭以免重连抖动。
- `name=`（别名 `clientname=`）：**池级连接名**。每条新建连接在握手阶段自动 `CLIENT SETNAME`，因此 `CLIENT LIST` 里能看到自己的全部连接——这是让连接可识别的正确做法。运行期的 `ClientSetName` 等价（命名当前连接 + 之后每条新连接），但它无法追认已经建好的连接，所以启动时就带上 `name=` 最可靠。
- **连接作用域命令（`CLIENT ID` / `CLIENT INFO` / `CLIENT GETREDIR` / `CLIENT GETNAME` / `ACL WHOAMI`）走独占连接**：在池化的共享连接上，这类命令只会随机命中某一条连接，"本连接"的说法无从谈起；它们本身是低频诊断调用，独占租用的成本可忽略。节点级命令（`CLIENT LIST`、`INFO`、`CONFIG`、`SLOWLOG`、`MEMORY`、`COMMAND`）仍在共享连接上执行。
- `RetryWritesOnDisconnect`（默认 true）：断连时是否重发**写**命令，见"错误语义"。

## 连接模型

- **多路复用（默认）**：普通命令在节点的一组共享连接上执行——命令入 FIFO 待答队列；连接空闲且近期无积压时由调用方直接写（单发零额外调度），并发积压时交给写循环合并成一次 `write`（阻塞前短暂自旋，持续负载下少一次唤醒）；单一读循环按序把回复交给对应命令。在途命令用 `IValueTaskSource` 承载完成，不产生 Task/TCS 分配。取消只放弃该命令的等待，回复仍被按序消费，不影响连接和其他命令；服务端错误按命令隔离。
- **独占连接**：事务（MULTI/EXEC）、订阅者、阻塞命令（BLPOP/BRPOP、BLOCK 的 XREAD/XREADGROUP）各占一条专用连接，避免阻塞读卡住共享连接的应答队列。独占连接仍是串行一问一答。同步 API（`Acquire` / `Dispose` / `HGetAll` / `HSet`）在单机/主从缓存就绪时走同步 `Write/Read`（零 `Task.Run`）；哨兵/集群需要发现或重定向时回退 `Task.Run + 异步路径`，避免 SynchronizationContext 自等待。

## 拓扑口径

- **Standalone**：单节点池。
- **MasterReplica**：写命令走主；读命令在副本间轮询；无副本时读写都走主。
- **服务/管理命令恒定由主节点应答**：判定口径是"路由键为空"——`INFO` / `DBSIZE` / `CONFIG` / `CLIENT` / `SLOWLOG` / `LATENCY` / `ACL` / `COMMAND` / `MEMORY` / `PUBSUB` / `SCRIPT` / `FUNCTION` / `SCAN` 这些都是节点本地命令，交给副本或随机节点应答只会得到局部答案（实测主从拓扑下 `InfoAsync` 连续 8 次都由副本回答，集群下 `DbSize` 只反映一个节点）。集群下"主节点"指持有槽 0 的那个主节点，需要**全节点聚合**请用 `ScanKeysAsync` 这类扇出接口，或逐节点 `Execute`。数据读照旧会轮询到副本。
- **只读版命令用来把读打到副本**：`SORT_RO`（7.0+）、`GEOSEARCH`、`GEORADIUS_RO` / `GEORADIUSBYMEMBER_RO`（3.4+）。`SORT` 与 `GEORADIUS`/`GEORADIUSBYMEMBER` 因为有 `STORE` 变体，在服务器侧被标成 `write`（`COMMAND INFO sort` → `write denyoom movablekeys`），因此总是走主节点——不是客户端的选择。
- **Sentinel**：向哨兵查询 `SENTINEL get-master-addr-by-name` 与 `SENTINEL slaves`，结果缓存 10 秒；缓存过期时重新发现，**切换期间不等缓存过期**——写命令打到刚降级的旧主（`-READONLY`）或已崩溃的旧主（连接失败）时立即刷新拓扑并按新主重试一次（150ms 节流）。演练实测：切换后新写落地从 7.9 s / 5.9 s 缩到 14 ms / 约 1.8 s，剩下的差距来自切换前就已发出、回复未回的在途命令（它们仍要等自己那条超时链）。
- **Cluster**：CRC16/XMODEM 计算槽位（支持 `{hash-tag}`），`CLUSTER SLOTS` 建槽位映射并缓存 1 分钟；MOVED 更新映射并重试；ASK 仅本次请求带 `ASKING` 发往迁移目标节点（不改槽位映射）。最多重试 4 次。

多 key 命令（MGET/MSET/DEL/SUNIONSTORE/事务等）按第一个 key 路由；集群下请用 `{hash-tag}` 保证同槽。

## 命令覆盖

| 类别 | API |
|---|---|
| String | Get / Set / SetNx / SetEx / MGet / MSet / MSetNx / Incr / IncrBy / IncrByFloat / Decr / DecrBy / Append / StrLen / GetSet / GetDel / GetEx（含 EXAT/PXAT）/ GetRange / SetRange / SetGet / `SetOptions`（XX/EXAT/PXAT/KEEPTTL） |
| Hash | HGet / HSet / HSetNx / HMSet / HMGet / HGetAll / HDel / HExists / HLen / HKeys / HVals / HIncrBy / HIncrByFloat / HStrLen / HRandField / HScan |
| List | LPush / RPush / LPushX / RPushX / LPop / RPop（含 count）/ BLPop / BRPop / BLMove / LMPop / BLMPop / LLen / LRange / LIndex / LRem / LSet / LTrim / LInsert / LMove / RPopLPush / LPos / LPosCount |
| Set | SAdd / SRem / SMembers / SIsMember / SMIsMember / SCard / SPop（含 count）/ SRandMember / SMove / SUnion / SInter / SDiff / SUnionStore / SInterStore / SDiffStore / SInterCard / SScan |
| SortedSet | ZAdd（`ZAddFlags`：NX/XX/GT/LT/CH）/ ZAddIncr / ZRem / ZScore / ZMScore / ZCard / ZCount / ZRange / ZRevRange / ZRangeByScore / ZRevRangeByScore / ZRangeStore / ZRank / ZRevRank / ZIncrBy / ZPopMin / ZPopMax / BZPopMin / BZPopMax / ZMPop / BZMPOP / ZRandMember / ZRemRangeByScore / ZRemRangeByRank / ZRemRangeByLex / ZRangeByLex / ZRevRangeByLex / ZLexCount / ZDiff / ZUnion / ZInter / ZDiffStore / ZUnionStore / ZInterStore / ZScan |
| Key | Del / Unlink / Exists / ExistsMany / Expire / ExpireAt / PExpire / PExpireAt（均支持 `ExpireCondition` NX/XX/GT/LT）/ ExpireTime / PExpireTime / Persist / Ttl / PTtl / Type / Rename / RenameNx / Touch / Copy（含 DB）/ Keys / Scan / ScanKeys（集群扇出）/ RandomKey / Dump / Restore / Object Encoding/IdleTime/RefCount/Freq / Wait / FlushDb / FlushAll / SwapDb |
| Script | Eval（含预编码字节重载）/ EvalSha（带脚本原文时在 NOSCRIPT 自动重载）/ Eval 的 FUNCTION 版 Fcall / FcallRo / Function Load/Delete/List/Dump/Restore/Flush/Stats / ScriptLoad / ScriptExists / ScriptFlush / ScriptKill |
| Sort / LCS | Sort / SortStore / SortRo / Lcs / LcsIdx |
| Server | Ping / Info / DbSize / Time / ConfigGet / ConfigSet / Client SetName/GetName/List/Id/Info/GetRedir/Unblock / Command Count/Info / SlowLog Get/Len/Reset / Acl WhoAmI/List/GetUser/Cat / Latency Latest/History/Reset / Memory Usage/Doctor/Stats |
| Cluster | ClusterInfo / ClusterNodes / Cluster Slots/Shards/KeySlot/CountKeysInSlot/GetKeysInSlot/Replicas/MyId（后两个按槽路由到持有节点） |
| Bitmap | SetBit / GetBit / BitCount（含区间与 BIT\|BYTE）/ BitPos（含区间与 BIT\|BYTE）/ BitOp / BitField / BitFieldRo |
| HyperLogLog | PfAdd / PfCount / PfMerge |
| Geo | GeoAdd（含 NX/XX/CH）/ GeoDistance / GeoPos / GeoHash / GeoSearch（FROMLONLAT、FROMMEMBER、BYRADIUS、BYBOX）/ GeoSearchFromMember / GeoSearchByBox / GeoSearchStore / GeoRadius / GeoRadiusByMember / GeoRadiusStore / GeoRadiusRo / GeoRadiusByMemberRo（只读版，可落副本） |
| Stream | XAdd（含 MAXLEN/MINID 裁剪与 NOMKSTREAM）/ XLen / XRange / XRevRange / XRead / XReadGroup / XGroup Create/SetId/CreateConsumer/DelConsumer/Destroy / XAck / XDel / XTrim / XPending（摘要与明细）/ XClaim / XAutoClaim / XInfo Stream/Groups/Consumers / XSetId |
| PubSub | Publish / Subscribe（频道 + 模式）/ SubscribeAndWait（等到服务端确认或拒绝）/ PubSubChannels / PubSubNumSub / PubSubNumPat / SPublish / ShardSubscribe（SSUBSCRIBE，按频道槽建立已订阅的订阅者）/ SUnsubscribe / PubSubShardChannels / PubSubShardNumSub；订阅者可读 `LastError` |
| Transaction | BeginTransaction（可选 WATCH）/ Queue / Exec / Discard |
| Pipeline | `PipelineAsync(IReadOnlyList<string[]>)` |
| 原始直通 | `Execute` / `ExecuteInputs`（异步与同步都有，未封装的命令不必等版本） |

版本提示：GETDEL / GETEX / LMOVE / LPOS / SMISMEMBER / ZMSCORE / ZRANDMEMBER / HRANDFIELD / COPY / SET KEEPTTL / ZADD GT、LT / ZDIFF、ZUNION、ZINTER、ZDIFFSTORE / ZRANGESTORE / BLMOVE / XPENDING IDLE / XAUTOCLAIM / XADD NOMKSTREAM、MINID / GEOSEARCH、GEOSEARCHSTORE / BITFIELD_RO / SET…GET 需 Redis **6.2+**；LPOS 6.0.6+、KEEPTTL 6.0+；SINTERCARD / EXPIRETIME / PEXPIRETIME / SORT_RO / LCS / LMPOP、ZMPOP、BLMPOP / BZMPOP / CLUSTER SHARDS / BITCOUNT、BITPOS 的 BIT\|BYTE 单位 / `TYPE` 过滤 需 **7.0+**；FUNCTION / FCALL / SPUBLISH / SSUBSCRIBE 需 **7.0+**；ACL 6.0+、GEOSEARCH 之外多数 Geo 3.2+。低版本服务端返回 `ERR unknown command` 或 `ERR syntax error`，以 `RedisServerException` 抛出——测试册按服务器版本动态跳过，不在低版本上误报。

值语义提示：`Ttl` 返回**秒**（TTL），`PTtl` 返回毫秒（PTTL），两者 -1 表示无过期、-2 表示键不存在；`ExpireTime` / `PExpireTime` 返回过期 Unix 时间戳，语义同上；`XAdd` 返回条目 ID 字符串（如 `1638126030001-0`）；`Sort` 返回元素数组，写入目标键请用 `SortStore`（返回元素数）。

## 值与二进制

- 返回一律 `RedisValue`（字节为本）：`ToString()` / `ToInt64()` / `ToBoolean()` / `ToArray()` / `AsSpan`，null 回复用 `IsNull` 判断。
- 写入参数用 `RedisValueInput` 联合类型：`string` / `byte[]` / `Memory<char>` / `Memory<byte>` / `Span`（Span 隐式转换会复制为 Memory）隐式转换，二进制值无需中间字符串。
- 嵌套回复（XRANGE、GEOPOS 原始结构等）用 `RedisResult`：`IsArray` / `AsArray()` / `AsValue()`。

```csharp
byte[] payload = [0, 1, 255, 13, 10];
await redis.SetAsync("bin", payload);
byte[]? back = (await redis.GetAsync("bin")).ToArray();
```

## 对象序列化（可选配置）

核心保持字节为本、零反射、零依赖：默认只处理 `string` / `byte[]` / 数值 / `bool` / `Guid` / 时间 / **枚举** / **`Nullable<T>`** 这些无反射可得的类型。枚举按其**底层整数**编解码（`[Flags]` 组合、`long` 底层、负值都覆盖）——用整数而不是名字，是为了不让枚举重排把已存数据变成无效值；需要按名存储请自配委托。复杂对象由调用方在 `RedisOptions` 上配置一对字节级委托（FreeRedis 风格），再用泛型便利方法读写：

```csharp
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

[JsonSerializable(typeof(User))]
internal sealed partial class UserJson : JsonSerializerContext { }

var jsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web)
{
    TypeInfoResolver = UserJson.Default,
};

var options = RedisOptions.Standalone("127.0.0.1:6379");
// AOT / trimming 安全：走 JsonTypeInfo 重载，不碰反射式 (object, Type) 重载
options.Serialize = (value, type) => JsonSerializer.SerializeToUtf8Bytes(value, jsonOptions.GetTypeInfo(type));
options.Deserialize = (bytes, type) => JsonSerializer.Deserialize(bytes.Span, jsonOptions.GetTypeInfo(type))!;

await using var redis = QuickRedisClient.Create(options);
await redis.SetAsync("user:1", new User(1, "alice"));       // 序列化 + SET
User? user = await redis.GetAsync<User>("user:1");          // GET + 反序列化
await redis.HSetAsync("users", "1", new User(2, "bob"));    // 同样支持 HSET/HGET
User? bob = await redis.HGetAsync<User>("users", "1");
```

> **别照抄反射式重载**：`JsonSerializer.SerializeToUtf8Bytes(value, type, options)`（`object, Type` 那个）带 `RequiresUnreferencedCode` / `RequiresDynamicCode`，在 Native AOT 与裁剪发布下会失效（编译器会给 `IL2026` / `IL3050`）。上面这种 `GetTypeInfo(type)` + `JsonTypeInfo` 重载组合无此问题，也已实测通过。核心包本身不引用 `System.Text.Json`，序列化实现的 AOT 代价由调用方承担。

> **空值语义**：Redis 的 `SET` 分不清 nil 与空 bulk（`SET k ""` 存的就是空 bulk），因此默认序列化器把**空载荷一律视作缺失**——`SetAsync<string?>(k, null)` 之后 `GetAsync<string>(k)` 得到 `null` 而不是 `""`；写入的空调和读回也是 `null`。需要严格区分空串与缺失，请用非泛型的字节级 API（`Set`/`Get` + `RedisValue`）或自配委托。

**泛型序列化扩展（同步/异步成对）**：异步面挂在 `IRedisClient`，同步面挂在 `ISyncRedisClient`（即 `redis.Sync`），所有方法都走同一个序列化委托，键不存在返回 `default(T)`。

| 类别 | 异步 | 同步 |
|---|---|---|
| 读写 | `GetAsync<T>` / `SetAsync<T>` | `Get<T>` / `Set<T>` |
| 条件写/过期 | `SetNxAsync<T>` / `SetExAsync<T>` | `SetNx<T>` / `SetEx<T>` |
| 取旧值 | `GetSetAsync<T>` / `GetDelAsync<T>`（Redis 6.2+） | `GetSet<T>` / `GetDel<T>` |
| 批量 | `MGetAsync<T>` / `MSetAsync<T>` / `MSetNxAsync<T>` | `MGet<T>` / `MSet<T>` / `MSetNx<T>` |
| 缓存旁路 | `GetOrSetAsync<T>(key, factory, expiry)` | `GetOrSet<T>(key, factory, expiry)` |
| Hash | `HGetAsync<T>` / `HSetAsync<T>` / `HSetNxAsync<T>` / `HMGetAsync<T>` / `HGetAllAsync<T>` / `HMSetAsync<T>` | `HGet<T>` / `HSet<T>` / `HSetNx<T>` / `HMGet<T>` / `HGetAll<T>` / `HMSet<T>` |

`GetOrSet` 是缓存旁路（命中即返回，未命中调用工厂并写回），**非原子**，并发下可能有多个调用方同时生成；要严格单次生成请配合分布式锁。

`IRedisClient` 与 `ISyncRedisClient` 现在都继承 `IRedisSerializationProvider`，因此扩展方法不再做运行时 `is` 判断；自定义客户端替身实现这两个接口时必须提供 `Serialize` / `Deserialize` 两个属性（可用默认序列化器）。键或字段不存在返回 `default(T)`；未配置自定义委托而传入复杂对象时抛 `NotSupportedException`，提示设置 `Serialize` / `Deserialize`。序列化实现（如 `System.Text.Json`）由调用方自行选择，AOT/trim 的代价也由调用方承担；核心包不引入任何序列化库。

## 事务

独占一条连接：`MULTI` → 入队 → `EXEC`。未 Exec/Discard 就 Dispose 会自动 `DISCARD`，不会把 MULTI 状态泄漏回连接池。`WATCH` 与 `MULTI`、入队命令与 `EXEC` 各合并成一次写出，整个事务固定两次往返（此前不带 WATCH 三次、带 WATCH 四次）；入队阶段就被拒绝的命令会让服务器回 `EXECABORT`，`Exec` 抛 `RedisException`（消息带"事务命令入队失败"与服务器原文），连接照常归还。

```csharp
await using var tx = await redis.BeginTransactionAsync();          // 可选：BeginTransactionAsync(["watch:key"])
tx.QueueSet("k", "1").QueueIncr("counter");
RedisValue[]? results = await tx.ExecAsync();                       // WATCH 被中止时返回 null
```

## 订阅

专用连接、单一接收循环读取所有回复；订阅/退订只写不读，回调在接收循环线程执行（不要抛异常或长阻塞）。

```csharp
await using var sub = await redis.SubscribeAsync(
    (channel, body) => Console.WriteLine($"{channel}: {body}"),
    (pattern, channel, body) => Console.WriteLine($"{pattern} => {channel}: {body}")
);
await sub.SubscribeAsync(["news"]);
await sub.PSubscribeAsync(["news.*"]);
// sub.IsAlive 反映连接与接收循环状态；断开后重建订阅者。
```

## 扫描

`ScanAsync` / `SScanAsync` / `HScanAsync` / `ZScanAsync` 返回 `(long Cursor, RedisValue[] Items)`；游标回到 0 表示遍历结束。HScan/ZScan 的 Items 为 field/value（member/score）交替的扁平数组。生产环境优先用 SCAN 家族代替 KEYS。

**注意 `ScanAsync` 是节点本地命令**：集群下它只打到路由到的那一个节点，看到的是该节点持有的槽，不是全键空间。要遍历整个集群请用 `ScanKeysAsync`（`IAsyncEnumerable<string>`）/ `ScanKeysAllAsync` / 同步 `ScanKeys`——它们按主节点扇出、逐节点推进自己的游标，并支持 `MATCH` / `COUNT` / `TYPE`（`TYPE` 需 7.0+）；`ScanKeysAllAsync` 的各主节点并行 SCAN，总时长取决于最慢的节点而不是各节点之和。同理，`DbSizeAsync`、`InfoAsync`、`KeysAsync`、`ConfigGetAsync`、`RandomKeyAsync` 也都是节点本地语义。

```csharp
long cursor = 0;
do
{
    (cursor, RedisValue[] keys) = await redis.ScanAsync(cursor, match: "user:*", count: 100);
    // 处理本批 keys（集群下仅路由到的节点）
}
while (cursor != 0);

// 集群全键空间
await foreach (string key in redis.ScanKeysAsync(match: "user:*", count: 500))
{
    // ...
}
```

## 常用场景

### 分布式锁

`AcquireAsync` 使用 `SET NX PX` 获取锁，Lua 校验属主后刷新或释放。`waitTimeout` 为 `null` 时一直等待，`TimeSpan.Zero` 时只尝试一次；传入 `refreshInterval` 会启动看门狗自动续期。争用时等待方先等"同一客户端里这把锁被释放"的唤醒，持有者一释放就立刻重试；退避轮询只作兜底（起点 / 上限默认 2ms / 50ms，指数退避、±25% 抖动，可在 `RedisOptions.LockRetryBase` / `LockRetryMax` 调整）。本机实测 8 方争用同一把锁各拿 20 次（160 次交接，三次）：异步 123–153 ms → 22–25 ms，同步 124–157 ms → 35–36 ms（跨进程释放仍靠退避轮询兜底）。

```csharp
await using var handle = await redis.AcquireAsync(
    "lock:order:1",
    TimeSpan.FromSeconds(10),
    waitTimeout: TimeSpan.FromSeconds(5),
    refreshInterval: TimeSpan.FromSeconds(3));

if (handle is null)
{
    throw new TimeoutException("获取分布式锁超时");
}

try
{
    // ... 临界区 ...
}
finally
{
    await handle.DisposeAsync();
}
```

同步场景可使用 `redis.Acquire(...)`，返回的 `QuickRedisLock` 同时实现 `IDisposable` 与 `IAsyncDisposable`。`RefreshAsync` / `ReleaseAsync` / `Release` 可手动调用；锁被夺走或看门狗续期失败时，`HandleLostToken` 会取消，`IsLost` 变为 `true`。

### 事务与 WATCH 乐观锁

```csharp
// 原子转账
await using (var tx = await redis.BeginTransactionAsync())
{
    tx.Queue(["DECRBY", "acct:from", "30"]).Queue(["INCRBY", "acct:to", "30"]);
    await tx.ExecAsync();
}

// CAS：WATCH 后写入冲突则 ExecAsync 返回 null，重试
while (true)
{
    long observed = (await redis.GetAsync("cart:1:qty")).ToInt64();
    await using var tx = await redis.BeginTransactionAsync(["cart:1:qty"]);
    tx.Queue(["SET", "cart:1:qty", (observed + 1).ToString(CultureInfo.InvariantCulture)]);
    if (await tx.ExecAsync() is not null)
    {
        break;
    }
}
```

未 Exec/Discard 就 Dispose 会自动 DISCARD，MULTI 状态不会泄漏回连接池。

### 批量导入

```csharp
// Hash：分块 HMSet
for (int i = 0; i < fields.Count; i += 500)
{
    await redis.HMSetAsync("big:hash", fields.Skip(i).Take(500).ToDictionary(f => f.Key, f => (RedisValueInput)f.Value));
}

// 多键：管道分块（EncodeBatch 单缓冲合并写）
for (int i = 0; i < commands.Length; i += 100)
{
    await redis.PipelineAsync(commands[i..Math.Min(i + 100, commands.Length)]);
}

// 清理用 Unlink（异步回收，不阻塞服务端）
await redis.UnlinkAsync("big:hash");
```

### 限流计数器

```csharp
long hits = await redis.IncrAsync("rl:api:1m");
if (hits == 1)
{
    await redis.ExpireAsync("rl:api:1m", TimeSpan.FromMinutes(1));
}
bool allowed = hits <= 100;
```

## 性能实测

同机五方对比（2026-12-27，Windows 11 / Ryzen 7 5700G / .NET 11 / 本机 Redis 5.0.14 db12，
BenchmarkDotNet 0.16 InProcessEmit，**15 预热 + 40 迭代**，28 项客户端对比全部出自**同一次运行**；
同一会话另含下文 12 项库内基准，全会话 28 分 19 秒（40 项）；
`Ratio` / `Alloc Ratio` 取 BDN 同运行输出，基线为 `FreeRedis_GetAsync`；加粗 = 该项第一）：

| 场景 | QuickRedis 10.4.3 | StackExchange.Redis 3.4.35 | SharpRedis 1.0.1 | FreeRedis 1.5.5（基线） | NewLife.Redis 7.0.2026.1024 |
|---|--:|--:|--:|--:|--:|
| GET 单发 | **51.7 µs** / 488 B<br>Ratio **0.85** · Alloc 0.13 | 52.8 µs / **448 B**<br>Ratio 0.87 · Alloc **0.12** | 57.7 µs / 1576 B<br>Ratio 0.95 · Alloc 0.41 | 60.7 µs / 3881 B<br>1.00 · 1.00 | 48.7 µs / 272 B<br>Ratio 0.80 · Alloc 0.07（仅同步 API） |
| SET 单发 | **50.9 µs** / 608 B<br>Ratio **0.84** · Alloc 0.16 | 59.6 µs / **440 B**<br>Ratio 0.98 · Alloc **0.11** | 62.0 µs / 1632 B<br>Ratio 1.02 · Alloc 0.42 | 61.2 µs / 3192 B<br>1.01 · 0.82 | 51.4 µs / 320 B<br>Ratio 0.85 · Alloc 0.08（仅同步 API） |
| 32 并发 GET | 133.1 µs / 13.5 KB<br>Ratio 2.19 · Alloc 3.56 | **106.3 µs** / **10.4 KB**<br>Ratio **1.75** · Alloc **2.74** | 114.2 µs / 36.3 KB<br>Ratio 1.88 · Alloc 9.58 | 1971.1 µs / 120.4 KB<br>Ratio 32.47 · Alloc 31.76 | 740.9 µs / 13.8 KB<br>Ratio 12.21 · Alloc 3.63 |
| 100 条显式管道 | **128.0 µs** / **6.63 KB**<br>Ratio 2.11 · Alloc **1.75** | 186.9 µs / 35.4 KB（`CreateBatch`，见下）<br>Ratio 3.08 · Alloc 9.33 | 145.2 µs / 14.9 KB<br>Ratio 2.39 · Alloc 3.94 | 675.5 µs / 211.0 KB<br>Ratio 11.13 · Alloc 55.67 | 129.1 µs / 20.9 KB<br>Ratio 2.13 · Alloc 5.52 |
| SE AutoBatch100 | — | 222.3 µs / 30.8 KB（并发发起自动攒批，与显式管道不等价，不计胜负） | — | — | — |
| 同步面 GET | **45.9 µs** / **32 B**<br>Ratio **0.76** · Alloc **0.008** | 77.0 µs / 120 B（SE 同步 API 是 sync-over-async）<br>Ratio 1.27 · Alloc 0.03 | — | 57.6 µs / 2488 B<br>Ratio 0.95 · Alloc 0.64 | 48.7 µs / 272 B · Ratio 0.80（仅同步 API） |
| 同步面 SET / 100 管道 | **46.1 µs** / **0 B** · 107.0 µs / **5.56 KB**（Ratio 0.76 / 1.76） | — | — | 58.3 µs / 2320 B · — | 51.4 µs / 320 B · — |
| PING canary | 51.0 µs / 536 B（Ratio 0.84；Error 0.27 µs） | — | — | — | — |

> 注：上表同步面分配列（GET 32 B / SET 0 B / 100 管道 5.56 KB）就是本次全量 BDN 的读数，与同进程探针（同步 GET 约 32 B、SET 0 B，五条带选项命令一轮 208 B）同口径；回归用例的分配预算（GET 64 B / SET 32 B / 五条命令 400 B）留有探针与 BDN 之间的波动余量。

本轮（10.4.3）相对上一轮同机全量（读路径首段扁平化版本）的变化与口径说明：

- **单发延迟与分配**：异步 GET 51.7 µs / 488 B（Ratio 0.85，Alloc 0.13）是同运行内最快的异步实现（SharpRedis 57.7 µs / 1576 B、SE 52.8 µs / 448 B、FreeRedis 60.7 µs / 3881 B；NewLife 48.7 µs / 272 B 是同步 API，不参与异步名次）；异步 SET 50.9 µs / 608 B（Ratio 0.84）同样是异步面最快（SharpRedis 62.0、SE 59.6、FreeRedis 61.2；NewLife 51.4 µs / 320 B 是同步 API）。**分配第一仍是 StackExchange**（GET 448 B、SET 440 B；我们 488 B / 608 B）。同步面 GET 45.9 µs / **32 B** 同时是该行最快（含 NewLife 48.7 µs、SE 同步 77.0 µs）与全场分配最低（SE 同步 GET 120 B）；同步 SET 46.1 µs / **0 B** 也是全场最快（NewLife 51.4 µs / 320 B）。与上一轮同机全量 BDN（2026-12-27 读路径扁平化：异步 GET/SET 51.1 / 51.5 µs、800 / 920 B，PING 976 B，同步 GET/SET 45.5 / 47.1 µs、32 / 0 B，同步 100 管道 106.5 µs / 5.56 KB）相比，同步面对照基本不变；异步单发分配再降（GET 800→488 B、SET 920→608 B、PING 976→536 B），延迟同向小幅变化。下降来自标量命令的取结果续体并入 `PendingCommand` 完成源（`IValueTaskSource<RedisValue/long/bool>` 直接投影）与热路径帧收缩。
- **32 并发 GET 仍排第三**：SE 106.3 µs / 10.4 KB、SharpRedis 114.2 µs / 36.3 KB、我们 133.1 µs / 13.5 KB（Ratio 2.19）；分配较上一轮同机 23.8 KB 降为 13.5 KB。并发回复成批到达，标量投影收益不会等比例落到并发每命令上；延迟差距仍指向每次挂起的固定成本与共享连接调度，本轮把取结果续体并入执行管线后延迟基本持平，继续削减需动读循环/挂起模型。
- **显式管道分配第一、延迟与 NewLife 同档**：QuickRedis 128.0 µs / **6.63 KB**（Ratio 2.11），NewLife 129.1 µs / 20.9 KB（Ratio 2.13）差 1.1 µs（误差范围内），分配低约 3.2 倍；SE 的 `CreateBatch` 186.9 µs / 35.4 KB 与 AutoBatch 222.3 µs / 30.8 KB 语义都不等价于"一次写出 N 条"，列出只为完整，不计胜负。
- **库内基准同轮复跑**：同步参数编组、锁事件唤醒与异步读路径拉平的收益见下表（8 方各一轮争用 138.2 ms（10.4.2 前）→ 0.90 ms（上一轮）→ 0.74 ms；同步 SET 分配 568 → 0 B、同步管道 8.5 → 5.56 KB；异步侧 HSET 1160 → 752 B、锁获释 2.86 → 2.08 KB、EVAL 0.94 → 0.54 KB、预编码 EVAL 1.21 → 0.75 KB、续期 ×100 136.5 → 88.1 KB）。
- NewLife 只有同步 API，管道需 `FullPipeline=true`（否则 `Get` 不入队会让 `StopPipeline` 永久等待）。
- **样本量必须够**：同一台机器同一批代码，10 迭代那轮把 SharpRedis 并发报成 155.8 ± 7.5 µs，40 迭代复跑真值 106–119 µs（会改名次）；本机跨运行延迟噪声实测 ±30–68%，只认同一次运行内的 Ratio 与确定性可复现的 Allocated。本轮 28 项 Error 最大的是 SE AutoBatch100（8.43 µs），单发项最大是 SE SetAsync（3.32 µs）与 SharpRedis SetAsync（3.53 µs）；QuickRedis 单发项最高 0.47 µs（SET），同步 GET 0.11 µs、PING 0.27 µs。

同机库内基准（2026-12-27，QuickRedis 单边，与上表同一次 BDN 会话，**15 预热 + 40 迭代**；`LockBenchmarks` / `HashBenchmarks` / `DeleteBenchmarks`）：

| 场景 | Mean | Allocated | 说明 |
|---|--:|--:|---|
| HSET 单字段 异步 / 同步 | 51.8 µs / **46.6 µs** | 752 B / **224 B** | 在 100 字段的哈希上写一个字段 |
| HGETALL 异步 / 同步 | 75.9 µs / **62.9 µs** | 18.0 KB / 17.4 KB | 100 字段全转 `Dictionary<string,RedisValue>`，分配主体是键值字符串本身 |
| 锁 一次获释 异步 / 同步 | 111.1 µs / **97.2 µs** | 2.08 KB / **0.90 KB** | 无争用（SET NX + 属主校验 Lua 释放） |
| 锁 续期 ×100 次 | 6.01 ms（≈60 µs/次） | 88.1 KB | 看门狗刷新通路的成本 |
| EVAL 空脚本 / 预编码 A/B | 48.6 µs / 52.0 µs | 0.54 KB / 0.75 KB | 两者同档（误差范围内），预编码延迟未占优且分配高约 200 B → 编码不在热路径 |
| DEL 1000 键 / 10000 键 | 499.5 µs / 4.18 ms（4,177.0 µs） | 16.52 KB / 361.18 KB | 逐键删除的批量口径 |
| **8 方争用同一把锁（各一轮，8 次交接）** | **0.74 ms ± 0.02 ms** | 39.5 KB | 旧表 138.2 ms（10.4.2 前）、上一轮 0.90 ms / 58.4 KB；事件唤醒后不再由退避间隔主导。8 方各拿 20 次（160 次交接）口径见"已知限制" |

复跑：`dotnet run -c Release -f net11.0 --project benchmarks/QuickRedis.Benchmarks -- --filter "*"`；只测并发那一项加 `--filter "*ConcurrentGet32*"`（注意 BDN 的 `--filter` 多个模式要各自作为独立参数传，如 `--filter "*A*" "*B*"`；写成 `*A*:*B*` 会被当成"类型:方法"而只列出不运行，把多个模式塞进同一个带引号参数也匹配不到）。想拿可信数字请至少给到 `--iterationCount 40 --warmupCount 15`（本表就是这个配置；全量 40 项约 30 分钟）。


## 测试覆盖

共 227 个测试方法（xunit.v3，双 TFM 跑满 454 例），分 24 册 + AOT 冒烟 + 集群/哨兵一键靶：

| 册 | 内容 |
|---|---|
| CoreTests | 连接串解析、端点 `ToString` 不外泄密码、RESP 编解码（含长 CJK/二进制）、CRC16 槽位、值转换、参数校验（含异步面校验/释放错误由 faulted `ValueTask` 承载的回归）、`IRedisClient` 接口实现、长错误回复不破坏流对齐 |
| ConcurrencyTests | 并发计数/读写隔离/哈希字段并发/管道保序 |
| CommandTests | 全命令族真机往返（String/Hash/List/Set/ZSet/Key/Bitmap/HLL/Geo/Stream/Server/PubSub/事务） |
| MultiplexTests | 单连接并发 FIFO 配对、错误按命令隔离、管道保序与健康、null 参数数组在任何字节上网前拒绝且不毒化连接 |
| ScenarioTests | 分布式锁互斥/属主/过期/续期、原子转账、WATCH CAS、入队被拒的事务不留 MULTI 状态、5000 字段/2000 成员批量、1MB 大 value 与直读门槛两侧（512 B / 16 KB）两面往返、限流 |
| LockTests | 分布式锁互斥/等待释放/看门狗/丢锁/参数校验、等待方被同客户端的释放唤醒（把退避拉到 10 s 仍能立刻拿到锁，异步与同步各一）、退避选项校验、同步锁与看门狗从读循环续体调用不死锁 |
| IdleEvictionTests | 空闲逐出到下限、独占全逐出、`idleseconds=0` 关闭、清扫回调遇到"年轻"连接必须返回（P0 回归） |
| DisposalTests | `IDisposable`/`IAsyncDisposable` 双契约、两条路径均关闭共享与独占连接、双向幂等、释放后报 `ObjectDisposedException`、池释放中断在租的独占连接并叫醒卡在阻塞读上的持有方 |
| SerializationTests | 委托注入、默认基本类型、enum 与 `Nullable<T>`、空载荷语义、泛型便利方法（含 24 个扩展的同步/异步往返） |
| SyncTests | 同步命令面真同步 I/O 行为与回退路径、同步 GET 与带可选项/变长命令（SET EX NX、HSET、MSET、XADD、EVAL）的分配预算（线程本地精确计数，防止独占租用与参数编组再带回固定分配）、SORT 多 GET 模式（含 STORE 与全部修饰符）不超参数上限 |
| ClusterTests | 跨槽路由（异步+同步）、槽位与服务器 `CLUSTER KEYSLOT` 真值对齐、单种子 MOVED 跟随、空 hashtag 键跨种子可读、hashtag 同槽多键、CROSSSLOT 透传、`CLUSTER INFO/NODES/SLOTS/SHARDS`、扇出遍历覆盖全部主节点、集群只允许 db0 |
| ScriptingTests / SortedSetTests / StreamTests / ListSetTests / GeoBitFieldTests / KeyAdminTests / AdminTests | 按命令族的补充面与版本门控用例 |
| SentinelTests | 哨兵主节点发现、写入落到真主（直连同库核对）、副本被发现、同步面走通；缺 masterName 或哨兵节点时构造期报错；刷新复用连接池不泄漏；**并发取消的调用方不得拖垮单飞刷新**（一半请求带已取消令牌，另一半必须照常拿到拓扑） |
| MasterReplicaTests | 写落主池、读轮询到副本池（副本上可见复制后的值）、无副本时读回退主池、多键命令 |
| DisconnectRetryTests | 进程内假 RESP 服务器做故障注入：写已生效而回复丢失时按 `RetryWritesOnDisconnect` 决定重发/抛出，并断言服务器收到的命令词序列（同一条 SET 到两次 / 只有一次 / 读重发的是 GET）；断连重试总尝试次数最多 4 次；并发取消与高频复用交错时不毒化后续命令 |
| ConnectionTimeoutTests | 假 TCP/TLS 服务端验证同步建连的 `connectTimeout` 与取消令牌生效；假慢回复服务端验证多路复用看门狗不会把超时前到达的慢回复误判成超时 |
| DocConsistencyTests | 文档口径防漂移：测试数量与册数对账反射发现数、写死地址的用例必须标注「靶无关」 |
| SentinelFailoverTests | **真故障切换演练**（只在 `run-sentinel-tests.ps1 -Drill` 的一次性靶上跑）：人工提升副本与主节点 SHUTDOWN 两种切换，全程并发持续写，断言"哨兵报出新主之后多久有写成功落地"——实测修复后 14 ms / 约 1.8 s（修复前 7.9 s 与 5.9 s） |

6.2+/7.0 才有的命令按服务器版本动态跳过，不在低版本上误报：本机 Windows 5.0.14 跑满全部用例（跳过的都是版本门控），一台内网 Redis 7.4.9（`QUICKREDIS_TEST_CONNECTION=<host>:6379,...`，host 换成你自己的测试机）上零跳过全绿。测试目标用 `QUICKREDIS_TEST_CONNECTION` 覆盖（默认 `127.0.0.1:6379,defaultDatabase=12`），集群靶用 `QUICKREDIS_CLUSTER_NODES` 覆盖，或直接 `./scripts/run-cluster-tests.ps1` 一键起三主集群并跑集群册；哨兵/主从用 `QUICKREDIS_SENTINEL_NODES` / `QUICKREDIS_REPLICA_NODES` 覆盖，或 `./scripts/run-sentinel-tests.ps1` 一键起副本 + 哨兵并跑这两册。两个脚本都用 `-Stop` 关闭自己拉起的节点（不会动主节点），副本与哨兵的配置、数据、日志都在 `.scratch/` 下。注意本机 Redis 服务需要管理员权限启动；非管理员场景可直接跑 `redis-server.exe redis.windows-service.conf --save ""`——Windows 版的伪 fork 在内存紧张时会 BGSAVE 失败，进而让服务器进入 `-MISCONF` 拒写状态。真实故障切换演练放在独立的一次性靶上：`./scripts/run-sentinel-tests.ps1 -Drill` 会起两组"主 6391/副本 6392/哨兵 26391"与"主 6395/副本 6396/哨兵 26395"（`down-after 3000`），逐组跑完即拆——演练要真的降级/关停节点，绝不能碰共享的 6379/6380/26379。逐组串行、只跑一个 TFM，有两个原因：两个 runner 进程会抢同一组靶，而 Windows 版 redis-server 在系统提交内存不足时会整个进程自杀（实测报 `Out Of Memory allocating 3267 bytes`）。这两册在常规靶上按跳过计。

## 依赖注入与抽象

`IRedisClient` 覆盖客户端全部命令面；`QuickRedisClient` 是其唯一实现（线程安全，内部连接池），一个拓扑注册一个单例：

```csharp
// Program.cs（Microsoft.Extensions.DependencyInjection）
builder.Services.AddSingleton<IRedisClient>(sp =>
    QuickRedisClient.Standalone(sp.GetRequiredService<IConfiguration>().GetConnectionString("Redis")!));
```

要点：

- 用**工厂委托**注册；`AddSingleton<IRedisClient>(实例)` 容器不会负责释放，连接池不会在应用停止时关闭。容器在关闭时会对 `IAsyncDisposable` 调用 `DisposeAsync`（.NET 8+）。
- `QuickRedisClient` 同时实现 `IDisposable` 与 `IAsyncDisposable`（两者幂等互斥）：ASP.NET Core 默认走异步释放，调 `DisposeAsync`；只调同步 `ServiceProvider.Dispose()` 的框架（如 Furion 的 `App.DisposeUnmanagedObjects`）调 `Dispose`，同步关闭全部连接池，不会再抛 `'QuickRedis.QuickRedisClient' type only implements IAsyncDisposable`。自定义 `IRedisClient` 替身只实现 `IAsyncDisposable` 也可以——接口没变，同步释放能力是实现类的可选项。
- 多实例用 keyed services：`AddKeyedSingleton<IRedisClient>("session", (sp, _) => QuickRedisClient.Standalone(csSession))`，消费端 `[FromKeyedServices("session")]`。
- 其它拓扑换成对应工厂：`Cluster(...)` / `Sentinel(...)` / `MasterReplica(...)` / `Create(RedisOptions)`。
- 单元测试替身直接实现 `IRedisClient`，或集成测试连真实实例（参考 `tests/QuickRedis.Tests`）。

## AOT 家规

- 库工程：`IsAotCompatible=true` + `EnableTrimAnalyzer` / `EnableSingleFileAnalyzer` / `EnableAotAnalyzer`。
- 测试、基准、示例显式关闭上述分析器（沿用 QuickSql / QuickJob 的做法）。
- RESP 编解码不依赖 `Encoding.GetString` 之外的反射路径；数字一律 `Utf8Formatter` / `CultureInfo.InvariantCulture`。
- `tests/QuickRedis.Tests.AotSmoke` 是唯一的 `PublishAot=true` 工程，用 `scripts/run-aot-smoke.ps1` 真发布、真运行。冒烟覆盖：连接串（含 `name=`）解析、库内 CRC16 对 12 条真机槽位真值、**进程内假 RESP 服务器上的真实 socket 往返**（`+` / `:` / `$` / `*` / nil / `-ERR` 六种回复，异步面 + 同步面 + 两面管道顺序 + 错误回复后连接仍可用）、默认序列化器的 enum 与 `Nullable<T>`、自定义序列化委托的复杂对象往返、锁入口参数校验。槽位实现走 `InternalsVisibleTo` 调库内 `RedisSlot`，不再在冒烟里抄一份 CRC16（抄的那份永远通过，等于没测）。
- 槽位真值必须按**原始 UTF-8 字节**问服务器：`redis-cli ... CLUSTER KEYSLOT 中文键` 会先经控制台代码页转码，给出的是另一串字节的槽位（实测差出 3730 vs 141）。正确姿势 `printf '%s' 中文键 | redis-cli -x CLUSTER KEYSLOT`，或直接向客户端要（`ClusterTests` 的活库对账就是这样做的）。

## 错误语义

- Redis 服务端错误 → `RedisServerException`，保留原始消息（如 `WRONGTYPE`），以命令为单位抛回；多路复用下同一连接上的其他并发命令不受影响。
- 集群重定向 → 内部 `RedisRedirectException`，客户端自动处理 MOVED/ASK（ASK 的 `ASKING` 与命令同批原子写出），总尝试次数最多 4 次（含首次；热路径首次重定向/故障切换在冷重试前消费），用尽后抛 `RedisException`。
- 连接断开 → 读循环把故障归到所有在途命令，命令侧换连接重试（写命令的重试可由 `RetryWritesOnDisconnect` 关掉）；取消不会破坏多路复用连接（独占连接上的取消仍丢弃连接）。
- **协议错帧一律判死连接**：RESP 帧头必须是整行一个十进制整数（`$12x` 这种带尾部脏数据的写法以前会被 `Utf8Parser` 读成 12，把已经错位的流继续当成对齐的读下去），非法即 `InvalidDataException` 并判死该连接；独占连接上任何**非**服务端错误的读写失败同样判死——否则半条回复留在缓冲里，下一位借用者会接到错位的流。
- **故障切换期间**：写命令打到刚降级的旧主（`-READONLY`，该错误确定意味着命令没生效）或已崩溃的旧主（连接失败）时，客户端强制刷新一次拓扑并按新主重试；被刷新替换掉的池抛出的 `ObjectDisposedException` 也按同一策略处理，不再直接抛给业务。
- 服务端拒绝订阅（低版本无 `SSUBSCRIBE`、ACL `-NOPERM`、订阅数超限）→ 订阅者的 `LastError` 有值且 `IsAlive` 为 false；用 `SubscribeAndWaitAsync` / `ShardSubscribeAsync` 可以当场拿到异常，而不是得到一个静默空转的订阅者。
- 客户端参数冲突（如 SET 的 KEEPTTL+NX、GETEX 的过期+PERSIST、LIMIT 缺半、`COUNT` 缺半的 ANY）→ `ArgumentException`，不发网络请求；异步命令保持原 async 异常语义，错误通过返回的 faulted `ValueTask` 交付而不是同步抛出。
- 释放之后再发命令 → `ObjectDisposedException`（客户端自己挡在命令入口，不会像以前那样把拓扑整份重建、漏掉新建的连接池与清扫定时器）。

## 已知限制

发版前如实列出，避免踩到时才发现：

- **写命令默认是"至少一次"**。连接在收到响应前断开时，客户端会换连接重发——命令可能已在服务器生效而响应没读到，`INCR` / `LPUSH` / 整批管道因此可能被执行两次。要改成"宁可不重发"，设 `RedisOptions.RetryWritesOnDisconnect = false`：写命令遇断连直接抛 `RedisException` 交回调用方决定（读命令始终重试，重发无副作用）。两种行为都用进程内假服务器做过故障注入验证（默认策略下服务器收到两次同一写；关掉后只收到一次并抛错）。
- **协议为 RESP2**。握手按顺序发 `AUTH`（有口令时）、`SELECT`（`defaultDatabase != 0` 时）、`CLIENT SETNAME`（`name=` 设置时），不发 `HELLO`；服务器若以 RESP3 推送（`%` `~` `>` `=` `#` `,` 标记）会抛 `InvalidDataException`。因此不支持客户端侧缓存与 `CLIENT TRACKING` 失效推送。
- **集群下多命令是节点本地语义**：`ScanAsync` / `KeysAsync` / `DbSizeAsync` / `InfoAsync` / `RandomKeyAsync` / `ConfigGetAsync` 只反映路由到的那一个节点。全键空间请用 `ScanKeysAsync`；`CLUSTER COUNTKEYSINSLOT` / `GETKEYSINSLOT` 已按槽路由到持有节点。
- **集群只支持 db0**：Redis 集群节点直接拒绝 `SELECT`，因此 `Cluster(...)` / `Create(options)` 在拓扑为集群且任一节点 `defaultDatabase != 0` 时入口即抛 `ArgumentException`。
- **`FUNCTION` / `SCRIPT LOAD` 是节点本地状态**：集群下需对每个主节点各下发一次，用 `ScriptLoadAllMasters` / `FunctionLoadAllMasters`（异步同步成对，返回各节点一致的 sha1 / 库名，不一致即抛）。`EvalSha(script…)` 那个带原文的重载只会补上"回 NOSCRIPT 的那一台"，不能替代预加载。
- **分片 Pub/Sub 已通到订阅侧**：`SPublish` / `ShardSubscribe`（SSUBSCRIBE）/ `SUnsubscribe` / `PUBSUB SHARDCHANNELS|SHARDNUMSUB|NUMPAT` 齐备。分片频道由持有其槽的节点服务，`ShardSubscribe` 按频道名（含 hashtag 规则）定槽并在**主节点**上建立常驻订阅连接；因此**一个订阅连接只服务一个分片**，跨分片订阅需每个分片各建一个订阅者——这是 Redis 自身的分片语义，不是客户端限制。
- **哨兵刷新期间的连接池复用**：副本池按端点复用，端点没变时沿用同一个池（此前每轮刷新都会 new 新池、把旧池连同连接与清扫定时器整体泄漏）；主节点池同样复用。真实故障切换由 `SentinelFailoverTests` 常规演练覆盖：人工提升副本与主节点崩溃两种路径下，客户端都跟随哨兵的新主继续读写。
- **同步面在需要拓扑发现/重定向时会回退异步**：哨兵/集群的首次发现与 MOVED/ASK 处理走 `Task.Run` + 异步路径，此时不是纯同步 I/O（这是为了避免阻塞多路复用读循环造成自等待的有意取舍）。回退时 `blocking` 属性会一并透传，因此同步阻塞命令在这条路径上仍然走独占连接，不会把共享连接的读循环扣住（有回归用例断言阻塞期间的共享连接数为 0）。
- **`maxPoolSize` 对共享连接与独占连接分别生效**：一条同步/阻塞/事务/订阅命令会占住一个独占额度，`BLPOP key 0` 这类无限阻塞会长期占用（默认 32，请按并发形状显式设置）。
- **锁争用的交接：同一客户端内是事件驱动，跨进程仍是退避轮询**。等待方先等"这把锁在本客户端被释放"的唤醒，持有者一 `Release` 就立刻重试，不必等下一个退避点；别的进程释放锁时感知不到，只能靠退避轮询兜底——起点与上限在 `RedisOptions.LockRetryBase` / `LockRetryMax`（默认 2ms / 50ms，指数退避、±25% 抖动），同步 `Acquire` 对短于一个计时器刻度（Windows 约 15.6 ms）的退避改自旋等待，不再"要 2 ms 实际等 15 ms"。本机实测 8 方争用同一把锁各拿 20 次（160 次交接）：异步 123–153 ms → 22–25 ms，同步 124–157 ms → 35–36 ms。多进程抢同一把锁、又要求快速交接的场景，仍请自己用发布/订阅或队列把"释放"变成事件。
- **TLS 未在真机验证**：`ssl=true` 走 SslStream，但手上没有开 TLS 端口的服务端可做回归覆盖。哨兵/集群的真实故障切换已改为常规演练（`run-sentinel-tests.ps1 -Drill`，见"测试覆盖"），演练量出的 6–8 秒写不通窗口已在 10.4.0 修掉。
- **默认序列化器的边界**：复杂对象必须自配 `Serialize` / `Deserialize` 委托（核心零反射、零依赖）；枚举按底层整数编解码；数字必须整段合法（`"12abc"` 视为解析失败、得到默认值，而不是被读成 12）；空 bulk 一律视作缺失（Redis 无法区分 nil 与 `""`），需要严格区分请用非泛型字节级 API。