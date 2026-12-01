# QuickRedis 使用文档

## 连接串

兼容 FreeRedis / StackExchange.Redis 的常见写法：

```
host:port,password=...,user=...,defaultDatabase=12,minPoolSize=1,maxPoolSize=32,connectTimeout=5000,receiveTimeout=5000,ssl=false,idleseconds=300
```

`RedisEndPoint.Parse` 解析，`RedisOptions` 提供四种拓扑的快捷工厂。

- `ssl=true` 走 `SslStream`（TLS 客户端握手，目标主机名取连接串 host）。
- `connectTimeout` 生效于 TCP 连接与 TLS 握手；`receiveTimeout` 作用于同步 socket 超时（异步命令路径不受其限制，阻塞命令可正常长等待）。
- `minPoolSize` 在首次使用时后台补齐多路复用连接；`maxPoolSize` 是多路复用连接与独占连接各自的上限。
- `idleseconds`（默认 300，0 关闭）：空闲连接逐出。突发期撑起的连接超过该时长无使用后由后台清扫逐出（共享逐出到 `minPoolSize` 下限，独占空闲全逐出——突发资源重连成本低），回收 socket 与每连接缓冲（读 4KB + 写缓冲 ≤16KB）；在用与刚被选中的连接不会误逐（Pick 预留即 Touch）。突发型应用保持默认，常驻高吞吐应用可设 0 关闭以免重连抖动。

## 连接模型

- **多路复用（默认）**：普通命令在节点的一组共享连接上执行——命令入 FIFO 待答队列；连接空闲且近期无积压时由调用方直接写（单发零额外调度），并发积压时交给写循环合并成一次 `write`（阻塞前短暂自旋，持续负载下少一次唤醒）；单一读循环按序把回复交给对应命令。在途命令用 `IValueTaskSource` 承载完成，不产生 Task/TCS 分配。取消只放弃该命令的等待，回复仍被按序消费，不影响连接和其他命令；服务端错误按命令隔离。
- **独占连接**：事务（MULTI/EXEC）、订阅者、阻塞命令（BLPOP/BRPOP、BLOCK 的 XREAD/XREADGROUP）各占一条专用连接，避免阻塞读卡住共享连接的应答队列。独占连接仍是串行一问一答。同步 API（`Acquire` / `Dispose` / `HGetAll` / `HSet`）在单机/主从缓存就绪时走同步 `Write/Read`（零 `Task.Run`）；哨兵/集群需要发现或重定向时回退 `Task.Run + 异步路径`，避免 SynchronizationContext 自等待。

## 拓扑口径

- **Standalone**：单节点池。
- **MasterReplica**：写命令走主；读命令在副本间轮询；无副本时读写都走主。
- **Sentinel**：向哨兵查询 `SENTINEL get-master-addr-by-name` 与 `SENTINEL slaves`，结果缓存 10 秒；故障切换或缓存过期时重新发现。
- **Cluster**：CRC16/XMODEM 计算槽位（支持 `{hash-tag}`），`CLUSTER SLOTS` 建槽位映射并缓存 1 分钟；MOVED 更新映射并重试；ASK 仅本次请求带 `ASKING` 发往迁移目标节点（不改槽位映射）。最多重试 4 次。

多 key 命令（MGET/MSET/DEL/SUNIONSTORE/事务等）按第一个 key 路由；集群下请用 `{hash-tag}` 保证同槽。

## 命令覆盖

| 类别 | API |
|---|---|
| String | Get / Set / SetNx / SetEx / MGet / MSet / MSetNx / Incr / IncrBy / IncrByFloat / Decr / DecrBy / Append / StrLen / GetSet / GetDel / GetEx / GetRange / SetRange |
| Hash | HGet / HSet / HSetNx / HMSet / HMGet / HGetAll / HDel / HExists / HLen / HKeys / HVals / HIncrBy / HIncrByFloat / HStrLen / HRandField / HScan |
| List | LPush / RPush / LPushX / RPushX / LPop / RPop / BLPop / BRPop / LLen / LRange / LIndex / LRem / LSet / LTrim / LInsert / LMove / RPopLPush / LPos |
| Set | SAdd / SRem / SMembers / SIsMember / SMIsMember / SCard / SPop / SRandMember / SMove / SUnion / SInter / SDiff / SUnionStore / SInterStore / SDiffStore / SInterCard / SScan |
| SortedSet | ZAdd / ZRem / ZScore / ZMScore / ZCard / ZCount / ZRange / ZRevRange / ZRangeByScore / ZRevRangeByScore / ZRank / ZRevRank / ZIncrBy / ZPopMin / ZPopMax / ZRandMember / ZRemRangeByScore / ZRemRangeByRank / ZUnionStore / ZInterStore / ZScan |
| Key | Del / Unlink / Exists / ExistsMany / Expire / ExpireAt / ExpireTime / PExpireTime / Persist / Ttl / Type / Rename / RenameNx / Touch / Copy / Keys / Scan / RandomKey / Dump / Restore |
| Script | Eval / EvalSha / ScriptLoad / ScriptExists / ScriptFlush |
| Server | Ping / Info / DbSize / FlushDb / Time / ConfigGet / ConfigSet / ClientSetName / ClientGetName / ClusterInfo / ClusterNodes |
| Bitmap | SetBit / GetBit / BitCount（含区间）/ BitPos / BitOp |
| HyperLogLog | PfAdd / PfCount / PfMerge |
| Geo | GeoAdd / GeoDistance / GeoPos / GeoHash |
| Stream | XAdd / XLen / XRange / XRevRange / XRead / XReadGroup / XGroupCreate / XAck / XDel / XTrim |
| PubSub | Publish / Subscribe（频道 + 模式）/ PubSubChannels / PubSubNumSub |
| Transaction | BeginTransaction（可选 WATCH）/ Queue / Exec / Discard |
| Pipeline | `PipelineAsync(IReadOnlyList<string[]>)` |

版本提示：GETDEL / GETEX / LMOVE / SMISMEMBER / ZMSCORE / ZRANDMEMBER / HRANDFIELD / COPY / SET KEEPTTL 需 Redis 6.2+（LPOS 6.0.6+、KEEPTTL 6.0+）；EXPIRETIME / PEXPIRETIME / SINTERCARD 需 7.0+；阻塞命令的小数超时需 6.0+。低版本服务端会返回 `ERR unknown command`，以 `RedisServerException` 抛出。

值语义提示：`Ttl` 返回毫秒（PTTL），-1 永不过期、-2 不存在；`ExpireTime` / `PExpireTime` 返回过期 Unix 时间戳，语义同上；`XAdd` 返回条目 ID 字符串（如 `1638126030001-0`）。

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

核心保持字节为本、零反射、零依赖：默认只处理 `string` / `byte[]` / 数值 / `bool` / `Guid` / 时间等基本类型。复杂对象由调用方在 `RedisOptions` 上配置一对字节级委托（FreeRedis 风格），再用泛型便利方法读写：

```csharp
using System.Text.Json;

var jsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);
var options = RedisOptions.Standalone("127.0.0.1:6379");
options.Serialize = (value, type) => JsonSerializer.SerializeToUtf8Bytes(value, type, jsonOptions);
options.Deserialize = (bytes, type) => JsonSerializer.Deserialize(bytes.Span, type, jsonOptions)!;

await using var redis = QuickRedisClient.Create(options);
await redis.SetAsync("user:1", new User(1, "alice"));       // 序列化 + SET
User? user = await redis.GetAsync<User>("user:1");          // GET + 反序列化
await redis.HSetAsync("users", "1", new User(2, "bob"));    // 同样支持 HSET/HGET
User? bob = await redis.HGetAsync<User>("users", "1");
```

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

独占一条连接：`MULTI` → 入队 → `EXEC`。未 Exec/Discard 就 Dispose 会自动 `DISCARD`，不会把 MULTI 状态泄漏回连接池。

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

```csharp
long cursor = 0;
do
{
    (cursor, RedisValue[] keys) = await redis.ScanAsync(cursor, match: "user:*", count: 100);
    // 处理本批 keys
}
while (cursor != 0);
```

## 常用场景

### 分布式锁

`AcquireAsync` 使用 `SET NX PX` 获取锁，Lua 校验属主后刷新或释放。`waitTimeout` 为 `null` 时一直等待，`TimeSpan.Zero` 时只尝试一次；传入 `refreshInterval` 会启动看门狗自动续期。重试从 2ms 起步指数退避（±25% 抖动，上限 50ms），兼顾释放后的低等待延迟与高竞争下的惊群控制。本机 BDN：8 路无临界区竞争一批从 430.7ms 降至 143.9ms；同步 Acquire+Release 从 157µs 降至 110µs。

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
```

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

同机对比（2026-11-27，Windows 11 / Ryzen 7 5700G / .NET 11 / 本机 Redis 5.0.14 db12，
BenchmarkDotNet 0.16 InProcess，5 预热 + 10 迭代；数字为单次操作均值与分配）：

| 场景 | QuickRedis | SharpRedis | FreeRedis |
|---|--:|--:|--:|
| GET 单发 | **47.2 µs** / 1.79 KB | 68.1 µs / 1.37 KB | 59.6 µs / 3.79 KB |
| SET 单发 | **46.5 µs** / 2.27 KB | 51.0 µs / 1.63 KB | 57.9 µs / 3.12 KB |
| 32 并发 GET | 134.2 µs | 121.1 µs | 1897.9 µs |
| 100 条管道 GET | **142.8 µs** / 22.1 KB | 147.2 µs / 15.0 KB | — |

单命令延迟与分配 QuickRedis 最优；并发/管道吞吐与 SharpRedis 同量级（差距 ≤1.1×，且远低于本机服务端单线程处理带来的公共下限），两者都大幅领先 FreeRedis。仓库基准内置 QuickRedis / SharpRedis 1.0.1 / FreeRedis 1.5.5 / StackExchange.Redis 3.4.35 / NewLife.Redis 7.0.2026.1024 五方对比与 PING canary（上表列出前三方实测数据；NewLife 显式管道读需 `FullPipeline=true`）；换服务器/平台数字会变，复跑基准即可：`dotnet run -c Release -f net11.0 --project benchmarks/QuickRedis.Benchmarks -- --filter "*"`。

## 测试覆盖

共 152 例测试（xunit.v3，直接运行测试 exe；140 通过 / 12 跳过），分七册 + AOT 冒烟：

| 册 | 内容 |
|---|---|
| CoreTests | 连接串解析、RESP 编解码（含长 CJK/二进制）、CRC16 槽位、值转换、参数校验、`IRedisClient` 接口实现 |
| ConcurrencyTests | 并发计数/读写隔离/哈希字段并发/管道保序 |
| CommandTests | 全命令族真机往返（String/Hash/List/Set/ZSet/Key/Bitmap/HLL/Geo/Stream/Server/PubSub/事务） |
| MultiplexTests | 单连接并发 FIFO 配对、错误按命令隔离、管道保序与健康 |
| ScenarioTests | 分布式锁互斥/属主/过期/续期、原子转账、WATCH CAS、5000 字段/2000 成员批量、1MB 大 value、限流 |
| LockTests | 分布式锁互斥/等待释放/看门狗/丢锁/参数校验、同步锁与看门狗从读循环续体调用不死锁 |
| IdleEvictionTests | 空闲连接逐出到下限、独占空闲全逐出、`idleseconds=0` 关闭开关 |

6.2+/7.0 才有的命令按服务器版本动态跳过（本机 5.0.14 跳 6 个，192.168.0.228 的 7.4.9 全跑）。测试目标用 `QUICKREDIS_TEST_CONNECTION` 覆盖，默认 `127.0.0.1:6379,defaultDatabase=12`。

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
- `tests/QuickRedis.Tests.AotSmoke` 是唯一的 `PublishAot=true` 工程，用 `scripts/run-aot-smoke.ps1` 真发布、真运行。

## 错误语义

- Redis 服务端错误 → `RedisServerException`，保留原始消息（如 `WRONGTYPE`），以命令为单位抛回；多路复用下同一连接上的其他并发命令不受影响。
- 集群重定向 → 内部 `RedisRedirectException`，客户端自动处理 MOVED/ASK（ASK 的 `ASKING` 与命令同批原子写出），最多重试 4 次后抛 `RedisException`。
- 连接断开 → 读循环把故障归到所有在途命令，命令侧换连接重试；取消不会破坏多路复用连接（独占连接上的取消仍丢弃连接）。
- 客户端参数冲突（如 SET 的 KEEPTTL+NX、GETEX 的过期+PERSIST、LIMIT 缺半）→ `ArgumentException`，不发网络请求。