# QuickRedis

高性能、AOT 友好的 Redis 连接客户端：单机 / 哨兵 / 集群 / 主从四种拓扑一套 API，零反射、span 编解码、命令面覆盖到 Stream 消费者组运维、Geo 查询族、FUNCTION/FCALL 与管理命令，未封装的还能原始直通。

MIT 协议。

## 安装

```bash
dotnet add package Quick.Redis
```

## 快速上手

```csharp
using QuickRedis;

await using var redis = QuickRedisClient.Standalone("127.0.0.1:6379,defaultDatabase=0");

await redis.SetAsync("key", "value", TimeSpan.FromMinutes(1));
var value = await redis.GetAsync("key");

await redis.HMSetAsync("user:1", new Dictionary<string, string>
{
    ["name"] = "alice",
    ["age"] = "30"
});
var name = await redis.HGetAsync("user:1", "name");
```

四种拓扑：

```csharp
var standalone   = QuickRedisClient.Standalone("host:6379,password=...,defaultDatabase=12");
var sentinel     = QuickRedisClient.Sentinel("mymaster", "s1:26379", "s2:26379");
var cluster      = QuickRedisClient.Cluster("n1:6379", "n2:6379", "n3:6379");
var masterReplica= QuickRedisClient.MasterReplica("master:6379", "replica1:6379");
```

## 特性

- **四种拓扑**：单机、哨兵（自动发现主/从、故障切换刷新）、集群（CRC16 槽位、MOVED/ASK 重定向）、主从（写主读从、轮询）。
- **AOT / trimming 干净**：RESP 编解码基于 `IBufferWriter<byte>` / `Span<byte>` / `Utf8Formatter`，无反射、无动态代码；库工程开启 `IsAotCompatible` 与 trim/single-file/AOT 分析器。Native AOT 冒烟不只"能发布能启动"：原生产物在进程内假 RESP 服务器上真跑一遍六种回复形态、异步+同步两条读取路径、管道保序、错误回复后的连接复用，以及默认序列化器的 enum / `Nullable<T>` 与自定义委托的复杂对象往返。
- **命令面**：String / Hash / List / Set / SortedSet（含 ZADD 修饰符、ZDIFF/ZUNION/ZINTER、字典序、阻塞弹出、ZMPOP）/ Stream（含 XPENDING/XCLAIM/XAUTOCLAIM/XINFO 与消费者组运维）/ Key（含过期条件、OBJECT、COPY 跨库）/ Script（含 FUNCTION/FCALL、EVALSHA 自动重载与逐主节点预加载）/ Bitmap（含 BITFIELD）/ HyperLogLog / Geo（含 GEOSEARCH 全形状）/ Server / 管理面（SLOWLOG / ACL / CLIENT / COMMAND / LATENCY）/ PubSub（频道 + 模式 + 分片订阅 SSUBSCRIBE，按频道槽定节点）/ Transaction（WATCH）/ Pipeline / SCAN 家族 + 集群扇出键空间遍历；未封装的命令走 `Execute` / `ExecuteInputs` 原始直通（异步同步都有）。
- **分布式锁**：`Acquire` / `AcquireAsync` 返回 `QuickRedisLock`，同一客户端内持有者一释放等待方就被唤醒重试（跨进程靠 2ms 起步、上限 50ms 的带抖动指数退避兜底，起点与上限可在 `RedisOptions.LockRetryBase` / `LockRetryMax` 配），属主校验释放、看门狗续期、`HandleLostToken` 与 `IsLost`。
- **二进制友好**：`RedisValueInput` 联合类型（string / byte[] / Memory / Span 隐式转换），二进制值无需中间字符串。
- **可配置序列化**：核心零反射、零依赖；默认序列化器覆盖基本类型 + 枚举（按底层整数）+ `Nullable<T>`，空载荷一律视作缺失。复杂对象用 `RedisOptions.Serialize` / `Deserialize` 字节级委托接入任意序列化库，泛型便利方法同步异步成对共 32 个（`Get/Set/HGet/HSet/SetNx/SetEx/GetSet/GetDel/MGet/MSet/MSetNx/GetOrSet` + Hash 侧 `HSetNx/HMGet/HGetAll/HMSet` 等），不把序列化依赖塞进核心。
- **多路复用连接**：普通命令共享连接——空闲时调用方直写（单发零额外调度），并发时写循环合并成一次 write、单读循环按序分发；在途命令用 `IValueTaskSource` 承载完成（零 Task 分配）。事务/订阅/阻塞命令走独占连接；失败连接直接丢弃，TLS（`ssl=true`）与连接超时生效。
- **接口抽象**：`IRedisClient` 覆盖全部命令面，依赖注入与测试替身直接依赖接口（`AddSingleton<IRedisClient>(sp => QuickRedisClient.Standalone(cs))`）。
- **异步优先**：全链路 `ValueTask` + `CancellationToken`，同步场景可直接使用同一 API。
- **同步命令面**：`redis.Sync` 上每个命令都是真同步 I/O（独占连接直接读写 socket，零 `Task.Run`/状态机），覆盖异步面的全部命令含分布式锁 `Acquire`；哨兵/集群需要发现或重定向时回退到异步路径（`blocking` 属性一并透传，阻塞命令仍占独占连接，不会扣住共享连接的读循环）。阻塞命令（`BLPop`/`BZPopMin`/`XRead BLOCK`/`BLMove`/`WAIT` 等）在等待期间不受 `ReceiveTimeout` 干扰，长阻塞合法。

## 常用场景

```csharp
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

[JsonSerializable(typeof(User))]
internal sealed partial class UserJson : JsonSerializerContext { }

// 对象序列化：一行配置委托，调用侧全泛型（核心零反射、零依赖）
// 走 JsonTypeInfo 重载而非 (object, Type) 反射重载 —— 后者在 Native AOT / 裁剪下会失效（IL2026/IL3050）
var jsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web) { TypeInfoResolver = UserJson.Default };
var options = RedisOptions.Standalone("127.0.0.1:6379");
options.Serialize = (value, type) => JsonSerializer.SerializeToUtf8Bytes(value, jsonOptions.GetTypeInfo(type));
options.Deserialize = (bytes, type) => JsonSerializer.Deserialize(bytes.Span, jsonOptions.GetTypeInfo(type))!;
await using var redis = QuickRedisClient.Create(options);
await redis.SetAsync("user:1", new User(1, "alice"));
User? user = await redis.GetAsync<User>("user:1");
```

```csharp
// 分布式锁：SET NX PX 获取，Lua 属主校验释放；refreshInterval 启用看门狗续期
await using var lockHandle = await redis.AcquireAsync(
    "lock:order",
    TimeSpan.FromSeconds(10),
    waitTimeout: TimeSpan.FromSeconds(5),
    refreshInterval: TimeSpan.FromSeconds(3));
if (lockHandle is null)
{
    throw new TimeoutException("获取分布式锁超时");
}

try
{
    // ... 临界区 ...
}
finally
{
    await lockHandle.DisposeAsync();
}

// 锁被夺走或续期失败时触发
_ = lockHandle.HandleLostToken.Register(() => Console.WriteLine("lock lost"));

// 事务 + WATCH 乐观锁：冲突时 ExecAsync 返回 null，重试即可
await using var tx = await redis.BeginTransactionAsync(["cart:1"]);
tx.Queue(["HINCRBY", "cart:1", "qty", "1"]);
RedisValue[]? committed = await tx.ExecAsync();

// 批量导入：管道分块
for (int i = 0; i < keys.Length; i += 100)
{
    await redis.PipelineAsync(commands[i..Math.Min(i + 100, commands.Length)]);
}
```

## 构建、测试与基准

```bash
dotnet build QuickRedis.slnx -c Release

# 测试（双 TFM；本机 454 例：340 通过 / 114 跳过版本门控与演练靶门控，默认本机 127.0.0.1:6379 db12）
./tests/QuickRedis.Tests/bin/Release/net11.0/QuickRedis.Tests.exe

# 指向其它服务器（高版本命令按服务器版本自动跳过，低版本不会误报）
# 内网另一台 Redis 7.4.9 上跑满全部用例、0 跳过（把 <host> 换成你自己的测试机地址）
QUICKREDIS_TEST_CONNECTION="<host>:6379,defaultDatabase=12" \
  ./tests/QuickRedis.Tests/bin/Release/net11.0/QuickRedis.Tests.exe

# 集群册（一键起本机三主集群 7001-7003、组建槽位并只跑 ClusterTests；-Stop 关闭节点）
./scripts/run-cluster-tests.ps1

# 哨兵/主从册（需主节点已在 6379 运行；一键起副本 6380 + 哨兵 26379 并跑两册；-Stop 关闭副本与哨兵）
./scripts/run-sentinel-tests.ps1

# 哨兵真故障切换演练（另起两组一次性 主/副本/哨兵 靶，逐组跑完即拆；演练会降级/关停节点，故不碰 6379）
./scripts/run-sentinel-tests.ps1 -Drill

# 基准（需 Redis，默认 127.0.0.1:6379 db12；QuickRedis/FreeRedis 用 QUICKREDIS_BENCH_CONNECTION，SharpRedis 用 SHARPREDIS_BENCH_CONNECTION）
dotnet run -c Release -f net11.0 --project benchmarks/QuickRedis.Benchmarks -- --filter "*"

# Native AOT 冒烟（需安装 AOT toolchain）
./scripts/run-aot-smoke.ps1
```

测试覆盖核心编解码、并发正确性、全命令族、多路复用、事务/订阅、释放与逐出、序列化、集群路由与扇出，以及业务场景（分布式锁、CAS、批量插入、大 value）；分 24 册（含一条文档口径防漂移用例），详见使用文档"测试覆盖"与"已知限制"。基准内置 QuickRedis / SharpRedis 1.0.1 / FreeRedis 1.5.5 / StackExchange.Redis 3.4.35 / NewLife.Redis 7.0.2026.1024 五方对比、PING canary 与 EVAL 预编码 A/B（NewLife 显式管道读需 `FullPipeline=true`），数据以本机实测为准（见使用文档"性能实测"），未实测的性能结论不写入文档。

## 文档

- [使用文档](docs/quickredis-usage.md)
- [变更记录](CHANGELOG.md)

## License

MIT
