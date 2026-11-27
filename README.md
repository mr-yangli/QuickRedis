# QuickRedis

高性能、AOT 友好的 Redis 连接客户端：单机 / 哨兵 / 集群 / 主从四种拓扑一套 API，零反射、span 编解码、完整命令集。

MIT 协议。

## 安装

```bash
dotnet add package QuickRedis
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
var standalone   = QuickRedisClient.Standalone("host:6379,password=...,defaultDatabase=9");
var sentinel     = QuickRedisClient.Sentinel("mymaster", "s1:26379", "s2:26379");
var cluster      = QuickRedisClient.Cluster("n1:6379", "n2:6379", "n3:6379");
var masterReplica= QuickRedisClient.MasterReplica("master:6379", "replica1:6379");
```

## 特性

- **四种拓扑**：单机、哨兵（自动发现主/从、故障切换刷新）、集群（CRC16 槽位、MOVED/ASK 重定向）、主从（写主读从、轮询）。
- **AOT / trimming 干净**：RESP 编解码基于 `IBufferWriter<byte>` / `Span<byte>` / `Utf8Formatter`，无反射、无动态代码；库工程开启 `IsAotCompatible` 与 trim/single-file/AOT 分析器，Native AOT 冒烟真发布真运行。
- **完整命令**：String / Hash / List / Set / SortedSet / Key / Script / Bitmap / HyperLogLog / Geo / Stream / Server / PubSub（频道+模式）/ Transaction（WATCH）/ Pipeline / SCAN 家族。
- **二进制友好**：`RedisValueInput` 联合类型（string / byte[] / Memory / Span 隐式转换），二进制值无需中间字符串。
- **多路复用连接**：普通命令共享连接——空闲时调用方直写（单发零额外调度），并发时写循环合并成一次 write、单读循环按序分发；在途命令用 `IValueTaskSource` 承载完成（零 Task 分配）。事务/订阅/阻塞命令走独占连接；失败连接直接丢弃，TLS（`ssl=true`）与连接超时生效。
- **接口抽象**：`IRedisClient` 覆盖全部命令面，依赖注入与测试替身直接依赖接口（`AddSingleton<IRedisClient>(sp => QuickRedisClient.Standalone(cs))`）。
- **异步优先**：全链路 `ValueTask` + `CancellationToken`，同步场景可直接使用同一 API。

## 常用场景

```csharp
// 分布式锁：SET NX PX 获取，Lua 属主校验释放（详见使用文档与 ScenarioTests）
bool locked = await redis.SetAsync("lock:order", token, TimeSpan.FromSeconds(10), onlyIfNotExists: true);
await redis.EvalAsync(
    "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
    ["lock:order"], [token]);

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

# 测试（直接运行测试 exe；60 个测试，默认本机 127.0.0.1:6379 db12）
./tests/QuickRedis.Tests/bin/Release/net11.0/QuickRedis.Tests.exe

# 指向其它服务器（高版本命令按服务器版本自动跳过，低版本不会误报）
QUICKREDIS_TEST_CONNECTION="192.168.0.228:6379,defaultDatabase=12" \
  ./tests/QuickRedis.Tests/bin/Release/net11.0/QuickRedis.Tests.exe

# 基准（需 Redis，默认 127.0.0.1:6379 db12，可用 QUICKREDIS_BENCH_CONNECTION 覆盖）
dotnet run -c Release --project benchmarks/QuickRedis.Benchmarks -- --job short

# Native AOT 冒烟（需安装 AOT toolchain）
./scripts/run-aot-smoke.ps1
```

测试覆盖核心编解码、并发正确性、全命令族、多路复用、事务/订阅与业务场景（分布式锁、CAS、批量插入、大 value）；基准内置 FreeRedis 对比（SharpRedis 数据为临时加入对照包的一次性测量），数据以本机实测为准（见使用文档"性能实测"），未实测的性能结论不写入文档。

## 文档

- [使用文档](docs/quickredis-usage.md)
- [变更记录](CHANGELOG.md)

## License

MIT
