# QuickRedis 使用文档

## 连接串

兼容 FreeRedis / StackExchange.Redis 的常见写法：

```
host:port,password=...,user=...,defaultDatabase=9,minPoolSize=1,maxPoolSize=32,connectTimeout=5000,receiveTimeout=5000,ssl=false
```

`RedisEndPoint.Parse` 解析，`RedisOptions` 提供四种拓扑的快捷工厂。

- `ssl=true` 走 `SslStream`（TLS 客户端握手，目标主机名取连接串 host）。
- `connectTimeout` 生效于 TCP 连接与 TLS 握手；`receiveTimeout` 作用于同步 socket 超时（异步命令路径不受其限制，阻塞命令可正常长等待）。
- `minPoolSize` 在首次使用时后台补齐多路复用连接；`maxPoolSize` 是多路复用连接与独占连接各自的上限。

## 连接模型

- **多路复用（默认）**：普通命令在节点的一组共享连接上执行——命令入 FIFO 队列，连接空闲时由调用方直接写（单发无额外调度），并发积压时由写循环合并成一次 `write`；单一读循环按序把回复交给对应命令。并发请求天然批处理；取消只放弃该命令的等待，回复仍被按序消费，不影响连接和其他命令。
- **独占连接**：事务（MULTI/EXEC）、订阅者、阻塞命令（BLPOP/BRPOP、BLOCK 的 XREAD/XREADGROUP）各占一条专用连接，避免阻塞读卡住共享连接的应答队列。独占连接仍是串行一问一答。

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

## 值与二进制

- 返回一律 `RedisValue`（字节为本）：`ToString()` / `ToInt64()` / `ToBoolean()` / `ToArray()` / `AsSpan`，null 回复用 `IsNull` 判断。
- 写入参数用 `RedisValueInput` 联合类型：`string` / `byte[]` / `Memory<char>` / `Memory<byte>` / `Span`（Span 隐式转换会复制为 Memory）隐式转换，二进制值无需中间字符串。
- 嵌套回复（XRANGE、GEOPOS 原始结构等）用 `RedisResult`：`IsArray` / `AsArray()` / `AsValue()`。

```csharp
byte[] payload = [0, 1, 255, 13, 10];
await redis.SetAsync("bin", payload);
byte[]? back = (await redis.GetAsync("bin")).ToArray();
```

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