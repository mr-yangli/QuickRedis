# 变更记录

## 1.1.0

- 修复 ASK 重定向：`ASKING` + 命令发往迁移目标节点（原来发往旧节点），且读掉 ASKING 自身的 +OK 回复，不再污染连接。
- 修复已释放连接被归还连接池：`IsConnected` 叠加 disposed 标记。
- 修复 `WriteBulk(char span)` 长文本/CJK 缓冲区溢出；`EncodeInputs` 容量估算同步修正。
- 修复 `RedisValueInput.IsNullOrEmpty` 语义反转。
- 修复 `XAddAsync` 返回类型（条目 ID 是字符串，原来按整数解析恒为 0），支持多 field/value 与显式 ID；`LTrimAsync` 返回 bool（原来按整数解析 +OK 恒为 0）。
- 事务：未 Exec/Discard 就 Dispose 自动 DISCARD，MULTI 状态不再泄漏回池；EXEC 被 WATCH 中止返回 null；新增 `BeginTransactionAsync(watchKeys)`。
- 订阅者重写：单一接收循环读取所有回复，订阅/退订只写不读（消除读竞争与死锁）；新增模式订阅（PSUBSCRIBE）与 `PubSubChannels` / `PubSubNumSub`；`IsAlive` 反映接收循环故障。**API 变更**：`SubscribeAsync(onMessage, onPatternMessage?)` 在创建时绑定回调。
- `ssl=true` 真正生效（SslStream）；连接超时作用于 TCP 连接与 TLS 握手；`minPoolSize` 首次租用时后台补齐。
- SET 的 KEEPTTL 与过期/NX 冲突、GETEX 过期与 PERSIST 冲突等客户端校验（ArgumentException）。
- 补齐命令：String（DecrBy/IncrByFloat/GetDel/GetEx/GetRange/SetRange/SetEx/MSetNx）、Hash（HSetNx/HIncrByFloat/HStrLen/HRandField/HScan）、List（LInsert/LPushX/RPushX/LMove/RPopLPush/LPos/BLPop/BRPop）、Set（SMIsMember/SMove/存储型并交差/SInterCard/SScan）、SortedSet（ZCount/按分数区间/弹出/ ZMScore/ZRevRank/ZRandMember/存储型并交/ZScan）、Key（Unlink/Keys/Scan/RandomKey/RenameNx/Touch/ExpireTime/Copy/Dump/Restore/ExistsMany）、Bitmap（BitPos/BitOp/区间 BitCount）、PfMerge、GeoPos/GeoHash、Stream（XRange/XRevRange/XRead/XReadGroup/XGroupCreate/XAck/XDel/XTrim）、Server（Time/ConfigGet/ConfigSet/ClientSetName/ClientGetName/ScriptFlush）。
- `HMSetAsync` 增加 `IReadOnlyDictionary<string, string>` 便捷重载。
- 测试扩至 42 个：本机 Redis 5.0.14 动态跳过 6 个 6.2+/7.0 命令，192.168.0.228 的 Redis 7.4.9 上 42 个全绿；测试目标可用 `QUICKREDIS_TEST_CONNECTION` 覆盖。修复 README 快速上手示例。
- 连接层多路复用：普通命令共享连接——空闲直写，并发积压由写循环合并写（突发感知：近期有积压时后续批次首条命令也并入写循环），单读循环按序分发；在途命令用 `IValueTaskSource` 承载完成（零 Task/TCS 分配）。事务/订阅/阻塞命令走独占连接。取消不破坏共享连接，服务端错误按命令隔离。本机实测：单发 GET 47.99µs / SET 46.25µs（FreeRedis 58.8/56.8µs，SharpRedis 71.5/55.4µs）；32 并发 GET 726µs → 135µs（SharpRedis 110µs，差距 6.1× → 1.2×）；100 条管道 777µs → 149µs、分配 47.4KB → 26.3KB（SharpRedis 138µs / 15.0KB）。
- 基准扩展为 FreeRedis / QuickRedis / SharpRedis 三方对比（Get/Set/32 并发/100 条管道）。

## 1.0.0

- 首个版本：单机 / 哨兵 / 集群 / 主从四种拓扑。
- Zero-reflection、span-based RESP2 编解码，库工程开启 AOT/trim 分析器。
- 连接池、MOVED/ASK 重定向、CRC16 槽位映射。
- String / Hash / List / Set / SortedSet / Key / Script / Server / Bitmap / HLL / Geo / Stream / Pipeline 命令集。
- xunit.v3 单测、BenchmarkDotNet 基准（对比 FreeRedis）、Native AOT 冒烟工程与脚本。
