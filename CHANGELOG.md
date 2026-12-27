# 变更记录

## 10.4.3

- **修独占租用的固定分配（同步面分配回归）**：10.4.2 收尾的那次提交让 `RentSync` / `RentAsync` 每次租用都无条件新建 linked CTS，并用 `ConcurrentDictionary` 逐次登记在租连接——两条合计每次独占租用多分配 248 B，同步命令、管道、事务、阻塞命令、锁的取放全都要经过这条路。10.4.2 性能表所用的基准产物早于那次提交两天：用同一套 BDN 在当前代码上复跑，同步面 GET 是 376 B 而不是表里的 128 B。改法：① 只有调用方真带了可取消令牌才建联动 CTS，否则直接用池的释放令牌等许可（−208 B）；② 在租登记换成加锁 `HashSet`，增删不再分配节点（−40 B），池释放时在锁内快照后清空、逐条 `Abort` 的语义不变。
- **参数编组：同步面的参数不再分配，异步面每条命令只剩重试要留在堆上的那一个数组**：此前每条命令都先把参数装进 `string[]`，带可选项或变长的命令还要先建 `List` 再展开成第二个数组（List 对象、扩容、展开三次分配）。现在同步面的定长参数在栈上拼装（集合表达式，或 16 槽的内联数组 `StackArgs<T>`），变长命令与"头部 + 尾部"命令拼进池化缓冲 `RentedArgs<T>`（写满翻倍换租，归还时清空引用）；异步面的定长参数同样先上栈、再一次性拷成精确数组，变长命令（MSET / ZADD / XADD / GEOADD / EVAL / FCALL / 多键弹出…）由同步辅助方法拼好后返回——`RentedArgs` 是 ref struct，不能跨 `await`。顺带把 79 处 `Select(...).ToArray()` 取值换成无迭代器的循环，`"OK"` / `"PONG"` / `"QUEUED"` 的判定不再 `ToString()`。实测（HEAD 7924972 对比本版，同进程、每项预热 256 次后 512 次、三轮逐字节一致）：同步 GET 384 → 96 B、SET 832 → 80 B、SET EX NX 1504 → 144 B、HSET 608 → 112 B、MSET×3 1584 → 168 B、HMSET×3 1720 → 248 B、XADD×2 1608 → 192 B、EVAL 672 → 168 B；异步面代码路径没变的 GET / LPUSH / HSET 持平，SET EX NX 1784 → 1032 B、MSET×3 1840 → 1080 B、HMSET×3 1968 → 1216 B、XADD×2 1840 → 1080 B。中途引入又修掉的一个回归：把数组形参直接换成 span 重载后，集合表达式在"数组 / span"两个重载之间优先选 span，所有集合表达式调用点多拷了一次（异步 GET +209 B、LPUSH +272 B）——span 入口改为独立命名（`ExecuteResultSpanAsync` / `ExecuteSpanAsync`）后归零。
- **锁争用的交接在同一客户端内改为事件驱动**：等待方先等"这把锁在本客户端被释放"的脉冲，持有者 `Release`（或续期失败丢锁）后立刻重试，不再等下一个退避点；退避轮询只作兜底（别的进程释放锁感知不到），起点与上限可在 `RedisOptions.LockRetryBase` / `LockRetryMax` 配置（默认仍是 2 ms / 50 ms）。脉冲按键登记等待者并带版本号：尝试期间或之后发生过释放就不退避、马上再试，不丢唤醒；没有等待者时释放路径只是一次字典查找，不分配。同步 `Acquire` 对短于一个计时器刻度的退避改自旋——Windows 上 `WaitOne(2ms)` 实际要等 15.6 ms 以上。实测 8 方争用同一把锁各拿 20 次（160 次交接，三次）：异步 123–153 ms → 22–25 ms，同步 124–157 ms → 35–36 ms。
- **大值读取**：批量字符串剩余不短于 16 KB 且读缓冲已排空时直接读进目标数组，不再经 4 KB 缓冲中转（1 MB 的值此前要走约 256 次"填缓冲 + 拷贝"）；不短于 512 B 的回复用免清零分配。回环时延在噪声内持平，但每个 1 MB GET 的进程 CPU 时间从 0.90–1.21 ms 降到 0.27–0.70 ms（五次交替对比）。
- **事务固定两次往返**：`WATCH` 与 `MULTI` 同一次写出，`EXEC` 接在入队命令后面一起写出（此前不带 WATCH 三次、带 WATCH 四次）。入队阶段被拒的命令由服务器回 `EXECABORT`，此时已不在 MULTI 状态，标记事务结束即可归还连接，不再补发 `DISCARD`；异常消息带上服务器原文。
- **小项**：可取消令牌的等待状态机改用池化构建器（net10 上 GET+令牌 846 → 774 B；net11 的 runtime-async 本就不装箱）；`RedisEndPoint.ToString()` 不再带出密码（记录类型合成的 ToString 会原样打印 `Password`，而端点常被写进日志与异常）；非集群拓扑不再对每条命令做 UTF-8 编码 + CRC16 定槽；多路复用连接的看门狗空闲时长睡（此前每个巡检间隔都醒一次），入队方会叫醒它；默认序列化器的数字解析要求整段合法（`"12abc"` 不再被读成 12）；集群 `ScanKeysAllAsync` 各主节点并行。
- **标量命令投影与分配优化（P0/P1/P2）**：异步标量命令（Get/Set/Incr/Ping/HSET/EXPIRE/EVAL 等）的取结果续体并入 `PendingCommand` 完成源，以 `IValueTaskSource<RedisValue/long/bool>` 直接投影，省掉一层"取 `RedisResult` 再转标量"的续体；池化 `PendingCommand` 的取消等待改用状态槽 + 池化构建器并推迟回池到取消注册释放之后，`PendingCount` 改为 O(1) 计数，RESP 小整数缓存 `-1/0..255`。热路径首帧只留 pool+参数；重试/重定向/READONLY/断连/哨兵 SocketException 在冷适配器先消费首次失败并复用同一重试循环，总尝试次数保持最多 4 次，非标量多路复用也收敛到同一重试决策，不再复制循环。`ExecuteEncodedMultiplexedAsync` 与旧 `ExecuteEncodedAsync` 的非阻塞重试语义合并到一处；`ExecuteAsync` 等公开异步方法保持原 async 异常语义（校验/释放错误由 faulted `ValueTask` 承载，不改为同步抛出）。实测同机全量 BDN（2026-12-27 复跑，40 项，28 分 19 秒）：GET 800→488 B / 51.1→51.7 µs、SET 920→608 B、PING 976→536 B、32 并发 23.8→13.5 KB、HSET 1160→752 B、EVAL 0.94→0.54 KB（预编码 1.21→0.75 KB）、锁获释 2.86→2.08 KB、续期 ×100 136.5→88.1 KB、8 方争用 0.90→0.74 ms / 58.4→39.5 KB；同步面 32 B / 0 B 不变。P1 span 直通未启用（异步重试仍需参数留堆，span 入口先转精确数组）。（审查修复：新增断连尝试预算、并发取消复用、异步校验 faulted ValueTask 三个回归用例，测试口径随之为 227 方法 / 双 TFM 454 例。）
- **审查补丁**：① `SORT` 的 GET 模式个数没有上界，参数拼装误用 16 槽的 `StackArgs<T>`，多 GET（配合 LIMIT/ALPHA/DESC/STORE，参数超过 16 个）会在客户端直接抛"栈上参数槽已满"——改用 `RentedArgs<T>`，Sort / SortStore / SortRo 异步同步同修；② `RespWriter` 的数组重载曾直接 `AsSpan()`，null 参数数组会被静默当成空参数编码成 `*0\r\n`——Redis 对空多批不回包，命令一直挂到 `receiveTimeout` 并判死整条连接；现在公开直通入口（`Execute*` / `ExecuteInputs*`）与 `RespWriter` 数组入口一律抛 `ArgumentNullException`，管道里的 null 命令也在写出任何字节前拒绝；③ 管道与事务的路由槽位只在集群拓扑计算，并清掉两处重复的槽位辅助方法（`SlotOf` / `RedisSlotOf`，统一走 `ComputeSlot`）。
- **审查修复（锁等待）**：`Acquire` / `AcquireAsync` 的等待循环在「版本变化」分支会跳过退避与取消/超时检查——同一客户端内持有者反复快速释放/重新获取时，已过 `waitTimeout` 的等待方可能被拖后或延迟响应取消。现两个循环顶部统一先查 `retryToken`（用户取消抛 OCE，等待超时返回 `null`）；新增 `wait_timeout_is_not_bypassed_when_release_wakeup_skips_the_backoff`（异步同步两面，假服务端卡住第二次 SET，超时后触发版本递增并放行回复，断言等待方不再多发 SET；旧实现实测多发第 3 次 SET 而失败），测试数量口径随之为 227 方法 / 双 TFM 454 例。
- **新增 13 个回归用例**（双 TFM 各 1 次执行）：`sync_get_stays_within_allocation_budget`（同步 GET 分配预算，反向验证：旧实现实测 384 B 即失败）、`sync_marshalled_commands_stay_within_allocation_budget`（SET EX NX / HSET / MSET / XADD / EVAL 五条一轮 208 B，预算 400 B；旧实现约 872 B）、`dispose_aborts_rented_exclusive_connections`、`dispose_interrupts_blocking_read_on_rented_connection`、`waiting_acquire_wakes_on_release_instead_of_polling` 与同步版（把退避拉到 10 s 后仍须在释放后立刻拿到锁——关掉唤醒两条即失败）、`lock_backoff_options_are_validated`、`transaction_with_a_rejected_command_reports_queue_failure_and_leaves_no_multi_state`、`large_values_roundtrip_at_read_thresholds_on_both_surfaces`、`endpoint_to_string_masks_the_password`、`async_watchdog_does_not_fail_replies_that_arrive_before_the_timeout`（假慢回复服务端把回复压到接近 `receiveTimeout`：看门狗醒来后必须重看队头，超时前到达的回复不得被误判超时，连接也不得被悄悄换掉）、`sort_with_many_get_patterns_stays_within_parameter_budget`（5 个 GET 模式配合 LIMIT/ALPHA/DESC 的 Sort 与 4 个 GET 模式配合 STORE 的 SortStore，异步同步都要走通）、`null_argument_array_is_rejected_instead_of_encoding_an_empty_multibulk`（null params 数组必须在任何字节上网前抛 `ArgumentNullException`，管道里的 null 命令同理，之后共享连接照常可用）。全靶复跑：单机、三主集群、副本 + 哨兵三个靶全部拉起后双 TFM 各 223 例全过；两组真故障切换演练通过，Native AOT 冒烟通过。7.4.9 靶本轮未复跑，数量口径里那一个数字是按规则推导的（新增用例没有版本门控）。
- **异步读路径首段扁平化**：多路复用读循环每读一条回复都要在空缓冲上取首字节，此前 `RespReader.ReadAsync` 经 `ReadByteAsync → FillAsync` 两层 async 转发，每次挂起都多建两层状态机。现就地 `await stream.ReadAsync` 补缓冲，单发/空闲命令路径每回复少两层挂起状态机。同进程探针每命令 −135 B（GET 815→680 B、SET 936→807 B、PING 840→703 B，同步 GET 32 B 作对照）；同机全量 BDN（2026-12-27，40 迭代）：GET 936→800 B / 51.3→51.1 µs、SET 1056→920 B、PING 1111→976 B / 64.0→50.5 µs（上一轮 PING 的高方差未复现），32 并发 24.2→23.8 KB（并发回复成批到达，读路径首段每批只付一次）；同步面对照行不变。另试过把 `ExecuteAsync` 改成非 async 透传 + 池化 `ValueTask` 慢路径：实测反增 136 B（标量转换仍需一层续体），已回退不采用。（后续标量投影进一步降至 GET 488 B / SET 608 B / PING 536 B / 32 并发 13.5 KB，见上条与性能表。）
- **性能表**：2026-12-27 同机五方同一次 BDN 运行（15 预热 + 40 迭代，28 项客户端对比 + 12 项库内基准，全会话 28 分 19 秒、40 项全部完成）：异步 GET 51.7 µs / 488 B（Ratio 0.85，同运行异步面最快，比 SharpRedis 57.7 / SE 52.8 快）、SET 50.9 µs / 608 B（Ratio 0.84，异步面最快），分配仍是 SE 第一（448 / 440 B）；同步 GET 45.9 µs / 32 B、同步 SET 46.1 µs / 0 B（均全场最快，分配最低），同步 100 管道 107.0 µs / 5.56 KB；32 并发 133.1 µs / 13.5 KB 排第三（SE 106.3 / 10.4 KB、SharpRedis 114.2 / 36.3 KB），100 条显式管道 128.0 µs / 6.63 KB（分配第一，延迟与 NewLife 129.1 µs 同档）；库内 8 方争用一轮（`AcquireReleaseContended8`，8 次交接）0.74 ms / 39.5 KB（旧表 138.2 ms），同步锁 97.2 µs / 920 B、HSET 同步 46.6 µs / 224 B。完整表与口径见使用文档"性能实测"。

## 10.4.2

- **热路径 await 链重构（本轮性能改动）**：多路复用 `pool.SendAsync`（byte[] / string[] / RedisValueInput[]）与 `SendBatchAsync` 从 `async` 改为尾返回——共享连接的挑选几乎总是同步完成，async 包装只为这一层多挂一个会挂起的状态机盒子；挑选未完成时走按命令类型分重载的慢路径 helper。分层探针（同进程、双轮、`GC.GetTotalAllocatedBytes`）实测：多路层自身 **net11 640→280 B/调用、net10 760→503 B/调用**；net11 上 runtime-async 把这笔挂起成本挪进了调用方的新帧，客户端面只省 **−8 B/调用**（BDN 同运行 1016→1008 / 1448→1440 吻合）；net10 的经典状态机在调用方已有的盒子上挂起，**−256 B/调用端到端保留**（GetAsync 1272→1016 B、SetAsync 1768→1512 B，两轮完全复现）。32 并发 GET 跨运行的 26.8→24.3 KB 含基准代码归一的影响（旧并发 lambda 每任务多一层 async 状态机），只作佐证，主证是同进程分层探针。保留的另一个理由：少一层帧即少一跳续体接续。
- **写出段快照改 scratch 复用**：`DrainAndWriteAsync` 不再每次 `new WriteSegment[_unsent.Count]`，复用连接上的数组（写门保证同一时刻单写者），写完 `Array.Clear` 清槽，不攥着已归还 ArrayPool 的缓冲引用；写中途失败时，剩余尚未触及的已出队段也一并归还池——它们已离开 `_unsent`，`FailAll` 收不到，旧代码在故障路径上把它们直接漏给 GC。
- **socket 读写方案复测后维持否决，且排除了"上次实验被污染"的怀疑**：这次在同一方法体内联分支、不加任何包装层重测——**net10/net11 客户端面依旧零收益**（GetAsync 1016/943 B，与纯流版本差 ≤1 B）。结论：`NetworkStream` 的 Memory 异步路径本就落在同一套池化 overlapped 引擎上，10.4.0 记的"零变化"不是假象。方案整体撤掉，连带的"同一 socket 上混用 NetworkStream 与 Socket 两套 API"风险也就不存在了，无需把同步面改成 Socket 统一。
- **修多路复用故障清退的永久等待窗口**：`FailAll` 原先在锁外排空 `_pending`——一条刚通过故障检查、还没挤进入队锁的命令会在排空之后才入队，之后再也没有读者或写者完成它，调用方无限挂起。现在排空移进入队锁内（与入队方的"先检查后入队"同一把锁），完成动作放到锁外，避免用户续体持锁执行。
- **修 `PendingCommand` 取消回调与复用的代际竞争**：取消回调原先"判代→抢占"两步之间可被抢占——期间对象完成、回池、被新命令租走，恢复后会把新租约误判成取消。现在代际判断、完成抢占与 `ResetForLease` 的复位共用同一把锁互斥。
- **独占路径写一半/读一半失败一律判死连接**：事务与管道的 `SendPipelineResults*` 此前只在 `SendResult*` 上判死——取消发生在读完部分 QUEUED 回复之后时，Dispose 的 DISCARD 会读到残留回复，把错帧连接放回池。`RedisServerException`（完整读完的错误回复，流仍对齐）仍豁免。
- **池释放不再漏进重试面**：`RentSync/RentAsync` 补取许可前后两道 `ObjectDisposedException` 检查；同步/异步管道的解析与租用、阻塞命令的租用全部纳入重试——拓扑刷新替换旧池（ODE）、连接建立失败（SocketException/Timeout）此前会绕过重试直接冒泡，`connection is null` 时命令一个字节都没写出，重试无副作用。
- **释放后不再重建拓扑**：`Pipeline`、事务、脚本扇出、全键扫描、按槽命令与订阅入口补齐释放检查；Sentinel/Cluster Router 增加释放状态，刷新发现完成后再次校验，`DisposeAsync` 等待在途刷新收尾，避免释放后命令偷偷新建连接池与清扫 Timer。
- **同步 TCP/TLS 建连遵守超时与取消**：`ConnectSync` 不再使用无令牌的 `ConnectAsync + Wait(timeout)`，TCP 连接与 TLS 握手共用带 `connectTimeout` 的链接令牌；超时统一抛 `TimeoutException`，调用方取消仍抛 `OperationCanceledException`。
- **同步管道补齐 MOVED 处理**：与异步管道一致——MOVED 意味着该槽命令未被执行，整批刷新拓扑后重发一次安全。
- **`RedisValue.ToInt64` 改严格全串解析**：`Utf8Parser` 默认接受前缀（"12abc" 得 12），现在必须消费完整个 span 才算成功，否则返回 0——与 RESP 帧头解析的严格化同向。`ToBoolean` 与 `implicit operator long` 随之一并收紧。
- **`RedisValueInput` 相等与哈希改为跨表示一致**：string / char 内存 / 字节内存三种表示按 UTF-8 内容互比（此前只有同表示才可能相等，`GetHashCode` 更是按长度哈希，同值不同表示既不等价又会散列碰撞进同一桶）。`Empty` 与 `""` 仍不相等。
- **条件重载的 `Expire` 改用 `PEXPIRE` 毫秒**：秒精度会把亚秒 TTL 截断成 0，而 `EXPIRE key 0` 是立即删键。异步同步两面同改。
- **SET 参数校验对齐服务器真语法**：`KEEPTTL` 只与 EX/PX/EXAT/PXAT 互斥，此前误禁了 `NX + KEEPTTL` 组合；`SetOptions` 补上 `KEEPTTL + EXAT/PXAT` 拒绝；`SetGet` 补上 NX+XX 互斥拒绝（服务器会报 "NX and XX"，提前在客户端拒）。
- **修 `RedisEndPoint.Parse(",,,")` 抛 IndexOutOfRange**：全分隔符的连接串 Split 后没有片段，现在报带原文的 FormatException。
- **事务防重放**：`Exec` 半途失败后 `EXEC` 不再允许重发同一批命令——没有 MULTI 时逐条真实执行就是重复副作用；"已尝试执行"闩锁用 `Interlocked.CompareExchange` 原子抢占（判读与置位一步完成，并发双 `Exec` 只有一个能进），已结束的事务禁止再 Queue/Exec/Discard，Dispose/Discard 清场路径不受影响。
- **基准靶一致性加固（不影响包）**：五方 `GlobalSetup` 写入探针键并由每家各读一次，连接串/库序号配错当场失败而不是拿两台服务器的数字对比；SharpRedis/NewLife 目标从同一连接串派生；并发项统一 `ValueTask`/`Task` 归一，消除某一家的额外状态机；新增 FreeRedis 同步 GET/SET 与 SE `CreateBatch` 显式批对照项；修复 `Convert.ToString` 对 SharpRedis `RedisValue` 的二义性（CS0121，基准工程编译失败）。
- **新增 9 个回归用例**（双 TFM 各 1 次执行）：`RedisValueInput` 跨表示相等与哈希、空键数组参数校验（SUNION/SINTER/SDIFF/PFCOUNT 两面）、SET 冲突旗标校验（KEEPTTL+NX 合法、SetOptions/SetGet 互斥拒）、异步与同步事务结束后拒绝 Queue/Exec/Discard（断言第二次 Exec 不会重放命令）、集群释放后直接路由入口全部拒绝且不重建池、独占管道读失败判死连接、同步 TLS 握手遵守超时与取消。文档口径（README / 使用文档 / 本版变更说明）随反射发现数同步。
- **`receiveTimeout` 覆盖异步路径**：多路复用连接增加看门狗，最早在途命令等待超过 `receiveTimeout` 即判死整条连接并抛 `TimeoutException`，半开连接或服务端不回包不再永久挂起；异步握手与非阻塞独占读同样以它封顶，设为 0 关闭该限制。同步阻塞命令等待期间的取消令牌会关闭底层传输以打断阻塞读（连接随之判死）。
- **释放与拓扑刷新生命周期收口**：锁看门狗收尾与订阅释放等待设 5 秒上限，挂住的续期/接收任务不再阻塞释放；哨兵与集群刷新先挂占位任务再启动，避免同步完成的刷新被字段写回成永不过期的已完成任务；哨兵/集群回退路径的阻塞命令透传 `blocking: true`，不再占用共享连接。新增静默服务端超时、取消与释放回归用例。

## 10.4.1

- **包元数据补丁（无代码变化）**：`Directory.Build.props` 补上 `<PackageReleaseNotes>`，此前发布的包（含 10.4.0）在 NuGet 页面上根本没有"Release Notes"栏，IDE 的更新提示里也只有一行版本号、用户无从知道这一版修了什么。摘要里明确写出行为与 API 同 10.4.0，并指向本文件。
- **加了三处一致的门禁**（`DocConsistencyTests.package_metadata_matches_changelog`）：`props` 里的 `Version`、CHANGELOG 顶部的版本小节、以及包内 `nuspec` 的发布说明必须指向同一个版本号——缺任何一处（比如发了新版本却忘了加 CHANGELOG 小节，或者写了小节却没同步 props）都直接编译期失败。这条正是 10.4.0 发布后复查发现的缺口。

## 10.4.0

- **性能（本轮唯一有数据支撑的改动）**：多路复用路径不再让调用方等 socket 写完才把 ValueTask 交回去——调用方要的是回复（由读循环交付），等写完只是多挂两层会挂起的异步状态机；字节顺序仍由写门保证，写失败照旧由 `FailAll` 归到所有在途命令，所以本条命令拿到的错误不变。实测（同机 BDN，40 迭代）：`GetAsync` 50.6 µs / 1116 B → **45.4 µs / 1016 B**（−10% 延迟、−9% 分配），`PingAsync` 同幅，32 并发 140.0 µs / 29.9 KB → **136.7 µs / 26.8 KB**；**没有被触碰的同步面与批量路径只漂 1–3%**，作为内置对照说明收益超出机器漂移。
- **三个方向被自己的量测否掉，已还原并记录，避免下次重复尝试**：① "编码压在入队锁里是瓶颈"——错：入队锁持有时 GET 均值 805 ns、SET(1KB) 911 ns，累计只占 32 并发墙钟的 **8%**；② 调写循环自旋（预算 48/128/320/640/1280 × 粒度 8/12，外加同进程 12 轮交错 A/B）——**无差异**，先前我看到的"63 ms 降到 48 ms"是机器跑热造成的假象；③ 机会性内联直写（谁抢到写门谁写）——**劣化约 3 倍**（48 → 130/141 ms），因为它把批量打散成一条条单独 syscall。
- **两处 socket 层实验也否掉了**：非 TLS 时把异步读写换成 `Socket.ReceiveAsync/SendAsync(Memory)`（走池化 SocketAsyncOperation，理论上不建 Task）——分配**零变化**（792 → 789 → 791 B），却引入 `Socket` 与 `NetworkStream` 在同一连接上混用的真实风险，所以撤掉不保留。
- **剩下的差距已经定位到层，但没有便宜的解**：用进程级 `GC.GetTotalAllocatedBytes` 做六点线性拟合（管道 n=1/2/5/10/25/100）得出——**每条命令的边际成本 ≈ 94 B**（协议路径本身很干净），**每次 await 的固定成本 ≈ 750 B**；同一批字节 `pool.SendResultSync` 只要 **40 B**，而 `pool.SendAsync` 要 **791 B**。差值既不在 socket API、也不在读循环（管道斜率证明每回复只 ~94 B）、也不在参数数组（`RespWriter.Encode` 87 B、客户端层 153 B、API 层 47 B），而是**热路径上会挂起的异步状态机的个数**。要压这块需要把 `pool.SendAsync → SendMultiplexed → SendAndAwait → pending` 这条链改成尾返回、消掉中间 async 层，是一项有设计量、需要重新过并发语义的改动，不在本轮顺手半做。对标值：StackExchange.Redis 同操作 480 B。

- **基准重测并更正性能口径**（同机五方，15 预热 + 40 迭代，24 项 17 分 23 秒，每项 Error ≤ 1.4 µs）：**32 并发 GET 我们排第三**——StackExchange.Redis 111.4 µs / 10.8 KB、SharpRedis 118.7 µs / 48.6 KB、QuickRedis 140.0 µs / 29.9 KB（慢 26%、分配多 2.8 倍）。上一版文档写"与 SharpRedis 同量级 ≤1.1×"是因为那张表根本没列 SE。单命令延迟仍是我们最快（GET 50.6 µs、SET 75.2 µs），但**单命令分配不是最低**：SE 的 GET/SET 只分配 480 B / 440 B，我们是 1116 B / 1544 B；同步面反过来，`SyncGet` 47.2 µs / **128 B** 同时是该项最快与全场分配最低。显式 100 条管道我们最快（127.3 µs / 9.2 KB；SE 的 219.7 µs 是 AutoBatch，语义不同，不作胜负比较）。差异来源只作为**待测假设**写进文档（入队锁 vs 多连接摊派），没有当成结论。
- **样本量的教训也入档**：同一台机器同一批代码，10 迭代那轮把 SharpRedis 的并发误报成 155.8 ± 7.5 µs，40 迭代复跑真值是 118.7 ± 1.0 µs——差 31%，而且会改变名次；同轮里 SE 领先这条两轮只差 0.6%，可信。文档现在明确要求 `--iterationCount 40 --warmupCount 15`，并记下 BDN 的 `--filter` 多模式必须空格分隔（写成 `*A*:*B*` 会被当成"类型:方法"，只列出不运行）。
- **锁争用特征入档（不改语义）**：8 方争用同一把锁实测 **140.9 ms ± 25.8 ms**，而无争用单轮只要 142 µs。成因从代码核实：等待侧是 2ms 起步、上限 50ms、带 ±25% 抖动的**指数退避轮询**，交接延迟由退避间隔主导而非网络。已写进"已知限制"并给出可操作口径（短临界区高交接请自己把"释放"做成事件，或调低上限），没有擅自改默认值。

- **审查自己写的修复，又抓到两条（已修）**：① 同步面的 `RentSync` 原先在 `try` **之外**——而故障切换期间最常见的那个 `ObjectDisposedException`（刷新把整池换掉）恰恰是租用那一刻抛的，于是它绕过了我刚加的重试分支直接抛给业务；现在租用进 `try`、`finally` 按非空归还。② 单飞刷新共享的是任务，但我把**发起方的取消令牌**也一起共享了：一个被取消的调用方会让所有等这次刷新的命令一起失败，还白烧退避窗口。现在核心任务自带 5s 超时、调用方只按自己的令牌退出（`WaitAsync`），哨兵与集群两条路同口径；新增并发回归用例（一半调用方带已取消令牌）。
- **一条我自己的误判，撤回**：审查报告里我担心"空键即主节点"的新规则会把 `RetryWritesOnDisconnect=false` 的纯读服务命令也带进写重发闸门。逐条核对后确认没有这回事——路由用 `write || ServiceRouted(key)`，而 `MayResendOnDisconnect` 始终只看原始 `write`，两者是分开的。

- **修 P0：入队之后才抛的编码异常会把整条多路复用连接弄成永久错位**（全量审查里唯一一条 P0，已实弹复现）。`EnqueueEncoded` 原先是 `_pending.Enqueue(pending)` 之后再 `RespWriter.Measure`，而 `Measure` 对 `null` 元素抛 `ArgumentNullException`——于是队列里留下一条**永远不会有任何字节上网**的孤儿命令，之后每条回复都被错位配给它：调用方拿到别人的结果，最后一条命令永远等。实测 `MGetAsync(["k", null])` 抛完之后，同一连接上 5 条 GET 一条都回不来。现在 `Measure` 挪到入队之前（参数错误是调用方的事，不该顺带打死连接），而入队之后真的失败（分配失败等）则一律 `FailAll` 判死连接、把在途命令按故障抛回。回归用例带超时，退回旧代码时该用例直接挂死而不是"意外通过"。
- **修 P1：只读了半条回复的独占连接会被放回空闲池毒害下一位**。独占路径（`SendResultSync`/`SendResultAsync`）读失败时只往外抛，从不置故障标记，而池的接纳判据只看 socket 是否还连着——协议已经错帧它看不出来。上一轮我自己下的"连接归还前会验活，毒化不了池"结论是错的，只覆盖了"先 Dispose 再归还"那一路。现在两条独占路径凡是**非** `RedisServerException` 的失败（服务端错误是完整读完的回复，流仍然对齐）一律判死。
- **修 P1：订阅被服务端拒绝不再静默**。接收循环只处理数组回复，`-ERR unknown command 'SSUBSCRIBE'` / `-NOPERM` 这类回复被直接跳过，调用方拿到一个 `IsAlive=True` 却永远收不到消息的订阅者（5.0.14 上实测如此）。现在错误回复会记下 `LastError` 并判故障；新增 `SubscribeAndWaitAsync`，`ShardSubscribeAsync` 也改为**等到 `ssubscribe` 确认或拒绝**才返回。
- **修 P1：XPENDING / XAUTOCLAIM 的结构异常不再当成"没有待办 / 已扫完"**——`while(cursor!="0-0")` 式的消费循环遇到异常回复会直接收工并静默丢掉待认领的消息，现在抛 `RedisException`。顺带把 RESP 帧头的数字解析改成严格模式（`Utf8Parser` 默认允许尾部脏数据，`$12x` 会被读成 12，等于把已经错位的流继续当成对齐的读下去）。
- **修故障切换的四处正确性问题**：① `RefreshAsync` 现在单飞且带序号——旧实现下"慢回答"能把 `_primary` 退回旧主并顺手释放掉真新主的池；② 刷新失败也推进时间戳（成功 10s / 失败 1s 退避），旧实现失败时不推进，拓扑不可用时**每条命令**都重跑一遍全量发现（实测 30 并发 = 30 条哨兵连接）；③ 被替换掉的池抛出的 `ObjectDisposedException` 纳入重试面（这条在我自己的演练时序里就出现过）；④ 哨兵回 `ip='?' port='0'` 或副本 `flags` 含 `s_down/o_down/disconnected/failover` 时不再建池，派生端点统一过 `Validate`。
- **修同步面在回退期间嵌套占用两个独占许可**（回退是在 `try` 里 `return` 的，`finally` 的归还还没跑），哨兵切换瞬间一批 `Sync.BLPop` 会自锁；现在先归还再回退。
- **修命令路由**：`SORT` / `GEORADIUS` / `GEORADIUSBYMEMBER` 在服务器侧是 `write` 命令（因 `STORE` 变体），此前标成读 → 主从/哨兵拓扑下**恒**报 `-READONLY`（实测 8/8）；改为主节点路由，并补上真正的只读版 `GeoRadiusRo` / `GeoRadiusByMemberRo`（异步同步成对，可落副本）。`TOUCH` 从写改回读（服务器标 `readonly fast`）。服务/管理命令统一按"路由键为空即主节点应答"处理（口径见"拓扑口径"）。`GeoRadiusStoreAsync` 的定槽键从目标键改回**源键**（与同步面一致，也与 Redis 的 keyspec 一致）。
- **修参数与文档口径**：`BITCOUNT` / `BITPOS` 不再无条件发单位词（`BYTE` 本来就是默认值，写出来反而只有 7.0+ 认，实测 5.0.14 直接 `ERR syntax error`）；`GeoSearchOptions.Any` 在没有 `Count` 时改为抛 `ArgumentException`（以前静默丢弃，调用方以为生效）；`XADD` 的 NOMKSTREAM/MINID/LIMIT 标注 6.2+，`SCAN TYPE` 从误写的 7.0+ 改成 6.0；`name=` 与 `ClientSetName` 增加服务端同款校验（含空格/控制字符/超长的名字会让**每条新建连接**都在握手阶段失败），`ClientSetName` 改为服务端确认接受之后才落地，`Cluster`/`Sentinel` 的运行期连接名也覆盖此后新建的池。
- **删除一条空头承诺**：文档原写 `SetOptions` 支持 `IDLE`，实测 7.4.9 上 `SET ... IDLE`（含与 `KEEPTTL`/`GET` 组合的四种写法）一律 `ERR syntax error`，`OBJECT IDLETIME` 在该版本也只读不写——因此不是补字段而是把承诺去掉并写明原因。
- **修释放语义**：`DisposeSync` 现在先取消循环令牌再释放信号量（`CTS.Dispose` / `SemaphoreSlim.Dispose` 都不会唤醒已挂在 `WaitAsync` 上的等待者，旧实现让容器同步释放路径每条多路复用连接留下一个永久挂起的任务），并补上 `_writeGate` 的释放；命令面新增释放标记检查，释放后发命令直接 `ObjectDisposedException`，不再把拓扑整份重建（此前集群客户端 `DisposeAsync()` 之后 `SetAsync` 竟然成功，新建的池再没人持有）。

- **哨兵/集群故障切换后不再等满拓扑时效窗（本轮演练量出来的最大一条）**：`SentinelRouter` 的拓扑刷新只按 10s 时效窗走，主节点一被切走，客户端手里还是旧端点——写打到刚降级的旧主得 `-READONLY`、打到已崩溃的旧主得连接错误，而这两种错误此前都被原样抛回。真机演练（一次性哨兵靶 + 全程持续写流量，按**完成时刻**计）量到的窗口是：**哨兵已经报出新主之后，仍连写 127 次失败、7.9 秒才写通**（人工提升副本：旧主进程还活着，只是降级成副本）与 **2 次失败、5.9 秒**（主节点 `SHUTDOWN`）。现在写命令遇到 `-READONLY`（该错误确定意味着命令没生效，重试安全）或主节点连接失败时，强制刷新一次拓扑并按新主重试一次；同步面把这两类情况交给异步回退路径处理。刷新带 150ms 节流，免得切换风暴把哨兵连接打满。同量具同靶复测：**14 ms / 0 次失败** 与 **约 1.8 s / 0 次失败**。反向验证：把两条自愈入口关掉，演练退回 7916 ms / 5926 ms。
  - 残留一条要说清楚：**切换之前就已发出、回复还没回来的写**仍要等它自己那条超时/重试链走完（实测在途命令耗时 6–10 秒）——刷新只救"之后发出的命令"，救不了已经压在死连接写缓冲里的。演练断言的是"哨兵报出新主之后多久有写成功落地"，因此这个耗时仍被计入。
- **哨兵演练量具自己的两处坑（都被时序输出抓出来）**：① 探测必须**并发**发出——串行等回复时，一条卡住的写会把 50ms 节拍饿死，出现"零失败却报 2 秒"；② 有界并发的上限不能低于切换期间堆积的待决命令数（16 路时同样虚报近 2 秒），且水位要用能减的计数器，`ConcurrentBag.Count` 只增不减会把循环直接卡死。现在断言消息带上提升前后若干条探测的 `发车→耗时` 时序，任何一次失败都能直接看出是哪一段在慢。
- **新增哨兵真故障切换演练册**（`SentinelFailoverTests` + `run-sentinel-tests.ps1 -Drill`）：此前"真实故障切换会影响同靶其它用例"所以 0 覆盖。现在用两组一次性靶（人工 `REPLICAOF` 翻转 / 主节点 `SHUTDOWN`），全程后台持续写，断言的是"哨兵报出新主之后客户端多久恢复"。顺带记下这台靶的两个事实：Redis 5.0.14 的哨兵**不接受** `SENTINEL FAILOVER`（redis-cli 直发同样报 arity 错误，故改用人手翻转复制关系），而 Windows 版 redis-server 在系统提交内存吃紧时会因 3KB 分配失败整个进程自杀（`Out Of Memory allocating 3267 bytes`）——所以演练逐组串行、跑完即拆、只跑一个 TFM。

- **分片订阅补齐（SSUBSCRIBE / SUNSUBSCRIBE）**：此前分片 Pub/Sub 只有发布侧——`SPublish` 发出去的消息在客户端无处可收。新增 `ShardSubscribe(channel, onMessage)`：按频道名（含 hashtag 规则）算槽、在该槽所属**主节点**上建立常驻订阅连接，接收循环识别 `smessage` 后交给与 `message` 同一个回调。**一个订阅连接只服务一个分片**（Redis 自身的分片语义，不是客户端限制），跨分片需每个分片各建一个订阅者，文档已写明。Redis 7.0+；本机 5.0.14 靶按版本跳过，7.4.9 靶执行。
- **逐主节点预加载 `ScriptLoadAllMasters` / `FunctionLoadAllMasters`（异步同步成对）**：`SCRIPT LOAD` 与 `FUNCTION LOAD` 都是节点本地状态，集群下只 LOAD 一处会让别的节点报 `NOSCRIPT` / `Unknown function`，而 `EvalSha(script…)` 的自动回退只补得上"回 NOSCRIPT 的那一台"。两个 helper 走 `ResolveAllMastersAsync` 扇出，返回各节点一致的 sha1 / 库名，不一致即抛（说明下发途中脚本被改动）。集群用例逐节点断言 `SCRIPT EXISTS` 为真、再用**不带脚本原文**的 EVALSHA 打跨槽键；反向验证：把 helper 退回单节点 LOAD，该用例稳定报"该主节点未缓存脚本"。脚本内容带 GUID，避免共享靶上的历史缓存让断言恒真。
- **AOT 冒烟改为真跑编解码与序列化**：它此前只验"能发布能启动"，且槽位检查自己抄了一份 CRC16——那份副本永远通过，等于没测库里的实现。现在通过 `InternalsVisibleTo` 调库内 `RedisSlot`，断言 12 条真机槽位真值；并在**进程内假 RESP 服务器上真跑 socket**，覆盖 `+` / `:` / `$` / `*` / nil / `-ERR` 六种回复、异步与同步两条读取路径、两面管道保序、错误回复后连接仍可用、默认序列化器的 enum 与 `Nullable<T>`、自定义序列化委托的复杂对象往返。原生产物输出 `AOT OK slots=12 keys=8`，其中 8 正是假服务器收到的键数。
- **槽位真值必须按原始 UTF-8 字节向服务器要（本轮踩到的口径错误）**：`redis-cli ... CLUSTER KEYSLOT 中文键` 会先把参数经控制台代码页转码，得到的是另一串字节的槽位——实测 `141`（错）vs `-x` 传原始 UTF-8 字节的 `3730`（对，且与库内实现一致）。写死真值时用 `printf '%s' 键 | redis-cli -x CLUSTER KEYSLOT`，或直接向客户端要（`ClusterTests` 的活库对账就是后者，多字节键已进列表）。
- **文档口径防漂移**：新增 `DocConsistencyTests`，把 README / 使用文档 / 本版变更说明里的测试数量与册数对账反射发现数（此前 314 / 322 / 346 三套数字并存），并要求写死地址的用例就地标注「靶无关」。两条都做过反向验证：改回旧数字、去掉标注，用例即失败。`minPoolSize=0` 等校验口径同步修正见下。

- **EvalSha 的 NOSCRIPT 重载改为直接发 EVAL**：原来先 `SCRIPT LOAD` 再重试 EVALSHA，但 SCRIPT LOAD 是**节点本地状态**，而我们按空键路由 → 集群下会 LOAD 到持有槽 0 的节点，而回 NOSCRIPT 的是持有该键槽的另一节点，重载恰好在其最有价值的场景里必然失败（新增集群用例做过反向验证：改回旧写法稳定报 `NOSCRIPT`）。EVAL 在应答的那台节点上执行并顺带把脚本写进它的缓存，一次往返、拓扑无关，因此不再需要 LOAD。同步面同改。
- **同步 `HMSet` 与异步统一发 `HSET`**：同步面此前发 `HMSET`（自 Redis 4.0 起废弃，精简发行版会移除），且回复是 `+OK` 而非整数，两面同名不同命令。现在命令字一致，接口/实现注释同步改写；由于活库上两个命令字都能用、行为无差异，改用进程内假服务器记录实际命令词来钉住（`hmset_sends_hset_on_both_surfaces`）。
- **MOVED/ASK 端点解析支持 IPv6**：`ParseEndPoint` 此前用 `Split(':', 2)`，把 `[::1]:7001` 解析成主机 `"["` + 端口解析失败回落 6379——集群节点以 IPv6 上报时重定向会连向不存在的端点；而 `HostAndPort` 又会把 IPv6 输出成带方括号的形式，两边不对称。现直接复用 `RedisEndPoint.Parse`（认方括号、同一套校验），不再各写一遍解析逻辑。
- **连接作用域命令改走独占连接 + 池级 `name=`（破坏性最小、语义修正最大的一条）**：`CLIENT ID/INFO/GETREDIR/GETNAME`、`ACL WHOAMI` 在池化共享连接上只会随机命中某条连接，"本连接"的文档承诺不成立（实测高压下同一客户端 83 万次采样出现 3 个不同 CLIENT ID；两个调用方交替 `CLIENT SETNAME` 时后者的名字直接覆盖前者）。现在：① 这些只读诊断走独占租用；② 新增连接串选项 `name=` / `clientname=`，每条新连接在握手阶段自动 `CLIENT SETNAME`；③ `ClientSetName` 提升为池级（命名当前连接并让此后每条新连接带上名字），`CLIENT LIST` 可验证。想让连接从第一条起就带名字，用 `name=` 最可靠——运行期设置无法追认已建好的连接，文档已写明。
- 顺带把假服务器测试基座从"只数帧"升级为"也记命令词"，因此断连重发的三条用例现在证明的是"同一条 SET 到了两次 / 只有一次 / 读重发的是 GET"，而不是"到达了两帧"。
- 校验口径回调：`minPoolSize=0` 重新放开（语义是"不预热"，旧版本本就接受，拒绝它是我上一轮顺手收紧的错误）；多主机连接串给出指向 `Cluster(...)` / `MasterReplica(...)` 的明确报错，不再含糊地说"不是 key=value 形式"；未知选项继续抛错（拼错配置静默失效比报错危险）。

- **修复同步阻塞命令在回退路径上丢 `blocking`（本轮修复的修复）**：`ExecuteEncodedSync` 走 `ExecuteEncodedFallback` 时把 `blocking` 写死为 `false`，而哨兵/集群拓扑下**同步命令的第一次调用一定走这条回退**（新客户端尚未发现主节点 / 槽位表为空），导致 10.4.0 早先那次"同步阻塞不再被 5s 掐断"的修复在这两种拓扑里等于没生效——`Sync.BLPop` 会被塞进共享多路复用连接，把该连接的读循环扣住整个阻塞时长（`timeout 0` 即永久），同连接上所有其他调用方一起冻结。现在 `blocking` 逐层透传，并新增 `sentinel_sync_blocking_command_does_not_occupy_shared_connection` 断言阻塞期间的共享连接数为 0（反向验证：把修复摘掉后该用例稳定报 `Expected 0, Actual 1`）。
- **`WAIT` 改为独占连接 + 写标记**：此前它被标成读、走共享连接。`WAIT` 是连接作用域命令——它会扣住回复直到副本确认，放在共享连接上会冻住同连接的其他调用方；且它等待的是**该连接**此前的写入，池化下返回的计数没有意义；标成读还会在主从拓扑落到副本（副本上恒为 0）。异步同步两面同时修正，并在 XML 注释里写明"池化下通常返回 0"。
- **`XREADGROUP` 标记为写命令**：它会在服务器侧推进消费者组的 PEL，Redis 把它记为 `write`；此前两面都标成读，主从/集群下会被路由到副本并报 `READONLY`，带 `BLOCK` 时还会阻塞在副本上。
- **测试靶收敛**：`SyncTests` / `DisposalTests` / `IdleEvictionTests` / `SentinelTests` / `KeyAdminTests` 此前硬编码 `127.0.0.1:6379`，而跳过判断读的是 `QUICKREDIS_TEST_CONNECTION`——把测试指向别的服务器时，一部分用例其实仍在打本机，版本门控与被测服务器脱钩。现统一经新增的 `RedisTestServer.With(overrides)` 派生；`MultiplexTests` 里同名的死常量删除。仅构造客户端、不发任何请求的参数校验用例保留字面地址（它们与靶无关）。
- **哨兵/主从用例改按异步复制契约断言**：`Sentinel`/`MasterReplica` 拓扑下读会轮询到副本，而 Redis 复制是异步的——原先写完后立即断言客户端读到值，会间歇性失败（实测复现过一次 `Expected "from-sentinel", Actual ""`）。现拆成两种口径：主库直连做即时断言，副本可见性用新增的 `RedisTestServer.EventuallyReadAsync/EventuallyReadSync` 做最终一致断言。两轮全量连续跑均 0 失败。
- **不再在共享靶上制造全局副作用**：去掉 `SCRIPT FLUSH`（它会清掉整台服务器的脚本缓存，并与并行运行的 `ScriptingTests` 互相打断）改为用"从未加载过的 sha 必为 false"覆盖同一断言面；`FUNCTION DUMP → RESTORE` 的往返移除（DUMP 导出的是整台服务器所有函数库，APPEND 会因别人的库存在而报错、REPLACE 会覆盖别人的库），保留 DUMP 只读断言 + 按源码重载这条等价恢复路径，并在注释里写明 RESTORE 需要自管空服务器；`SLOWLOG RESET` 后不再断言长度为 0（并行的 1MB 大 value / KEYS 用例随时会写入新的慢查询条目），`LATENCY RESET` 不再断言返回 0（取决于靶上此前有无事件）。
- **修掉测试自身的数据泄漏与恒真断言**：`MultiplexTests` 曾写入 1280 个键只删 1 个，且前缀含每次运行的 GUID，导致后续任何运行都无法清理——现全量删除并断言清干净；`ClusterTests` 的"单节点 SCAN ≤ 扇出结果"是恒真式，改为严格小于（否则扇出根本没被验证）；"随机槽必为空"改为断言指定键不在结果里（共享靶上随机槽很可能有别人的键）；`StreamTests` 的 `XLen <= 3` 恒真式改为按观测长度推导精确裁剪数。
- **测试目标推导与清理补全**：`COPY 跨库`用例此前用字符串替换 `defaultDatabase=12`，任何不含该片面量靶配置都会让"写入目标库"与"读回库"分叉，现改为从解析出的端点推导邻库号，并把副本清理放进 `finally`；哨兵用例的门控从"哨兵可用"收紧为"副本也在"（否则 `ReplicaPools.Count >= 1` 是硬失败）。
- **内网地址出包**：`docs/quickredis-usage.md` 里原先写死了一台内网测试机的私有地址，而该文件是 `PackageReadmeFile`、会被打进发布的 nupkg——现统一换成 `<host>` 占位（本条也不复述该地址：变更记录同样会进公开仓库）。

- **公开成员 XML 注释补全，并摘掉 `CS1591` 屏蔽**：库工程此前用 `<NoWarn>CS1591</NoWarn>` 压掉"缺少 XML 注释"，而 `GenerateDocumentationFile` 是开着的——等于产出的包没有 IntelliSense 文档。现在 794 处缺注释的公开成员全部补齐（两个接口各 ~190、同步实现面 ~170，其余为值类型/联合类型成员、枚举值、构造与隐式转换运算符、释放方法），根 `Directory.Build.props` 不再屏蔽 `CS1591`，改由 `tests/` 与 `benchmarks/` 自己的 props 关闭（测试类不需要文档）。描述按 Redis 命令语义写，带版本门槛（如 `ZDIFF（6.2+）`）与坑位提示（如 `RedisValueInput` 的 span 构造会拷贝、`Keys`/`Scan` 是节点本地）。今后新增公开成员不写注释会直接编译失败。

- **连接串与端点校验（破坏性：非法配置从此报错而非静默接受）**：`RedisEndPoint.Parse` 此前把 `"password=secret"` 解析成主机名 `password=secret`、`port=99999`/`defaultDatabase=-1`/`maxPoolSize=0` 全部照收（后者拖到 `SemaphoreSlim` 构造才抛无上下文异常）、`int.Parse`/`bool.Parse` 抛裸 `FormatException`、未知选项静默跳过（拼错 `receiveTimeout` 等于没配）。现在：主机段为空/含空格逗号`=` 拒绝，端口 1-65535，数据库非负，`minPoolSize ≥ 1` 且 `maxPoolSize ≥ minPoolSize`，超时与 `idleseconds` 非负，数值/布尔解析失败与未知选项抛 `FormatException` 并指名该项；错误只标注来源不回显整串（避免口令进日志）。新增 IPv6 支持：`[::1]:6379`，`HostAndPort` 对方括号形式回显一致。校验由 `Parse` 与 `QuickRedisClient.Create` 两个入口调用（记录类的 `with` 复制不经过构造函数，故不能放进构造体）。
- **写命令断连重发可控**：新增 `RedisOptions.RetryWritesOnDisconnect`（默认 `true`，保持既有韧性）。默认行为是"至少一次"——响应丢失时写命令会被重发，`INCR`/`LPUSH`/整批管道可能二次生效；设为 `false` 后写命令不再自动重发，改抛 `RedisException` 说明该命令可能已生效、由调用方按幂等性决定重试（读命令始终重试）。管道按写处理。三种行为都用新增的**进程内假 Redis 服务器故障注入**验证（对指定序号的命令"收下不回包并断连"）：默认策略下服务器确实收到两次同一写、关掉后只有一次并抛错、关掉策略时读仍然重试。
- **哨兵刷新不再泄漏连接池**：`SENTINEL slaves` 每轮刷新都为副本 `new RedisConnectionPool`，而释放条件又只覆盖"端点变了"的旧池，于是端点未变时旧池（连接 + 清扫定时器）整体无人释放。改为按端点复用（对齐 `ClusterRouter.GetPool` 的做法），释放判定改成按引用比较"本轮没再被用到"，避免把并发刷新刚复用的池关掉。回归用例连做三轮刷新，断言池数量不增长且引用不变。
- **`ZRank` / `ZRankAsync` 改为返回 `long?`（破坏性签名变更）**：成员不存在时此前返回 0（等价于"排第一"），而姊妹方法 `ZRevRank` 早已返回 `null`。现异步同步、两个方向一致：存在给排名，缺失给 `null`（含键不存在）。

- **修复 RESP 长行求值顺序（连接会被整条打死）**：`RespReader` 的 `-`/`*`/`$` 分支写成 `_line.AsSpan(0, await ReadLineAsync(...))`，接收者 `_line` 在实参求值前就绑定了旧数组，而 `ReadLine` 超过 256B 会 `Array.Resize` 换数组 → 按旧数组切新长度抛 `ArgumentOutOfRangeException`，读循环故障、该连接上所有在途命令一起失败。异步与同步共 6 处改为先取长度再切片。真实触发源已复现：RDB 落盘失败后服务器返回的长 `-MISCONF` 文本（本机 Windows 版 5.0.14 伪 fork 失败），当时全量 216 例里 75 例连锁失败。新增 `long_error_reply_keeps_stream_aligned_and_connection_healthy`（400 字符 Lua `error_reply`，异步/同步 + 多路复用交错正常命令）。
- **修复空 hashtag 取槽**：`RedisSlot.GetSlot` 原判据 `close >= 0` 把 `{}` 当成有效标签，`foo{}bar` 按空串取槽（slot 0）；Redis 规则是空标签按整键取槽。改为 `close > 0`，并以服务器 `CLUSTER KEYSLOT` 真值逐键对齐（`foo{}bar` → 14292、`{}` → 15257、`a{b}c{d}` → 3300）。
- **集群模式入口校验 db0**：Redis 集群节点直接拒绝 `SELECT`（实测 `ERR SELECT is not allowed in cluster mode`），带 `defaultDatabase>0` 原来会在握手阶段才失败；现在 `Create` 入口即抛 `ArgumentException` 并说明原因。
- **新增集群测试册与一键靶**：`ClusterTests` 八例（跨槽路由异步+同步、槽位与服务器真值对齐、单种子 MOVED 跟随、空标签键跨种子可读、hashtag 同槽多键命令、CROSSSLOT 报错透传、CLUSTER INFO/NODES、db0 校验），`RedisClusterServer` 探测（`QUICKREDIS_CLUSTER_NODES` 可覆盖，默认本机 7001-7003 三主），`scripts/run-cluster-tests.ps1` 一键起节点/组建集群/跑测试（`-Stop` 关闭）。集群与哨兵路径此前 0 覆盖。
- **修复空闲清扫自旋（P0，10.2.3 起带入已发布版本）**：`SweepIdle` 逐出空闲独占连接时在 `while (_idleExclusive.TryTake(...))` 循环体内对**同一个** `ConcurrentBag` 执行 `Add` 回填未到阈值的连接，而判定用的 `now` 取在循环外是固定值，条件永不翻转 → 回调自旋。实测：`idleseconds=20` 时管道之后第一轮清扫起进程恒定烧满 1 个核；默认 `idleseconds=300` 下每轮 tick 还会再叠一个自旋线程（`Timer` 允许回调并发），直到某轮 `now` 跨过阈值把该连接逐出才集体退出，即每次突发后约 5–6 分钟的单核（或多核）空转。改为先把存活连接收集到临时列表、抽干结束后统一回填，`dead` 的释放仍在循环外。新增 `sweep_returns_after_keeping_young_exclusive_connection` 覆盖此前漏掉的「清扫时连接尚年轻」一侧，判据用新增的池诊断计数 `SweepPassCount`（回调完整跑完的轮次）而不是会在 0/1 之间抖动的连接数。
- **`QuickRedisClient` 实现 `IDisposable`**（与既有 `DisposeAsync` 幂等互斥，先调哪个就按哪条路径释放）。动机在容器侧：只调同步 `ServiceProvider.Dispose()` 的框架（Furion 的 `App.DisposeUnmanagedObjects`）遇到仅实现 `IAsyncDisposable` 的单例直接抛 `'QuickRedis.QuickRedisClient' type only implements IAsyncDisposable. Use DisposeAsync to dispose the container.`，并且连接池不会关闭。`IRedisClient` 的**释放契约**不变（接口本身不新增 `IDisposable`），只实现 `IAsyncDisposable` 的自定义替身照常工作，同步释放是实现类的可选项；接口因序列化另有变更，见下条。
- 内部释放链补同步通道：`ITopologyRouter` 与四种路由器、`RedisConnectionPool` 新增 `DisposeSync()`，复用既有 `RedisConnection.DisposeSync()`——socket 关闭是同步的，读写循环随流断开自行退出并 FailAll，不阻塞等待。
- 新增 `DisposalTests` 六例（双契约、同步/异步释放均关闭共享与独占连接、两个方向重复释放幂等、释放后命令报 `ObjectDisposedException`）。DI 实测口径：工厂 / keyed / 按具体类型注册在同步 `Dispose()` 下不再抛异常且连接池真被关闭；`AddSingleton<IRedisClient>(实例)` 仍不由容器负责释放，要继续用工厂注册。
- **泛型序列化便利方法铺满高频命令**：`RedisSerializationExtensions` 在原有 `Get/Set/HGet/HSet`（异步 `*Async`、同步同名）之外补 `SetNx` / `SetEx` / `GetSet` / `GetDel` / `MGet` / `MSet` / `MSetNx` / `GetOrSet` 与 Hash 侧 `HSetNx` / `HMGet` / `HGetAll` / `HMSet`，同步异步成对共 24 个，全部复用 `RedisOptions.Serialize` / `Deserialize` 委托，键或字段缺失返回 `default(T)`。`GetOrSet` 是缓存旁路，非原子。
- **接口变更（对自定义替身是破坏性的）**：`IRedisClient` 与 `ISyncRedisClient` 现在都继承 `IRedisSerializationProvider`，泛型扩展因此去掉运行时 `is` 判断与 `InvalidOperationException` 兜底。代价是自己实现这两个接口的测试替身必须补上 `Serialize` / `Deserialize` 两个属性（可直接用默认序列化器）；`QuickRedisClient` 的使用方无感。
- **`Ttl` / `TtlAsync` 单位修正（破坏性行为变更）**：这两个方法此前发的是 `PTTL`，返回毫秒却叫 TTL，与 Redis 语义差 1000 倍（写 `EXPIRE` 条件用例时被断言暴露）。现改为发 `TTL`（秒），并新增 `PTtl` / `PTtlAsync` 提供毫秒口径。原先按毫秒读 `Ttl` 返回值的调用方需改用 `PTtl`。
- **同步阻塞命令不再被 5s 掐断**：`TcpClient.ReceiveTimeout`（默认 5000ms）只作用于同步读，`Sync.BLPop(keys, 30)` 这类合法长阻塞会在 5.0s 抛 `IOException`（实测；异步对照 30.1s 正常）。`SendResultSync` 增加 `blocking` 通路，独占连接期间临时放开 socket 超时、读完恢复；`BLPOP/BRPOP/XREAD BLOCK/BLMOVE/BZPOPMIN/BZPOPMAX/BLMPOP` 均走该通路。
- **默认序列化器补 enum 与 `Nullable<T>`**：此前 `DayOfWeek` 与 `int?` 都直接抛 `NotSupportedException`（`Type.IsPrimitive` 不含枚举，`Nullable<T>` 也不是基元类型），最常见的两种值类型不可用。现枚举按其**底层整数**编解码（`IConvertible` + `Enum.ToObject`，仍零反射零依赖，trim/AOT 分析器 0 警告），`Nullable<T>` 拆到底层类型；`long` 底层、负值与 `[Flags]` 组合均已覆盖。
- **泛型读写的空载荷语义（行为变更）**：Redis 的 `SET` 无法区分 nil 与空 bulk（`SET k ""` 存的就是空 bulk），故约定**空载荷视作缺失**——`SetAsync<string?>(k, null)` 之后 `GetAsync<string>(k)` 返回 `null` 而不是 `""`。代价是写入的空调和读回是 null；需要严格区分空串与缺失的调用方请走非泛型字节级 API 或自配委托。
- **命令面补齐（异步与同步成对，约 120 个新方法）**：
  - 逃生口：`IRedisClient` 补 `ExecuteAsync` / `ExecuteInputsAsync`（此前原始直通只在同步面，`ExecuteAsync` 是私有的，持接口者跑不了未封装命令）；`ISyncRedisClient` 补 `Acquire`。
  - 脚本/函数：`EvalSha` 带脚本原文的重写在 `NOSCRIPT` 时自动 `SCRIPT LOAD` 重试一次；`FUNCTION LOAD/DELETE/LIST/DUMP/RESTORE/FLUSH/STATS`、`FCALL/FCALL_RO`、`SCRIPT KILL`、带 ct 的 `ScriptExists`。
  - 排序集：`ZAddFlags`（NX/XX/GT/LT/CH/INCR）与 `ZAddIncr`、`ZDiff/ZUnion/ZInter`、`ZDiffStore`、`ZRangeStore`、`ZRangeByLex/ZRevRangeByLex/ZLexCount/ZRemRangeByLex`、`BZPopMin/BZPopMax/BZMPOP`。
  - 流：`StreamTrimOptions`（MAXLEN/MINID/~/LIMIT）+ `XAdd` 裁剪与 NOMKSTREAM、`XPending` 摘要与明细、`XClaim`、`XAutoClaim`、`XInfo Stream/Groups/Consumers`、`XGroup SetId/CreateConsumer/DelConsumer/Destroy`、`XSetId`——消费者组的运维与恢复能力此前完全缺失。
  - 列表/集合：`LPop/RPop/SPop` 带 count、`LPosCount`（与单值 `LPos` 分开命名以避免重载歧义）、`BLMove`、`LMPop/BLMPop/ZMPop`。
  - Geo/BITFIELD：`GeoSearchOptions`/`GeoSearchResult`/`BitFieldOperation`、`GeoSearch` 三种形状 + `GeoSearchStore`、`GeoRadius/GeoRadiusByMember/GeoRadiusStore`、`GEOADD` 的 NX/XX/CH、`BitField/BitFieldRo`、`BITCOUNT/BITPOS` 的 BIT|BYTE 单位。地理回复元素顺序实测固定为 成员→距离→geohash→坐标（与请求 `WITH*` 顺序无关）。
  - 键/过期：`ExpireCondition`（NX/XX/GT/LT）+ 四个过期命令的条件重载、`SetOptions`（XX/EXAT/PXAT/KEEPTTL）、`SetGet`、`GetEx` 的 EXAT/PXAT、`Copy` 带 DB、`Object Encoding/IdleTime/RefCount/Freq`、`Memory Usage/Doctor/Stats`、`Sort` 与 `SortStore` 拆开（`SORT … STORE` 返回计数而非数组，混在一个返回类型里会丢结果）、`SortRo`、`Lcs`/`LcsIdx`、`Wait`、`FlushAll`、`SwapDb`。
  - 集群与分片：`ScanKeys`/`ScanKeysAsync`（IAsyncEnumerable）按主节点扇出——既有 `ScanAsync` 是节点本地命令，集群下只能看到一个节点的键；`CLUSTER SLOTS/SHARDS/KEYSLOT/COUNTKEYSINSLOT/GETKEYSINSLOT/REPLICAS/MYID`，其中 COUNT/GET 走新增的按槽路由通路（节点本地命令按空键路由会随机落点、只返回该节点份额）；`SPublish`、`PUBSUB SHARDCHANNELS/SHARDNUMSUB/NUMPAT`。`SSUBSCRIBE` 需要按槽分布的常驻订阅连接，属订阅者改造，本轮未做。
  - 管理面：`SLOWLOG GET/LEN/RESET`、`ACL WHOAMI/LIST/GETUSER/CAT`、`CLIENT LIST/ID/INFO/GETREDIR/UNBLOCK`、`COMMAND COUNT/INFO`、`LATENCY LATEST/HISTORY/RESET`。
- **测试册新增 10 册**：ClusterTests、ScriptingTests、SortedSetTests、StreamTests、ListSetTests、GeoBitFieldTests、KeyAdminTests、AdminTests、DisconnectRetryTests，加上既有各册共 454 例；本机 Windows 5.0.14 与 LAN 7.4.9 双靶验证，高版本命令按服务器版本动态跳过（本机 340 过 / 114 跳，7.4.9 全 225 过，哨兵演练册 2 例只在 -Drill 一次性靶上跑）。新增 `DocConsistencyTests` 把 README / 使用文档 / 本版变更说明里的测试数量与反射发现数对账（此前 314 / 322 / 346 三套数字并存），并要求写死地址的用例就地标注「靶无关」——否则 QUICKREDIS_TEST_CONNECTION 指到别处时跳过判断与被测服务器会分叉。
- **哨兵与主从路径补覆盖**：此前 0 测试。新增 `SentinelTests`（主节点发现、写入落到真主——用直连同库核对、副本被发现、同步面走通、缺 masterName/哨兵节点时构造期报错）与 `MasterReplicaTests`（写落主池、读轮询到副本池——副本上可见复制后的值、无副本时读回退主池、多键命令）；`MasterReplicaRouter` / `SentinelRouter` 增加只读诊断访问器 `PrimaryPool` / `ReplicaPools` 作为读路由证据，不在热路径加计数器。一键靶脚本 `scripts/run-sentinel-tests.ps1`（起副本 6380 + 哨兵 26379，`-Stop` 只关自己拉起的节点）与 `scripts/run-cluster-tests.ps1`（起三主集群 7001-7003）。真实故障切换演练需关停主节点、会影响同靶其它用例，未纳入常规册，已写进"已知限制"。

## 10.3.1

- 删除连接池空闲清扫误留的 `Console.Error.WriteLine` 调试输出；清扫与连接复用逻辑不变。

## 10.3.0

- **可配置序列化（扩展点，不内置序列化库）**：`RedisOptions` 新增 `Serialize` / `Deserialize` 字节级委托（FreeRedis 风格，带 `Type`），`QuickRedisClient` 实现 `IRedisSerializationProvider` 并暴露同名只读属性。默认序列化器只覆盖无反射基本类型（string / byte[] / 数值 / bool / Guid / 时间），复杂对象未配置时抛带提示的 `NotSupportedException`；核心包仍零反射、零序列化依赖。
- 新增泛型便利扩展方法：异步 `GetAsync<T>` / `SetAsync<T>` / `HGetAsync<T>` / `HSetAsync<T>`（挂在 `IRedisClient`），同步 `Get<T>` / `Set<T>` / `HGet<T>` / `HSet<T>`（挂在 `ISyncRedisClient`）；键/字段不存在返回 `default(T)`，调用方不接触 `byte[]`。自定义客户端实现 `IRedisSerializationProvider` 后同样可用。
- `RedisValue` 新增零副本 `AsMemory`，供自定义反序列化器直接使用；`Create` 对 null 委托给出明确参数异常。新增 SerializationTests 五例（默认基本类型、未配置报错、异步/自定义对象与 Hash、同步面与缺失键）；双 TFM 全绿，Native AOT 冒烟通过。

## 10.2.4

- 审查遗留 P3 处理：`Execute` / `ExecuteInputs` 逃逸舱新增带取消令牌的重载（params 必须为尾参，ct 位于其前）；`PendingCommand` 池化加软上限 1024（峰值驻留有界，越界走 GC）；删除无调用方的 `RespWriter.EncodeBytes` 死代码。

## 10.2.3

- **同步命令接口 ISyncRedisClient**（单入口直接挂类上）：`client.Get(...)` / `client.HSet(...)` 同步方法与 `GetAsync` 等异步方法并存于同一入口，`client.Sync` 为类型化视图（`=> this`）；共用连接池与拓扑；**真同步 I/O 而非 sync-over-async**——独占连接直接 socket 读写，零 Task/状态机/线程池跳转。partial 文件 `Commands.Sync.cs` 承载同步体。~150 方法全量镜像命令组（String/Hash/Key/List/Set/SortedSet/Bitmap/HLL/Geo/Stream/Script/Server/Publish）+ 同步管道 + 同步事务（WATCH/EXEC/DISCARD，未 Exec 即 Dispose 自动 DISCARD）+ 阻塞命令同步化（BLPOP/BRPOP/XREAD BLOCK 同步阻塞）+ 逃逸舱 `Execute` / `ExecuteInputs`；订阅需常驻接收循环，不在同步面。实测：SyncGet 49.97µs/**128B**（延迟与 NewLife 同步打平、分配反超——全场最低同步 GET 分配；SE sync-over-async 75.4µs）、SyncPipeline100 118.9µs/13.4KB。新增 SyncTests 七用例（各命令组往返、管道有序、事务 WATCH 中止/自动 DISCARD、BLPOP 阻塞、并发配对）。
- **空闲连接逐出（内存占用治理）**：新增 `idleseconds` 配置（默认 300，0 关闭）。突发期撑起的连接在超过该时长无使用后由池内定时清扫逐出（共享逐出到 `minPoolSize` 下限，独占空闲全逐出——突发资源重连成本低），回收 socket 句柄与每连接缓冲（读 4KB + 写缓冲 ≤16KB）。`Pick` 预留即 Touch，刚被选中的连接不会被误逐；清扫周期为阈值的 1/5（1s–60s）。突发型应用保持默认即可，常驻高吞吐应用可设 0 关闭以免重连抖动。新增 IdleEvictionTests（逐出到下限、独占逐出、关闭开关三用例）与池诊断计数（SharedConnectionCount / IdleExclusiveCount）。

## 10.2.2

- **写路径重构（对标 SE.Redis）**：多路复用热路径的命令不再各自产生 `byte[]`——`RespWriter` 新增 `Measure` / `EncodeInto` 家族，命令在入队锁内直接编码进连接的共享写缓冲（16KB 池化累积缓冲），缓冲段落化后一次写出、写完归还池；写循环不再做合并拷贝。`PendingCommand` 池化复用（代际号守卫，迟到的取消回调不会毒化新租约；取消完成的实例不入池）。
- 修复入队/冲刷竞态：写循环判空前必须先冲刷累积缓冲（原顺序会把刚入队、信号已消费的命令永久滞留在 accum 中，表现为并发挂死）；`EncodeBatch` 曾在编辑冲突期间产出 NUL 字节内容（长度正确、内容为零），已重写为直接下标写入并新增 `resp_encoder_produces_exact_protocol_bytes` 确定性字节级测试。

- 写入命令的值参数由 `string` 升级为 `RedisValueInput` 联合类型（参考 SharpRedis `SharpValue`）：`SetAsync` / `AppendAsync` / `GetSetAsync` / `MSetAsync` / `HSetAsync` / `HMSetAsync` / `SetRangeAsync` / `SetExAsync` / `MSetNxAsync` / `HSetNxAsync` / `RestoreAsync` / `HSet` 现可直接接收 `string`、`byte[]`、`ReadOnlyMemory<char>`、`ReadOnlyMemory<byte>`、`Span` / `ArraySegment`，二进制值无需中转字符串。
- 管道改走独占连接"一次写出、顺序直读 N 条"（与事务/阻塞命令同通道）：消除逐命令 PendingCommand 分配、取消注册与读循环内联续体乒乓；`RedisConnection.SendPipelineResultsAsync(byte[] batch, int count)` 新重载承载。100 条 GET 管道 net11.0 实测 145.4µs/22.3KB → 120.3µs/9.0KB（-17%/-60%），反超 NewLife（124.7µs/20.9KB）与 SharpRedis（146.5µs/14.9KB）。并发管道各自租独占连接（上限受 MaxPoolSize 约束）；EOS 换连接重试、取消/解析异常丢弃连接，语义与阻塞命令一致。另修复：管道路由由按读改为按写解析——SET 管道在主从拓扑原来可能被路由到只读副本（READONLY 错误）。
- **API 新增**：预编码 EVAL 转正为公开面（原为锁看门狗 internal 快路径）——`EvalAsync(byte[] script, string key, IReadOnlyList<RedisValueInput>?, CancellationToken)` 与同步 `Eval(...)`。脚本字节只编码一次、参数为联合类型（string/byte[]/Memory）、返回 `RedisResult`（标量/表均保真，不走会丢表的 `AsValue()`）；已入 `IRedisClient` 接口，新增标量/表/二进制参数回归测试。
- RESP 编码器重写为两遍式精确编码：第一遍求各参数 UTF-8 字节数与总容量，第二遍一次性写入精确大小的最终缓冲。消除 scratch 池租借、`ToArray` 精确拷贝、容量估算 LINQ 与长文本三遍拷贝（GetByteCount → GetBytes → copy），每条命令只分配一块发送缓冲，调用方签名与所有权语义零改动。net11.0 实测：GET 1406B→1311B、SET 1847B→1751B、PING 56.6→50.1µs、100 条管道 153.7→145.4µs；大 payload（SET 1MB）收益按比例放大。
- **API 变更**：移除泛型序列化相关代码（`Commands.Generic.cs`、`QuickRedisSerializer`、`QuickRedisJsonSerializer`、`Internal/ValueCodec` 与 `RedisValue.As<T>()`）。序列化职责回归调用方：对象先自行转为 `byte[]` / `ReadOnlyMemory<byte>` 再传入，客户端保持"只处理原始字节"的纯粹定位。
- net11.0 启用 `runtime-async=on`（`<Features>` 编译开关，仅 net11.0 条件；net10.0 无编译开关维持现状）。背靠背实测（同机同负载，对照 FreeRedis/NewLife 同轮不变）：GET 72.2µs/3.50KB → 54.7µs/1.41KB（-24%/-60%）、32 并发 GET 609µs/86.6KB → 180µs/36.5KB（-70%/-58%）、100 条管道 272µs → 153.7µs（-44%）。net11.0 测试 64/64 通过（含 IValueTaskSource 重度路径），NativeAOT 冒烟通过。另发现 net11.0 默认编译器 async 的单发分配（3.50KB）反而高于 net10.0（1.86KB）——net11.0 目标务必开启该开关。
- 同步 `HSet` 与异步写入路径统一走 `ExecuteInputs`；修复 `RentSync` / `RentAsync` 空闲池死连接先释放再补建（原来覆盖引用泄漏 socket 到 finalizer）；`AcquireSync` 无限等待统一走 linked CTS，不依赖 `CancellationToken.None.WaitHandle` 的运行时实现细节。
- 基准扩为五方对比：新增 StackExchange.Redis 3.4.35 与 NewLife.Redis 7.0.2026.1024。注意：NewLife 显式管道读需 `FullPipeline=true`（默认只收写，管道内 `Get` 会让 `StopPipeline` 永久等待），基准已设置并注释防坑。
- 全解决方案 0 警告 0 错误，140 例测试双 TFM（net10.0/net11.0）128 过 / 12 个版本门槛跳过 / 0 失败（含同步锁无限等待、等待期取消 2 个新用例）；AOT 冒烟通过。

## 1.2.1

- 同步 `Acquire` / `Dispose` / `HGetAll` / `HSet` 改为独占连接真同步 I/O（同步 RESP 读取、连接/租还/路由），单机与主从缓存就绪时零 `Task.Run`；哨兵/集群需要发现或重定向时保留 `Task.Run + 异步` 安全回退。本机 BDN：同步锁 157µs→110µs（分配 5.07KB→1.48KB）、HSet 70.5µs→50.7µs（2.19KB→424B）、HGetAll 116.3µs→71.3µs。
- 锁重试改为 2ms 起步指数退避 + 25% 抖动（上限 50ms）；8 路竞争一批 430.7ms→143.9ms。Lua 常量脚本预编码、TTL 文本复用，新增同步 `QuickRedisLock.Release`；同步 Dispose 不等待看门狗任务，避免读循环线程与共享连接续期互相等待。
- 新增锁/Hash/批量删除基准与读循环同步调用风险测试；测试扩至 68 个，net10.0/net11.0 双 TFM 与本机 5.0.14、远端 7.4.9 全绿。`DelAsync` 超阈值分块方案经基准验证反而更慢（10k 键 4.75ms→11.58ms、分配 362KB→5.1MB），已撤回，保留单条大 DEL。

## 1.2.0

- 新增分布式锁 API：`Acquire` / `AcquireAsync` 返回 `QuickRedisLock`，支持无限等待、指定等待超时、属主校验释放、看门狗续期、`HandleLostToken` 与 `IsLost`。
- `QuickRedisLock` 同时实现 `IDisposable` / `IAsyncDisposable`，提供 `RefreshAsync` / `ReleaseAsync`，重复释放安全。
- 同步 `Acquire` / `Dispose` 使用独占连接执行 `SET` / `EVAL`，避免调用线程恰好是多路复用读循环时发生自等待。
- `DelAsync` 新增 `IEnumerable<string>` + `CancellationToken` 重载，批量删除可传播取消信号。
- 新增锁互斥、等待释放、自动续期、丢锁通知和参数校验测试；AOT 冒烟同时覆盖同步与异步 `Acquire` 入口。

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
- 测试扩至 60 个：新增常用场景册 `ScenarioTests`（分布式锁互斥/属主释放/过期/续期、事务原子转账与 WATCH CAS 重试、Hash 日常 CRUD+HScan 分页、5000 字段 Hash / 2000 成员 Set / 2000 项 List / 500 键管道批量插入、1MB 二进制大 value 往返、限流计数器）；并借此发现修复了 RESP 读行跨 4KB 缓冲边界的漏判（`\r` 在上一块末尾、`\n` 在本块开头时误报协议错误）。本机 5.0.14 动态跳过 6 个 6.2+/7.0 命令，内网一台 Redis 7.4.9 测试机上 60 个全绿；测试目标可用 `QUICKREDIS_TEST_CONNECTION` 覆盖。修复 README 快速上手示例。
- 新增 `IRedisClient` 接口：覆盖全部命令面（含 `Topology`，继承 `IAsyncDisposable`），`QuickRedisClient` 隐式实现，签名零改动；DI 推荐 `AddSingleton<IRedisClient>(sp => QuickRedisClient.Standalone(cs))`（工厂注册，容器负责 DisposeAsync），文档补"依赖注入与抽象"一节。
- 连接层多路复用：普通命令共享连接——空闲直写，并发积压由写循环合并写（突发感知 + 写前自旋探测），单读循环按序分发；在途命令用 `IValueTaskSource` 承载完成（零 Task/TCS 分配）。事务/订阅/阻塞命令走独占连接。取消不破坏共享连接，服务端错误按命令隔离。
- 管道批量编码 `RespWriter.EncodeBatch`：N 条命令写进同一块缓冲、单次复制（原来每命令一个 byte[]）；RESP 读行改为缓冲内整段扫描 CRLF（原来逐字节）。
- 本机实测：单发 GET 47.2µs / SET 46.5µs（FreeRedis 59.6/57.9µs，SharpRedis 68.1/51.0µs）；32 并发 GET 726µs → 134µs（SharpRedis 121µs，差距 6.1× → 1.1×）；100 条管道 777µs → 143µs、分配 47.4KB → 22.1KB（SharpRedis 147µs / 15.0KB，吞吐已反超）。
- 基准内置 FreeRedis / QuickRedis / SharpRedis 1.0.1 三方对比（Get/Set/32 并发/100 条管道），保留 PING canary 与 EVAL 预编码 A/B；SharpRedis 连接串可用 `SHARPREDIS_BENCH_CONNECTION` 单独覆盖。

## 1.0.0

- 首个版本：单机 / 哨兵 / 集群 / 主从四种拓扑。
- Zero-reflection、span-based RESP2 编解码，库工程开启 AOT/trim 分析器。
- 连接池、MOVED/ASK 重定向、CRC16 槽位映射。
- String / Hash / List / Set / SortedSet / Key / Script / Server / Bitmap / HLL / Geo / Stream / Pipeline 命令集。
- xunit.v3 单测、BenchmarkDotNet 基准（对比 FreeRedis）、Native AOT 冒烟工程与脚本。
