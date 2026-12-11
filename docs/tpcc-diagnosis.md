# TPC-C 低吞吐诊断：提交等待与空回滚

2026-12-11，在 `codex/tpcc-sqlite` 的提前获取行锁版本上采样。主要问题不是 SQL 仍在使用排他表锁：**单客户端大部分时间用于等待提交；多客户端又在冲突后的回滚同步和重试退避上消耗大量时间。** 特别是尚未修改任何数据的悲观事务，目前也会走持久化回滚路径。

本轮只增加压测诊断功能，没有修改引擎、事务语义或恢复协议。上次“热点行影响扩展”的解释并不完整，下面补充实现本身造成的额外开销。

后续已实现延迟 BEGIN 与空事务快速结束，并完成三版本、27 个样本对照；吞吐收益、p95 回退和复核 profile 见[优化实现与结果](wal-lazy-begin-results.md)。本页保留优化前的诊断记录。

## 方法与范围

与[行锁对照](sql-row-lock-results.md)共用完整单仓库种子、128 MiB CLOCK、默认后台维护和持久化设置。分别采集 sokv 的 1／8 客户端及 SQLite 的 1 客户端，每次使用独立种子副本，预热 5 秒、测量 30 秒，之后关闭重开完整校验。三次均无意外错误，读写连接池等待为 0。

`-profile-dir` 开启 CPU、block、mutex、allocs profile，并在压测适配器外记录每种操作的调用数、错误数和累计墙钟耗时。CPU／阻塞采样和操作计时覆盖预热、正式测量及请求排空，不包含打开和关闭；allocs 是进程累计分配采样，也包含打开过程，不能当作 RSS。采样有额外开销，单次诊断的 TPS 不取代三轮正式对照结果。

机器与此前一致：Apple M1 Pro，10 个逻辑 CPU，32 GiB RAM，macOS 27.0.1，Go 1.25.0，`GOMAXPROCS=8`。未修改系统配置，未删除任何数据库文件。

## 单客户端：提交路径占约 73%

在 35.002 秒的采样区间，sokv 完成 5,636 次写事务提交，提交调用累计 **25.475 秒，占 72.8%**，平均 **4.52 ms/次**。期间没有事务冲突。

该耗时包含 WAL 排队、组提交定时等待、WAL 写入和持久化屏障，并不是对 `F_FULLFSYNC` 系统调用本身的独立计时。默认组提交延迟为 200 µs；单客户端依次提交，几乎无法把多笔成功事务合并在一次同步中。

同条件 SQLite 单客户端的诊断采样，写提交平均 4.58 ms，提交占客户端时间 82.6%。这支持“本机当前严格持久化配置下，提交延迟对两者都有显著影响”，不能据此推导固定的设备延迟或跨机器性能上限。

## 多客户端：空回滚也等 WAL

8 客户端覆盖 35.126 秒，客户端总时间预算约 `8 × 35.126 = 281.005` 秒。以下是相互分离的路径，不要与它们的上层累计节点再次相加：

| 路径 | 累计客户端等待／耗时 | 占客户端时间预算约 |
| --- | ---: | ---: |
| 回滚调用内的 `wal.flush` 阻塞 | 120.79 s | 43.0% |
| 压测 `retryRequest` 的退避定时等待 | 87.15 s | 31.0% |
| 成功写事务的 Commit 调用 | 51.50 s | 18.3% |

前两项来自 block profile 的采样估计，第三项来自操作计时。这些是并发客户端的时间之和，不是说 35 秒的运行实际花了 121 秒。block profile 还包含后台 worker 等待任务等正常休眠，不能拿全部 block 总量当业务瓶颈的分母。

代码路径解释了回滚为什么这么重：

1. [engine.go](../engine.go) 的 `BeginWithOptions` 在悲观写事务开始时立即追加 `logBegin`，令 `tx.last != 0`。
2. Payment 先读取仓库记录，再尝试更新仓库金额。单仓库的所有 Payment 都访问同一个主键；锁冲突或 Begin 快照过期可能在首次数据修改前就返回错误。
3. [sql/driver.go](../sql/driver.go) 的 `session.abort` 在返回 SQL 错误前调用底层事务 `Close()`。
4. [transactions.go](../transactions.go) 的 `rollback` 只对只读事务或 `tx.last == 0` 快速返回；只有 BEGIN 的事务仍追加 ABORT、END，并等待 `wal.flush`。
5. 压测拿到错误后，再按指数退避重试整笔事务。

因此，诊断 JSON 中 `update/warehouse` 的 119.68 秒不是纯 UPDATE 计算或行锁等待，它包含 SQL 自动触发的回滚。这一点只能结合调用栈判断，不能只看语句耗时就认定 B-tree 修改慢。8 客户端全区间有 18,750 次冲突；失败重试本身也加入了 WAL 同步等待队列。

## 最小复现

独立用例让事务 A 对一个不存在的键执行 `GetForUpdate`，之后创建 100 个更年轻的事务，同样请求该键并得到 `ErrConflict`，然后关闭事务。整个过程没有任何 Put／Delete。停用自动维护以隔离其他同步，保留默认组提交和持久化设置。

实测：**100 次冲突、0 次数据修改、300 条 WAL 记录、100 次 WAL 同步，总计 491.8 ms，平均 4.92 ms/次**。这直接确认了空回滚仍有落盘等待，无需依赖 TPC-C 的 SQL 或索引复杂度。

用例源码保留为 [empty_conflict_probe.go.txt](../benchmarks/tpcc/results/2026-12-11-diagnosis/empty_conflict_probe.go.txt)，输出见 [empty-conflict.json](../benchmarks/tpcc/results/2026-12-11-diagnosis/empty-conflict.json)。它断言的是当前问题行为；将来修复后应改成验证空回滚不再产生同步。

## 其他成本与优化顺序

本负载的 TPS 是完整业务事务数。一笔正常 New-Order 包括 5–15 条商品明细，对应约 26–66 次 SQL 读写，不包含 Begin／Commit。单客户端采样区间实际执行 236,706 次 SQL 适配器操作，约 6,763 次/秒。它不能与单次 KV Put/Get 的 ops/s 直接比较。

CPU profile 中运行时调度、AIO 系统调用和后台 Vacuum 都有成本；mutex profile 中锁竞争累计约 3.16 秒。它们值得继续优化，但这次证据显示业务客户端首先被持久化与重试等待限制，不能把低 TPS 直接归因于 WAL mutex、页分配锁或者队列深度不足。

优先考虑：

1. **延迟 BEGIN 日志到首次实际修改。** 没有产生持久化修改的失败事务可直接释放锁和快照；有实际修改的事务继续遵循 WAL／UNDO／恢复约束。需要检查全部写入口、checkpoint、事务 ID 恢复和崩溃测试，不能只删除 `rollback` 的 flush。
2. **单独改善有效事务的提交成本和组提交效率。** 观察真正的批量大小和设备同步时间，再调整调度；保留既定持久化保证。
3. 空回滚修正后，重新测量重试策略和单仓库热点的影响，再判断是否需要锁排队或准入协调。固定 Begin 快照仍可能在等待后过期，单纯让所有事务等锁不等于免重试。

本轮是原因诊断，不声称上述优化已经实现或有已测得的提速。

## 证据与复现

[原始报告、重开验证及符号化 profile](../benchmarks/tpcc/results/2026-12-11-diagnosis)；二进制、原始 pprof、源码和数据库副本保留在 `/Users/rainstorm/GitRepo/github.com/zbh255/sokv-tpcc-diagnosis-20261211`。

```sh
CGO_ENABLED=1 go -C benchmarks/tpcc build -o /absolute/path/tpcc ./cmd/tpcc
GOMAXPROCS=8 /absolute/path/tpcc run \
  -backend sokv -dir /absolute/path/fresh-seed-copy \
  -clients 8 -warmup 5s -duration 30s \
  -profile-dir /absolute/path/new-profile-directory
go tool pprof -top -cum /absolute/path/tpcc /absolute/path/new-profile-directory/block.pprof
```

profile 输出目录必须尚不存在，父目录须已存在。诊断选项默认关闭，不改变正式压测配置。新工具通过 `go vet ./...`，三次真实负载均完成重开校验。
