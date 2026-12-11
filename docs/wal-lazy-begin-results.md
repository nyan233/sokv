# 延迟 BEGIN 与组提交调度：实现及 TPC-C 对照

本次针对[低吞吐诊断](tpcc-diagnosis.md)发现的空回滚落盘开销，延迟到首次实际修改时才建立事务 WAL 链，并单独测试单写者跳过组提交等待的调度调整。没有修改事务 Begin 快照、锁冲突策略、重试退避、TPC-C SQL 或持久化屏障。

## 测量结果

2026-12-11 完成 27 个正式样本。成功事务/s 的三轮中位数（括号内为最小值至最大值）：

| 客户端 | 原版 | 仅延迟 BEGIN | 延迟 BEGIN + 单写跳过聚合等待 | 最终版本相对原版 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 183.4（182.4–185.6） | 180.5（154.3–183.5） | 189.0（186.2–192.3） | +3.1% |
| 4 | 231.2（207.4–238.6） | 254.8（251.5–284.2） | 280.3（249.5–287.7） | +21.2% |
| 8 | 238.8（234.4–239.6） | 280.1（267.1–290.0） | 291.6（288.4–297.8） | +22.1% |

最终版本在同轮对照中的吞吐变化：1 客户端为 +3.6%、+1.5%、+3.6%；4 客户端为 +35.2%、+7.9%、+20.6%；8 客户端为 +23.0%、+24.7%、+21.7%。三种并发都三轮同向，但单客户端增幅较小。

仅延迟 BEGIN 的 4／8 客户端中位数已经分别提升 10.2%／17.3%，所有同轮并发对照均有提升；它没有稳定的单客户端吞吐收益。组提交调整在单客户端三轮均优于中间版本，但多客户端的额外收益不一致：4 客户端相对中间版本约 −1.4%、−2.1%、+14.4%，8 客户端约 −0.6%、+6.3%、+9.2%。**不能把最终全部收益归给组提交调度，也不能将其中位数差距当作稳定的独立贡献。** 本次保留两项实现，后者主要用于省去无同伴可聚合时的等待。

延迟与重试也存在取舍。下表是每轮对应指标的三轮中位数；延迟包含整个业务请求的全部尝试、等待与退避：

| 客户端 | p50 ms：旧 → 新 | p95 ms：旧 → 新 | p99 ms：旧 → 新 | 每 100 请求的重试：旧 → 新 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 5.01 → 4.95 | 9.07 → 9.00 | 16.38 → 15.74 | 0 → 0 |
| 4 | 8.95 → 8.29 | 51.80 → 52.52 | 205.85 → 115.92 | 97.23 → 228.11 |
| 8 | 8.86 → 8.89 | 97.78 → 140.91 | 688.80 → 339.76 | 225.02 → 430.63 |

4／8 客户端 p99 分别降低 43.7%／50.7%，但 **8 客户端 p95 增加约 44.1%**：原版三轮范围 72.07–102.36 ms，新版 137.30–146.21 ms，不能忽略这项回退。重试策略未调整；一次失败尝试更快后，请求会更频繁地进入相同的退避循环。成功吞吐增加和 p99 改善不代表每个延迟分位都改善。

按事务类型看，8 客户端 Payment 的 p95 中位数从 382.21 降至 235.86 ms，p99 从 1066.19 降至 455.87 ms；Order-Status 的 p99 则从 7.46 升至 14.18 ms，Stock-Level 从 8.52 升至 10.20 ms。整体分位数不能用各类型的分位数直接相加或平均，完整分类结果保留在原始 JSON。

27 个样本累计 **381,182 次成功事务、1,633 次规定回滚**；意外错误、重试耗尽、读写连接池等待均为 0，每个样本均通过关闭重开后的完整业务校验。三份初始种子副本的逻辑摘要相同，原始种子文件摘要在测试前后未变。源码和三个二进制摘要均与记录一致。

[全部原始结果](../benchmarks/tpcc/results/2026-12-11-wal-optimization) · [samples.csv](../benchmarks/tpcc/results/2026-12-11-wal-optimization/samples.csv) · [summary.json](../benchmarks/tpcc/results/2026-12-11-wal-optimization/summary.json) · [验证记录](../benchmarks/tpcc/results/2026-12-11-wal-optimization/verification.json)。这是三个 sokv 版本的同期对照，没有重跑 SQLite，不能用之前的 SQLite 分数推算当前相对优势。

## 阻塞路径复核

正式对照结束后，使用独立种子副本对最终版本做 8 客户端诊断，预热 5 秒、测量 30 秒，再关闭重开校验。诊断包含额外采样和计时开销，不混入正式性能样本。

与上一轮同规模诊断相比，回滚路径内 `wal.flush` 的累计客户端阻塞从约 **120.79 s 降至 3.78 s**；剩余回滚仍可能包含实际修改，因此保留恢复协议要求的同步。仓库 UPDATE 的平均调用耗时（包含 SQL 自动回滚）从 5.50 ms 降至 0.076 ms。这与空冲突用例的零日志、零同步结果相互印证。

相同退避循环的累计等待从约 87.15 s 增至 195.15 s。新区间约 35.09 秒、8 客户端总时间预算约 280.74 秒，约 69.5% 花在重试退避，成功写事务 Commit 调用占约 22.1%。这里都是各客户端时间之和；profile 中后台 worker 等待任务等正常休眠不计入这个分母。热行冲突、固定快照和同步提交仍限制扩展，不能据此称为 NVMe 或 SQL 引擎的吞吐上限。

诊断也无意外错误，重开校验通过。[诊断 JSON](../benchmarks/tpcc/results/2026-12-11-wal-optimization/diagnostic-c8-run.json) · [回滚阻塞调用栈](../benchmarks/tpcc/results/2026-12-11-wal-optimization/diagnostic-c8-rollback.txt) · [重试等待调用栈](../benchmarks/tpcc/results/2026-12-11-wal-optimization/diagnostic-c8-retryRequest.txt)。

## 实现与恢复边界

- 悲观与乐观事务的 Begin 都只建立 ID、快照和生命周期。Get、GetForUpdate、首次写入前的冲突，以及删除不存在的键，不追加事务 WAL。
- 共同的 `apply` 路径先验证目标版本和操作类型，再在首次写入版本页前追加一次 BEGIN；BEGIN 与 First/Last 的发布由同一个操作级 checkpoint barrier 保护。
- `tx.last == 0` 的提交和回滚直接释放锁、快照和事务状态，不强制 WAL，也不增加提交时钟。已经开始物化版本的事务继续走原有日志、补偿和回滚同步协议。
- Bucket 的结构页仍可作为无事务 ID 的 redo-only 操作先分配；目录版本使用共同的物化路径。原有活动事务保护与孤儿回收保持有效。
- 空事务不再保留旧 WAL 前缀。checkpoint 仍记录 NextTx 和活动状态；跨 checkpoint／换代后的首次写入会先建立新链，再存储带有该事务 ID 的版本。
- 第二项候选使用原子计数记录已建立日志链且尚未结束的写事务。只有计数大于 1 时等待配置的 GroupCommitDelay；计数只影响何时开始 I/O，不影响 LSN 顺序、force 完成条件或错误处理。

磁盘格式不变。Darwin 的 F_NOCACHE／F_FULLFSYNC 和其他平台的持久写入语义保留。

## 正确性验证

新增测试先在原版运行，空提交、空回滚、读、锁定读、删除不存在的键、冲突和取消均因多出事务日志／同步而失败；修改后全部通过。

新增子进程崩溃测试覆盖：空写事务跨 checkpoint 和 WAL 换代后直接崩溃；首次实际修改及创建 Bucket 后提交；已刷出未提交页面后崩溃恢复。重开两次验证数据、Bucket 和事务 ID 下界。现有 ARIES、部分 CLR、乐观事务、Bucket 恢复测试继续通过。

一个旧 Vacuum 测试原先在 Begin 后立即读取 `writer.last` 作为日志起点；现在从首次写入后的事务状态读取 First，并要求它非零，继续验证这段 undo 链不会被回收。

验证命令：

```sh
go test -race -tags research ./... -count=1 -timeout=240s
go -C sql test -race ./... -count=1 -timeout=180s
go -C benchmarks/tpcc test -race ./... -count=1 -timeout=180s
go vet -tags research ./...
go -C sql vet ./...
go -C benchmarks/tpcc vet ./...
```

最终 KV 根包 race suite 36.593 s、directio 1.347 s；SQL 根包 17.611 s，SQL 命令和 GORM 子包通过；TPC-C 适配器 18.501 s。全部在正式测量前完成。

## 空冲突的直接效果

沿用诊断用例：事务 A 锁住一个不存在的键，随后 100 个更年轻事务尝试该键、遇到冲突并关闭；没有任何 Put／Delete。自动维护关闭以隔离同步次数，其余保留默认组提交和持久化设置。

| 指标 | 原版 | 修改后 |
| --- | ---: | ---: |
| 数据修改次数 | 0 | 0 |
| 新增 WAL 记录 | 300 | 0 |
| WAL 同步次数 | 100 | 0 |
| 平均耗时/次 | 4.918 ms | 0.041 ms |

这是用于确认问题路径已消除的短用例，不代表整套 TPC-C 的吞吐提升倍数。[修改前](../benchmarks/tpcc/results/2026-12-11-wal-optimization/empty-conflict-before.json) · [修改后](../benchmarks/tpcc/results/2026-12-11-wal-optimization/empty-conflict-after.json)。

## TPC-C 对照方法

三个独立二进制：`baseline` 为上一轮已有提前行锁改动的版本；`lazy-begin` 只增加延迟 BEGIN 与空事务快速结束；`lazy-adaptive` 再增加组提交调度。中间版本在第二项修改前冻结源码和二进制，防止把两项收益混在一起。

完整单仓库、9 表、599,289 行；1／4／8 客户端，各三轮，每轮预热 10 秒、测量 60 秒，并将请求排空时间计入分母。三个版本交替／轮换顺序，每次从同一份关闭后的种子库复制，随后关闭重开做完整业务校验。固定数据种子、业务生成器和 SQL；不同时运行编译、测试或另一项压测。

机器为 Apple M1 Pro，10 个逻辑 CPU，32 GiB RAM，macOS 27.0.1，Go 1.25.0，`GOMAXPROCS=8`。8 KiB 页、128 MiB CLOCK、默认 I/O worker、QD 请求 256、默认后台维护与严格持久化。诊断 profile 关闭。这是 TPC-C 派生负载，不是认证分数。

```sh
python3 benchmarks/tpcc/run_compare.py \
  --baseline /absolute/path/baseline/tpcc \
  --extra-candidate lazy-begin=/absolute/path/lazy-begin/tpcc \
  --candidate-label lazy-adaptive \
  --seed /absolute/path/seed-sokv \
  --output /absolute/path/new-results \
  --clients 1 4 8 --rounds 3 --warmup 10s --duration 60s
```

输出目录：`/Users/rainstorm/GitRepo/github.com/zbh255/sokv-wal-optimization-results-20261211`。源码快照、二进制、数据库副本和所有原始样本都保留，不自动删除。
