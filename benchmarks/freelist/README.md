# Freelist 对 KV / SQL 的性能影响

测试日期：2026-12-11。比较无序页号栈封装、二进制分块 checkpoint 与旧 JSON freelist checkpoint。实现与兼容性说明见 [freelist 设计](../../docs/freelist.md)。

## 业务吞吐

以下为 5 次整轮结果的中位数。变化率为“新版中位数 / 基线中位数 − 1”；最后一列是每一组相邻 A/B 的变化范围，因此不必与中位数之比相同。各场景的全部原始样本均保留。

| 接口 | 场景 | 基线 ops/s | 新版 ops/s | 变化 | 5 组配对变化范围 |
| --- | --- | ---: | ---: | ---: | ---: |
| KV | 点读 | 2,108,071 | 2,103,282 | −0.23% | −1.08% ～ +0.28% |
| KV | 512B 插入 | 15,088 | 15,003 | −0.56% | −4.67% ～ +5.75% |
| KV | 8KiB 插入 / 复用 | 13,220 | 13,474 | +1.92% | −1.68% ～ +6.58% |
| KV | 75% 读 / 25% 更新 | 21,890 | 21,961 | +0.32% | −4.81% ～ +1.75% |
| KV | 混合读写 + checkpoint | 20,651 | 20,941 | +1.40% | −3.23% ～ +9.61% |
| SQL | 点读 | 376,231 | 377,954 | +0.46% | −2.08% ～ +1.44% |
| SQL | 512B 插入 | 14,325 | 14,653 | +2.29% | +0.75% ～ +7.01% |
| SQL | 8KiB 插入 / 复用 | 13,205 | 13,296 | +0.69% | +0.04% ～ +3.24% |
| SQL | 75% 读 / 25% 更新 | 20,184 | 18,614 | **−7.78%** | −13.59% ～ −1.85% |
| SQL | 混合读写 + checkpoint | 18,817 | 19,327 | +2.71% | −4.12% ～ +20.37% |

KV 大部分吞吐变化位于几%的范围内，配对方向也不一致，不能认定有明显吞吐提升。SQL 插入测到小幅改善，但短混合读写的 5 组样本全部下降，不能将这次改动概括为“SQL 全面提速”。下文单列更长运行的复核。

业务尾延迟也不是全面改善：普通 KV 混合读写事务 P99 从 10.28ms 到 11.14ms（+8.32%，5 组均增加）；8KiB KV 复用插入的 P99 从 13.03ms 到 13.96ms（+7.12%，配对方向不一致）。完整延迟列见 CSV / JSON。

## SQL 混合读写加长复核

针对短测试中连续 5 组下降，再用相同二进制、种子、并发和操作比例，把每个样本的事务数由 4,096 增加到 16,384，另做 5 组交替配对。该复核在全部主测试结束后顺序运行，没有与其他压测竞争。

| 配对 | 基线 ops/s | 新版 ops/s | 变化 |
| --- | ---: | ---: | ---: |
| 1 | 22,592 | 23,817 | +5.42% |
| 2 | 22,276 | 21,738 | −2.41% |
| 3 | 23,255 | 24,111 | +3.68% |
| 4 | 22,317 | 23,281 | +4.32% |
| 5 | 22,172 | 22,561 | +1.75% |
| 中位数 | 22,317 | 23,281 | +4.32% |

加长测试没有重复短测试的持续下降，4 组提高、1 组下降。因此目前只能报告**短 SQL 混合场景 −7.78%、加长场景 +4.32%，结果对运行阶段 / 工作量敏感**；没有证据把 −7.78% 外推成稳定长期退化，也不能抹去短场景中测到的退化。此次只测量，没有定位这种差异的具体原因或修改生产代码。加长样本同样全部通过校验，数据文件没有增长。

加长测试的 [CSV](sql-mixed-long/impact-samples.csv)、[原始 JSON](sql-mixed-long/impact-raw.json)、[汇总](sql-mixed-long/impact-summary.json) 单独保存，未混入上面的主测试中位数。复现命令：

```sh
python3 benchmarks/freelist/run_impact.py --root "$ARTIFACT_ROOT" --stage run --rounds 5 --layer sql --case mixed --transactions 16384 --label long
python3 benchmarks/freelist/analyze_impact.py --root "$ARTIFACT_ROOT" --out benchmarks/freelist/sql-mixed-long --rounds 5 --layer sql --case mixed --transactions 16384 --label long
```

## Checkpoint 与正常重开

空闲页约 12.8 万时，持久化维护的收益比日常吞吐更明确：

| 指标 | KV 基线 → 新版 | 变化 | SQL 基线 → 新版 | 变化 |
| --- | ---: | ---: | ---: | ---: |
| 无并发 checkpoint | 14.05 → 10.07ms | −28.33% | 14.98 → 10.89ms | −27.31% |
| 混合读写时 checkpoint | 17.07 → 13.06ms | −23.49% | 19.03 → 14.99ms | −21.22% |
| 混合 + checkpoint 事务 P99 | 22.06 → 18.99ms | −13.95% | 23.99 → 20.07ms | −16.36% |
| 空闲库 Vacuum | 30.31 → 28.02ms | −7.53% | 176.22 → 171.19ms | −2.85% |
| 空闲库 Close | 25.51 → 21.50ms | −15.71% | 25.97 → 22.37ms | −13.88% |
| 空闲库正常 Reopen | 173.19 → 147.10ms | −15.06% | 292.86 → 261.72ms | −10.63% |

checkpoint 先在每轮内取 12 次或 16 次调用的中位数，再在 5 轮间取中位数；Reopen / Close / Vacuum 各每轮一次。两种接口的 checkpoint、混合 + checkpoint P99、正常重开，在全部 5 组配对中都降低。空闲 KV Close 和 SQL Vacuum 的配对方向存在波动，不应对所有维护操作作同等强度的判断。

空闲库 Vacuum 轮换后，活动 WAL 保留大小从 KV 332KiB / SQL 336KiB 降至两者均 208KiB，分别减少 37.35% / 38.10%。这是该快照的压缩、对齐后保留大小，不能当成所有写入负载的 WAL 写放大降低比例。

全部 120 个主测试样本通过业务记录数和重开校验；数据文件均保持种子长度，确认插入使用了原有空闲空间。此次热路径此前已经是无序栈，收益主要来自 freelist 持久化与加载；编码微基准的十余倍差异没有变成同等倍数的业务吞吐提升。

## 基线与环境

- Apple M1 Pro，10 核 CPU，32GiB RAM，macOS / APFS，Go 1.25.0 darwin/arm64；`GOMAXPROCS=8 GOGC=100`。
- 从 `codex/persistent-freelist` 工作树冻结两个源码快照。基线只撤销 freelist 改动，保留相同的 Buffer Pool、SQL、索引、I/O 实现；不是直接拿旧 main 与当前完整工作树相比。
- 基线来源提交 `05d6ff9af49f451d232fb5cb298ce38108964366`。从该提交恢复 `blink.go`、`engine.go`、`restart.go`、`vacuum.go`、`wal.go`，再保留 `engine.go` 的 `instance.bufferPoolManager` 命名与 `pinHits` 统计改动；基线不包含新增的 `freelist.go`。其余生产文件和压测代码逐文件 SHA256 相同。
- 每个文件 1,000 个 KV Bucket，或 1,000 张 SQL 表；SQL 每表有整数主键、一个 `tag` 二级索引。SQL 通过 `database/sql` 和预编译语句访问，不经过 GORM。
- Buffer Pool 131,072 × 8KiB = 1GiB；KV 用 S3-FIFO，SQL 用 CLOCK。8 个业务 goroutine，I/O workers=4、每队列 QD=256、group commit delay=200µs。
- 使用本机 Darwin 的直接／无缓存 I/O 路径和设备缓存同步保证，未关闭持久化。自动 Vacuum 关闭，周期 checkpoint 延长至 1 小时，WAL 大小阈值设为 1EiB；脏页清理仍工作。维护负载由测试显式、定量触发。

## 数据与方法

每个 Bucket / 表保留 16 条 512B 记录，另插入 64 条 8KiB 记录后删除，执行 Vacuum，形成真实空闲页。KV 数据文件为 1,076,338,688 字节、128,013 个空闲页；SQL 为 1,099,415,552 字节、128,258 个空闲页。这里约 1GiB 的文件主要是空洞，活跃数据只有约 8MiB，并非 1GiB 活跃数据的随机冷读压测。

先使用旧版创建种子，再复制种子让新版转换 checkpoint。转换前后 `.data` 的 SHA256、文件长度、空闲页数量相同。每个样本从各自的规范种子创建独立 APFS clone，不共享可写文件，也不继承上一轮写入。转换不计入稳态吞吐结果。

共 5 轮，每轮每个场景运行一对 baseline/current；相邻轮调换先后和场景顺序。所有被测进程顺序执行。每次先读取全部活跃记录预热，再执行一次 Go GC，然后开始计时；SQL prepare、预热、最终校验、Close 和 Reopen 不计入业务吞吐。按整轮取中位数，保留每个配对差值，避免将一轮中的大量请求误当成独立实验样本。

| 场景 | 每事务操作 | 事务数 / 样本 | 说明 |
| --- | --- | ---: | --- |
| read | 16 次主键点读 | KV 262,144；SQL 32,768 | 只读事务 |
| write | 16 次 512B 新记录插入 | 4,096 | 包含持久提交；SQL 同时维护二级索引 |
| reuse | 16 次 8KiB 新记录插入 | 1,024 | 强制大量领取空闲整页，验证高水位不增长 |
| mixed | 12 次点读 + 4 次更新 | 4,096 | 75% 读、25% 写，更新 payload，索引字段不变 |
| mixed-checkpoint | 同 mixed | 4,096 | 每完成 256 个事务触发一次 checkpoint，共 16 次 |
| maintenance | 12 次 checkpoint，随后一次 Vacuum | — | 无并发业务；种子已经 Vacuum，此处不代表大批删除回收耗时 |

每个 worker 独占 125 个 Bucket / 表，循环访问，不制造同键冲突或重试。每次事务含 16 个操作，表中的 ops/s 是**行操作数 / 秒**，不是事务数 / 秒；事务吞吐等于 ops/s ÷ 16。P99 是包含提交的事务延迟。`mixed-checkpoint` 的总耗时包括等待全部 checkpoint 完成，checkpoint 计时含取得维护屏障的等待。

## 原始记录与复现

- [逐样本 CSV](impact-samples.csv)、[完整 JSON](impact-raw.json)、[汇总 JSON](impact-summary.json)：吞吐、P50/P99、checkpoint、Vacuum、Close、Reopen、GC、空闲页与 WAL 统计。
- [源码与二进制 SHA256](impact-manifest.json)：确认 A/B 只隔离 freelist 变化。
- [Go 压测程序](../../sql/cmd/freelist-bench/main.go)、[执行脚本](run_impact.py)、[汇总及校验脚本](analyze_impact.py)。

本机冻结源码、二进制、数据库和每次 stdout/stderr 的保存目录记录在 [impact-location.txt](impact-location.txt)。没有删除这些文件，没有修改或提交到 main。

从已保存的源码快照重建时，将 `baseline-source/`、`current-source/`、`source-manifest.json` 复制到一个新的结果目录，将 `ARTIFACT_ROOT` 设为该目录的绝对路径。在 `baseline-source/sql`、`current-source/sql` 分别执行 `go build -o "$ARTIFACT_ROOT/baseline" ./cmd/freelist-bench` 和 `go build -o "$ARTIFACT_ROOT/current" ./cmd/freelist-bench`。两个二进制准备好后，在工作树运行：

```sh
python3 benchmarks/freelist/run_impact.py --root "$ARTIFACT_ROOT" --stage seed
python3 benchmarks/freelist/run_impact.py --root "$ARTIFACT_ROOT" --stage run --rounds 5
python3 benchmarks/freelist/analyze_impact.py --root "$ARTIFACT_ROOT" --out benchmarks/freelist --rounds 5
```

执行脚本依赖 macOS APFS 的 `cp -c`。在其他平台重测应换成该平台的独立复制方式，并重新记录结果；这里没有测试 Linux io_uring / NVMe 饱和吞吐。

汇总程序校验每个样本的配置、初始空闲页数、checkpoint 次数、Close/Reopen 后的空闲页数，以及文件长度不增长。Go 程序检查每张表 / Bucket 的最终记录数，读取校验值长度，干净重开后再读一条记录。这里验证正常重开，不对异常恢复耗时作结论；崩溃恢复正确性由独立测试覆盖。

本轮共 130 个正式样本完成；`go vet ./cmd/freelist-bench`、Python 脚本语法检查和 `git diff --check` 通过。没有为了验证压测工具而重复整套生产单测；freelist 的全量 race / 恢复测试结果见设计文档。
