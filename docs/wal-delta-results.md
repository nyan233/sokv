# 增量 WAL 与恢复协议实测

日期：2026-12-03。基线是上一轮并行 WAL 实现 `2dc2188c7e74c35f6ba240ec04d00bfd6b246757`，实现分支为 `codex/delta-wal`。本轮在相同事务、持久提交和 8 KiB 页配置下比较完整页 WAL 与增量 WAL，没有把上一轮并行构建的收益重复计算进来。格式升级为 **v06，不兼容 v05**。

小记录的日志量显著下降，大事务、32 线程批量事务和恢复有明确收益。单条提交和小缓存下的大值写入没有稳定加速，不能将结果概括为所有写入场景都更快。

本轮对应 [论文调研第二项](blink-write-paper-review.md)：从 *Rethinking Logging, Checkpoints, and Recovery for High-Performance Storage Engines* 借鉴页内操作日志与紧凑编码，从 PostgreSQL `full_page_writes` 官方说明借鉴撕裂页需要完整恢复基底的原则。原文链接、章节和适用限制在该调研文档中。sokv 保留单一 WAL、ARIES 和 fuzzy checkpoint；“每次 clean→dirty 留完整镜像”的具体规则是本项目的工程适配，并非照搬 PostgreSQL 的 checkpoint 规则，也未实现论文的整套 PMem/连续 checkpoint 架构。下面的数据全部来自 sokv 实测。

## 实现与恢复边界

- 页从干净变脏时先记录完整后镜像；同一个脏页周期内，叶子 key/head 修改和已有小版本页的槽追加/空槽复用使用增量记录。
- 每条增量包含基底完整镜像 LSN、前驱 pageLSN、结果整页 CRC；叶子操作保留 Key/Before/After，版本操作保留槽号和新版本内容。恢复必须匹配前驱、旧 head 或空槽，并重建出相同 CRC。
- `recLSN` 始终指向完整镜像。并发写回时出现更新就继续保留旧基底；只有数据 Sync 成功且 pageLSN 未变化，才能结束这一脏页周期。Checkpoint/回收仍取 dirty recLSN、active Begin LSN 和 checkpoint LSN 的最小值，因此不会回收所需基底。
- 恢复先重建缺失/撕裂的页，再顺序应用增量；已到达目标 LSN 的页跳过重放。恢复期间刷出中间版本后，后续增量重新登记其完整基底。逻辑 undo 和 CLR 的 undoNextLSN 协议保持不变。
- 新页和整页复用、B-link 分裂、元数据、大值页、版本冻结和槽清理仍记录完整镜像。内存中的页编码、复制和 CRC 仍按整页执行；本轮减少的是日志构建/压缩、日志字节及重放分配，未实现节点合并或原位页面更新。

详细不变量和格式字段见 [storage-design.md](storage-design.md#aries-and-wal)。

## 环境与方法

Apple M1 Pro、32 GiB、macOS 27.0.1、Go 1.25.0、CGO_ENABLED=0、GOMAXPROCS=8。数据文件为 4 个 I/O worker，请求 QD=256 的并发基准使用相同配置；Darwin 每 worker 原生窗口仍封顶 16。保留 F_NOCACHE、WAL-before-data 和 F_FULLFSYNC。单事务小记录、淘汰和恢复探针使用既有 testConfig 的 QD=32。

预编译新旧测试二进制，5 轮交替执行基线/候选，每次使用新数据库；计时阶段没有同时运行编译、测试或 profile。固定工作量而非以相同时间决定不同记录数。基线只通过 Go overlay 加入同一份恢复 benchmark，源码工作区保持干净。下表均为五次样本的中位数；这是本机应用层数据，不是 NAND 写放大或 Linux NVMe 上限。

全部 **100 条观测**（含空间探针和长样本复测）见 [CSV](wal-delta-samples.csv)，环境、源码/二进制指纹、命令和验证记录见 [build metadata](wal-delta-build.json)。

## WAL 空间与分配

单事务写入 1,024 条 16 B key / 100 B 伪随机 value，提交后刷数据页：

| 指标 | 完整页 WAL | 增量 WAL | 变化 |
| --- | ---: | ---: | ---: |
| WAL 字节 | 4,644,864 | 409,600 | −91.18% |
| WAL 字节/条 | 4,536 | 400 | −91.18% |
| WAL / 逻辑 key+value 字节 | 39.10× | 3.45× | |
| 新分配数据字节 | 196,608 | 196,608 | 相同 |
| B-link 分裂 | 5 | 5 | 相同 |

五轮空间结果一致。并发的 32 writer × 32 Put/tx 测试中，WAL 中位数从 4,759 B/Put 降至 402.1 B/Put（−91.55%），每事务累计 Go 分配从约 2.71 MB 降至 1.30 MB（−52%）。这里的 B/op 是累计分配量，不能当作常驻内存。

## 写入性能

| 工作负载 | 完整页 WAL | 增量 WAL | 中位数变化 |
| --- | ---: | ---: | ---: |
| 单事务 8,192 条小记录 | 80.668 µs/Put | 16.795 µs/Put | 吞吐 4.80× |
| 不同叶子，8 writer × 1 Put/tx | 1,393 Put/s | 1,479 Put/s | +6.2%，波动较大 |
| 不同叶子，32 writer × 1 Put/tx | 6,225 Put/s | 5,107 Put/s | −18.0%，见长样本复测 |
| 不同叶子，8 writer × 32 Put/tx | 26,528 Put/s | 27,329 Put/s | +3.0%，不认定稳定加速 |
| 不同叶子，32 writer × 32 Put/tx | 51,273 Put/s | 97,219 Put/s | +89.6% |
| 32 writer，4 KiB value，每事务一条 | 3,158 commit/s | 3,704 commit/s | +17.3% |
| 32 页缓存、4 KiB value、单事务 4,096 条 | 555.452 µs/Put | 545.192 µs/Put | −1.8%，基本持平 |

不同叶子测试预置 8,192 条记录，给每个 worker 分配独立叶子上的 key；每条 value 为 100 B。单条事务计 4,096 次提交，批量事务计 1,024 次提交，共 32,768 次 Put；缓存 4,096 页，GroupCommitDelay=200 µs。4 KiB value 测试为单调 key、256 页缓存、4,096 次提交，同样有 32 个 writer。大值不走小版本槽增量，收益来自叶子更新等公共路径。

32 writer × 32 Put 的五轮吞吐区间完全分离：基线 43,401–55,349 Put/s，候选 90,968–100,824 Put/s。p99 事务延迟中位数从 35.943 ms 降到 16.043 ms。小记录单大事务每条累计分配从 86,709 B 降至 49,864 B；WAL force 从整笔 5 次降至 1 次，是日志缓冲背压减少带来的额外收益。

### 单条提交复测与限制

主测试的 32 writer × 1 Put/tx 出现回退，因此另做 5 轮、每轮 **32,768 次提交**的长样本配对复测，交换起始执行顺序；没有替换或丢弃主测试样本。

| 长样本指标 | 完整页 WAL | 增量 WAL |
| --- | ---: | ---: |
| 吞吐中位数 | 6,195 Put/s | 5,903 Put/s |
| 五轮吞吐范围 | 5,662–6,857 | 5,719–7,061 |
| p99 延迟中位数 | 11.740 ms | 12.448 ms |
| WAL force/tx 中位数 | 0.03253 | 0.03656 |
| WAL 字节/Put 中位数 | 4,983 | 655.6 |

长样本吞吐中位数仍回退 **4.7%**，各配对结果有升有降，未复现短样本 −18% 的幅度。日志显著变小，但平均 force 次数增加约 12.4%，说明 group commit 的聚合效果也发生了变化；不能只凭 CPU/字节减少推断 durable commit 更快。这些指标没有单独分解内核/设备延迟，不能把全部回退归因于其中某一项。本轮保留现有 group-force 策略，没有针对单一 benchmark 调大 delay 或削弱持久性。

## 恢复性能

同一笔已提交的 8,192 条 16 B key / 100 B 伪随机 value，WAL 已持久化，数据仍是初始化时的页。每次恢复使用独立复制的崩溃前文件集；准备/复制、验证和 Close 不计时。Open 计时包含日志分析、redo、数据 Sync、分配器重建和孤儿清理，随后 Scan 验证 8,192 条可见记录。

| 指标 | 完整页 WAL | 增量 WAL | 变化 |
| --- | ---: | ---: | ---: |
| Open 中位数 | 782.842 ms | 312.850 ms | −60.0% |
| 五轮范围 | 691.403–856.337 ms | 284.012–374.911 ms | |
| 累计分配/Open | 1,977,587,896 B | 474,600,888 B | −76.0% |
| 分配次数/Open | 3,518,599 | 345,607 | −90.2% |

这是有利于增量日志的小记录完整重放场景，不是任意数据库大小、清洁重启或长事务 undo 的时间承诺。

## 正确性验证与复现

无 cgo 的完整 research suite、完整 race suite、go vet、YCSB binding tests 均通过。新增测试验证损坏记录、前驱/结果不匹配、槽复用、脏页基底与并发刷页、缺页/撕裂页/中间 LSN、16 页缓存下的 checkpoint redo、部分 CLR 和重复恢复、缺失基底拒绝、恢复期间刷页后的 recLSN，以及 v05 格式拒绝。子进程在 WAL 换代发布后写裂脏页并直接退出，重启后核对数据，再验证后续回收能释放旧基底。

Linux amd64/arm64、Windows amd64、Darwin amd64 的 research-tagged 全包测试均交叉编译通过；只有 Darwin arm64 原生执行。没有进行物理掉电实验。

```sh
export CGO_ENABLED=0
export GOCACHE=/private/tmp/sokv-go-cache
export GOFLAGS='-mod=readonly -buildvcs=false'
go test -tags research -run '^TestResearchSmallRecordFootprint$' -count=5 -v
go test -tags research -run '^$' -bench '^BenchmarkResearchSmallRecordWrites$' -benchtime=8192x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkWALDisjointLeaves$/^writers=(8|32)$/^batch=1$' -benchtime=4096x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkWALDisjointLeaves$/^writers=(8|32)$/^batch=32$' -benchtime=1024x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkIOScalingKVWrite$/^workers=4$/^qd=256$' -benchtime=4096x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkResearchDirtyEviction$' -benchtime=4096x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkWALRecovery$' -benchtime=1x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkWALDisjointLeaves$/^writers=32$/^batch=1$' -benchtime=32768x -count=5 -cpu=8 -benchmem
```

实际配对执行脚本为 `/private/tmp/sokv-delta-wal-t25m2azk/compare.py` 和 `compare_single.py`，使用预编译二进制与 `-test.*` 参数。该目录保留每次命令/退出码、原始文本、二进制和测试结果；数据库 fixture 路径见各次输出。没有删除文件或修改系统设置。
