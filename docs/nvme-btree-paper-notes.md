# B-link / B+Tree 在 NVMe SSD 上的优化：论文证据与 sokv 落地判断

调研日期：2026-12-01。后续实现及 A/B 结果见 [nvme-optimization-results.md](nvme-optimization-results.md)，下文的代码瓶颈描述保留为改动前基线。代码基线：`codex/blink-aries-mvcc`，`0d7e7b7`。这是原始论文核验与工程判断，论文数字不是 sokv 的实测加速比；本地基准另列。保留用户指定的固定 8 KiB 磁盘页。

后续 WAL 并行构建、增量 WAL，以及各篇论文的已实现/未实现状态，统一见 [论文、实现与实测对应表](blink-write-paper-review.md)。其中 *B-Trees Are Back* 已在后续调研取得作者原文并单独分析；本文末尾的访问限制保留为本次调研的历史记录。

## 结论与筛选标准

B-link 解决树的并发遍历和结构更新；NVMe 性能还取决于页面密度、版本布局、日志粒度、缓存热路径和持续在途 I/O。值得移植的技术多数来自现代 B+Tree 存储引擎研究，不能把这些论文一概称作“B-link 算法优化”。

只把同时满足以下条件的方向列为近期候选：原文有实验或消融证据；sokv 能定位到同类开销；不会以取消持久性、MVCC 或改变事务语义换取速度；可以独立做 A/B 测试并撤回。实现复杂的大改即使论文快几倍，也不自动获得优先级。

| 优先级 | 方向 | 判断及先决条件 |
| --- | --- | --- |
| P0 | 小 value / MVCC 版本装入共享槽页；多条 WAL 记录装入对齐块 | 当前一版本至少一页、每条日志至少一块的空间开销可直接从代码证实。先量化 bytes/op，再做布局原型；吞吐收益仍须测量。 |
| P1 | Buffer Pool 热路径减少全局互斥、分配和缓存元数据写入 | 本地零缺页读已测出并发负扩展，mutex profile 指向 pin/unpin；见下文。只给 map 分片仍不足以绕过所有读取共享的根页，需要同时处理热命中与 pin 元数据路径。 |
| P1 | clean victim + 清洁页储备 + 动态批量刷脏 | LRU-C 有同平台逐项消融；sokv 存在前台 miss 先同步刷脏再读取的同类路径。无需把 CLOCK 全部改成 LRU。 |
| P1 | 持续提交/回收 I/O，有限预取和批量查询 | Haas 2023、PA-Tree 支持保持足够在途请求；先去掉批次之间空转，再评估更侵入的调度器。 |
| P2 | 热点页提前分裂、低利用率页延迟合并 | 对“不同热 key 同页”有效；不解决同 key 事务冲突。数据页布局与其他全局瓶颈改善后再评估。 |
| P2 | 精细版本 GC、版本局部性、旧墓碑隔离 | 长快照与频繁更新同时存在时收益明确；先在 sokv 复现链长增长导致的读放大。 |
| 后置 | Bf-Tree mini-page、完整 out-of-place 数据文件、SPDK/FDP/ZNS | 文献有价值，但涉及缓存、寻址、回收、恢复或部署条件的大幅改变，不适合作为第一轮优化。 |

## 已核验论文

### 1. LRU-C: Parallelizing Database I/Os for Flash SSDs — PVLDB 2023

原文：[论文](https://www.vldb.org/pvldb/vol16/p2364-lee.pdf)，重点 §4、§5.1、§5.2.2，Figure 6 / Table 3。

通过优先选清洁 victim、动态批量刷脏、分离缓存列表互斥，减少前台读取等待刷脏。关键消融使用 Intel P4101 NVMe、100 GB TPC-C、10 GB Buffer Pool、16 KiB 页、64 clients；日志放在另一块 Samsung 850 PRO。已调优 MySQL 基线为 247 TPS，依次变为 404、537、755 TPS；read stall 从基线 33% 降至基本方案 1.56%，完整方案为 0。这比摘要“3×”更有解释力。论文也指出，单纯扫描更多页寻找 clean victim 会增加锁争用，不能替代完整的刷脏协调。

**sokv 判断：** 高度吻合。`buffer.go` 的 `pin` 遇到脏 victim 会等待 `flushFrame`，后者包含 WAL force、页写入及数据文件 Sync。可移植清洁页储备和后台批量落盘，不必移植 LRU 的具体链表。应量化 foreground dirty eviction 次数、p99、每操作 barrier 次数；减少 Sync 时必须继续保留正确的 durable-LSN / dirty recLSN 水位。

### 2. What Modern NVMe Storage Can Do, And How To Exploit It — PVLDB 2023

原文：[论文](https://www.vldb.org/pvldb/vol16/p2090-haas.pdf)，重点 §2.2–2.5、§3、§4.1、§4.3。

在 64 核、8 块 Samsung PM1733 上，4 KiB 随机读需要大量在途 I/O 才能接近阵列上限。引擎优化包含分区 I/O、降低 CPU 开销及轻量任务调度；消融中 CPU 优化使 TPC-C 超过 30% 提升，任务调度再提升约 16% TPC-C / 25% 读取。必须同时阅读 §4.1：系统实验关闭日志并使用最低隔离级别以隔离 I/O 影响，因此 12.5 M lookup/s 和超过 1 M TPC-C/s 不代表带持久 MVCC 的吞吐。论文也指出单改小页不足以解决软件瓶颈。

**sokv 判断：** 借鉴持续在途请求、减少软件开销和对目标设备测量队列深度。8 KiB 先保持不变；现有异步接口不等于端到端持续填满队列。Go goroutine 已有调度机制，不能直接套用 C++ 任务调度的增益。SPDK 不作为首选，避免用部署成本换尚未证明的瓶颈收益。

### 3. Contention and Space Management in B-Trees — CIDR 2021

原文：[论文](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper21.pdf)，重点 §3–5。

Contention Split 将同页不同热点记录拆开，即使页未满；XMerge 延迟合并邻近低利用率页。实验用 16 KiB 页、64 核/128 硬件线程、4 块 Huawei NVMe。动态热点且工作集常驻内存的混合负载平均吞吐超过 2×，低争用负载损失最多 1.1%。随机插入 20 GiB、8 B key / 100 B value 时，XMerge 将树大小从 31.3 GiB 降至 25.1 GiB，cycles/key 从 3497 增至 3645。TPC-C 初始化空间和每次 NewOrder 增量分别降低 37% / 63%。

**sokv 判断：** 固定 8 KiB 页也能提前分裂，符合多写不同 key 不应过度互斥的目标。但这里最强吞吐证据来自内存热点，不是 NVMe 缺页测试。当前叶页只保存 key 和版本指针，value 另占版本页；XMerge 的树页节省不会等比变成整个数据库节省。合并还必须解决 B-link 右链、父分隔键、并发读视图及 ARIES 系统动作的恢复。

### 4. Bf-Tree: A Modern Read-Write-Optimized Concurrent Larger-Than-Memory Range Index — PVLDB 2024

原文：[论文](https://www.vldb.org/pvldb/vol17/p3442-hao.pdf)，重点 §3–6，尤其 §6.1–6.3。

以可变大小内存 mini-page 缓存热记录并合并更新，磁盘页保持固定大小。主实验：200 M 条 16 B key + 16 B value、2 GB cache、Zipf 0.9、31 threads、1 TB PCIe 4.0 NVMe；论文报告相对传统 B-Tree 写入约 6×、点查约 2×，相对 RocksDB 扫描约 2.5×。**所有系统关闭 logging/snapshotting/checkpointing；RocksDB 关闭 WAL/fsync。** 传统 B-Tree 基线拥有同样的其他优化，因而对 mini-page 的索引层价值有较强消融意义，但不是事务持久化对比。

**sokv 判断：** 先借鉴记录密度、局部缓存和合并小更新的原则。完整 mini-page 需重新协调 MVCC、脏页、淘汰和恢复，暂不照搬。mini-page 的内存变长与磁盘节点变长是两件事，但当前用户已明确偏好固定页，第一轮可以全部保留固定 8 KiB 页。不能把上述倍数承诺给 sokv。

### 5. Scalable and Robust Snapshot Isolation for High-Performance Storage Engines — PVLDB 2023

原文：[论文](https://www.vldb.org/pvldb/vol16/p1426-alhomssi.pdf)，重点 §3.2–3.4、§4 / Figures 9–12。

研究长快照导致的版本链和墓碑积累，提出 Graveyard、FatTuple 和可扩展提交协议。硬件为 64 核 EPYC、512 GB DRAM、10 块 PM1733 RAID-0。精细 GC 和版本局部性使旧快照扫描保持稳定；但论文明确报告缓存很小时 Full 方案 1330 TPS、基本 OSIC 初始 1517 TPS：稳定性提高并不意味着所有场景更快。对大事务，避免提交时重访写集的协议可省掉昂贵的缓存/SSD 回读。实现包括 WAL、group commit 和有依赖追踪的 Early Lock Release。

**sokv 判断：** 保留当前“不在提交时逐版本重写提交时间戳”的性质。优先测长读事务 + 高频热点更新的链长、读取页数和扫描延迟，再决定是否需要精细 GC 或版本槽页局部聚集。整套 Graveyard 不是无条件优化；Early Lock Release 更不能只提前解锁，必须有持久依赖协调，暂不改变现有提交语义。

### 6. Rethinking Logging, Checkpoints, and Recovery for High-Performance Storage Engines — SIGMOD 2020

原文：[作者论文](https://db.in.tum.de/~leis/papers/rethinkingLogging.pdf)，[正式出版记录](https://doi.org/10.1145/3318464.3389716)。

讨论分线程日志、较少跨线程同步、连续 checkpoint 与快速恢复。作者报告整体引擎在 out-of-memory 场景比所选 ARIES 实现快约 2×；这是恢复/日志体系整体对比，不是单个日志打包技巧的独立收益。本文作为架构阅读资料，而不是承诺替换 sokv ARIES 后就能翻倍的依据。

**sokv 判断：** 当前更直接的问题是每条小日志单独 4 KiB 对齐和整页镜像。先把物理 I/O 对齐与逻辑记录边界分开，保留 prevLSN、CLR、WAL-before-data、页重做及 torn-tail 校验；再测 WAL mutex 是否还限制多写。分线程 WAL 会改变日志顺序、依赖与恢复，不列第一轮。

### 7. How to Write to SSDs — PVLDB 2026，作者扩展版

原文：[arXiv v3 / 接受说明](https://arxiv.org/abs/2603.09927v3)，[全文](https://arxiv.org/html/2603.09927v3)，重点 §6–7 / Table 1。

基于 LeanStore 的 out-of-place 数据页、压缩/打包、寿命分组和 GC 对齐；不是单纯把写入改成 append。800 GB YCSB-A、Zipf 0.8、Samsung PM9A3 的消融中：in-place 229 K OPS，裸 out-of-place 230 K 且 DB WAF 从 2.00 恶化为 4.06；压缩与 page packing 后 380 K，完整方案 535 K。数据压缩使空闲余量明显增大，是关键贡献。跨设备最终方案吞吐 1.65–2.24×、闪存写量降低 6.2–9.8×。需要额外映射/GC 元数据，所测最坏达 10.9 GB；稳定态测量累计写入至少四倍设备容量。

**sokv 判断：** 全面重做数据文件需要 PID 映射持久化、GC 和空间储备策略，风险与成本高。优先借鉴降低写放大、压缩和打包及测量真实稳定态的原则。sokv 的新 MVCC 版本本来就分配新页面，与论文将可变位置映射用于全部数据库页不是同一种架构；它也没有相同的 double-write baseline，不能照搬收益。

### 8. PA-Tree: Polled-Mode Asynchronous B+ Tree for NVMe — ICDE 2020

原文：[论文](https://www.comp.nus.edu.sg/~hebs/pub/icde20-patree.pdf)，重点 §III–V。

通过操作状态机交错执行、轮询调度保持更多请求在途。实验使用 AWS i3.2xlarge、8 核、1.9 TB NVMe、SPDK，采用 **512 B 节点**；默认 90% 读、Zipf 0.3、8 B key/value。报告最高约 5× 吞吐改善，并分别比较强/弱持久性。单线程操作流水线与阻塞多线程基线的差距包含同步和调度成本，不能外推为更换树节点算法的收益。

**sokv 判断：** 参考批量操作和有限预取的调度思想；不采用其 512 B 节点，不将弱持久性数字与现有 durable Commit 比较，也不据此把多写事务退回整个引擎单写。

## 调研时基线的代码证据（0d7e7b7）

- [`blink.go`](../blink.go) 的 `writeVersion`：即使小 value 也至少分配一个完整版本页，树叶另存 key/head。槽页或小值内联是独立于 B-link 并发算法的空间优化。
- [`wal.go`](../wal.go) 的 `encodeLog`：每条逻辑记录各自按 `directio.Alignment` 向上取整；批量提交减少 barrier，但不会自动消除这种记录级 padding。
- [`buffer.go`](../buffer.go) 的 `pin/unpin`：每次缓存命中仍访问同一个 `bufferPool.mu`；`unpin` 还重建通知 channel。`pin` 的脏 victim 路径等待 `flushFrame` 完成。
- [`blink.go`](../blink.go) 的 `loadPage`：逐层 pin/unpin；[`transactions.go`](../transactions.go) 的 `visible` 还需访问版本页、逐链检查可见性。树页与版本页缓存开销应分别观测。
- [`internal/directio/file_linux.go`](../internal/directio/file_linux.go) 的 `batch`：一批请求提交后会排空该批完成事件才返回。上层工作循环的批次边界可能限制连续填充，应实测 outstanding I/O 曲线，不仅看配置 QueueDepth。

## 如何认定优化确实有效

以下是本项目建议的验收方法，不是文献结果或已完成的 NVMe 基准：

1. 保持 8 KiB 页、同一数据/随机种子、同一持久化规则、相同总内存预算；避免缓存重分配方案多用 RAM 却仍宣称公平。
2. 至少覆盖常驻数据、数据为缓存 10 倍、均匀/热点、只读/50% 更新、单 key/100 key 事务及长快照；按 1/4/16/64 并发测量。
3. 每个候选单独开关，观察吞吐、p50/p99、CPU/alloc、mutex 等待、数据/WAL bytes/op、barriers/op、dirty eviction、在途 I/O 与实际命中率。减少空间并不自动等于减少延迟。
4. 用相同持久化与崩溃恢复测试作为门槛。写放大优化必须涵盖 CLR、checkpoint、重复恢复及撕裂日志尾部，不能用关闭日志得到漂亮结果。
5. 预先设定工程门槛，例如目标负载吞吐稳定增加至少 20% 或 p99 至少下降 25%，关键非目标负载回退不超过 5%；这是建议的保留标准，不是收益预测。
6. Linux io_uring 的最终判断需要 Linux 原生 NVMe 测试。macOS AIO 可以定位共用层 CPU/布局问题，但不能证明 Linux 队列或具体 SSD 的加速。稳定态设备写放大测试需要专用可擦写设备；不在用户现有磁盘上执行论文中的 `blkdiscard`/全盘预处理。

## 未纳入近期方案的资料

`B-Trees Are Back: Engineering Fast and Pageable Node Layouts`（SIGMOD 2025）值得后续细读：[出版 DOI](https://doi.org/10.1145/3709664)、[作者代码](https://github.com/m-mueller678/btree-cpp)。本次检索能找到作者论文的索引文本，但作者 PDF 地址返回 404、出版 PDF 返回 403，未把未经完整核验的具体加速比列入结论。前缀压缩、紧凑 slot、key head 等可单独设计试验；不能只靠题目认为每项都适合当前数据。

面向 PMem DIMM / eADR / RDMA 的索引、需要硬件透明压缩的存储，以及 ZNS/FDP 专用接口，不作为普通 NVMe SSD 的默认收益证据。它们的存储模型或硬件前提不同。

## sokv 本地基线：已测到的开销

**这部分测的是现有代码的瓶颈，没有实现论文优化，也没有测得优化后的端到端加速。** 引擎版本为 `0d7e7b7`，仅增加受 `research` build tag 控制的 [测量代码](../nvme_research_test.go)，未改引擎。环境为 macOS / arm64、Apple M1 Pro、Go 1.25.0；I/O 使用本项目 Darwin F_NOCACHE / POSIX AIO。不能将这些结果写成 Linux io_uring 或服务器 NVMe 阵列成绩。

### 1. 小记录的数据页和 WAL 放大

1024 条记录，16 B key、100 B 确定性伪随机 value，一个悲观事务统一持久提交；2048 个缓存页，关闭周期 vacuum，计数前后排除数据库初始化开销。数据页在测量前已 flush。测试由 `-cpu` / `-count` 参数重复执行的 12 次结果相同：

| 指标 | 结果 |
| --- | ---: |
| 逻辑 key + value 总字节 | 118,784 B（116 KiB） |
| 新分配数据页字节 | 8,437,760 B（8.047 MiB） |
| 分配字节 / 逻辑字节 | 71.03× |
| 新增 WAL 字节 | 8,462,336 B（8.070 MiB） |
| WAL 字节 / 逻辑字节 | 71.24× |
| 每条记录平均数据分配 / WAL | 8,240 B / 8,264 B |
| 树页分裂 | 5 次 |

这是**页分配与主机 WAL 字节**，不是 NAND 写放大，也没有计算数据页反复刷写、文件系统和 SSD 内部 GC。它直接支持优先做共享版本槽页、WAL 物理块内装多条逻辑记录的工程判断；它不能预测吞吐提高 71 倍。固定 8 KiB 页内可容纳多个小版本，不需要变长磁盘节点。槽 ID、页内整理、版本回收及 CLR 的引用稳定性必须一同设计。WAL 打包不能靠取消 force 或跳过 torn-tail 校验实现。

### 2. 常驻数据并发读取

1024 条记录、2048 个缓存页，每个工作 goroutine 一个只读事务；每个事务遍历相同全集、错开起点。无并发写入，所有测量均 **0 cache miss/op**；Go RunParallel 的 worker 数等于 GOMAXPROCS。每项三轮 500 ms，下面列出三次 ns/op 与中位数换算的**总吞吐**：

| GOMAXPROCS / workers | 三次 ns/op | 中位数总吞吐 |
| --- | --- | ---: |
| 1 | 393.7 / 405.2 / 403.1 | 2.481 M Get/s |
| 2 | 628.0 / 619.9 / 616.1 | 1.613 M Get/s |
| 4 | 1017 / 1010 / 995.3 | 0.990 M Get/s |
| 8 | 1421 / 1397 / 1414 | 0.707 M Get/s |

每次 Get 为 448 B/op、4 allocs/op。独立的 8-worker mutex profile 中，采样累计等待时间约 91% 归因于 `bufferPool.pin/unpin` 路径；这不是 CPU 利用率百分比。代码中每次 `unpin` 都重新创建通知 channel，一个 Get 读取根、叶和版本三个页，该路径与分配计数吻合。单个事务内部 mutex 不是这个测试的共享锁，因为各 worker 使用独立事务。

由此优先验证：减少不需要唤醒时的 channel 分配；分片缓存页目录、替换元数据和统计；为常驻页设计安全的并发读/pin 路径。**只按 page ID 分片并不能消除根页热点**，也不能在淘汰期间放弃必要的页面寿命保护。此处只定位到性能问题，未把候选修改标为已验证收益。

### 3. 原生异步读取的并行度探针

绕过 Buffer Pool，从已经落盘的约 8 MiB 数据文件读取固定 8 KiB 页，提交一组后等待该组完成。三轮 500 ms，GOMAXPROCS=8，File.QueueDepth=128；测试改变的是调用方每组发出的请求数，并非保证硬件达到同样的在途深度。

| 每组请求数 | 三次 reads/s | 中位数 reads/s |
| --- | --- | ---: |
| 1 | 5,367 / 9,509 / 10,218 | 9,509 |
| 8 | 36,471 / 36,827 / 36,323 | 36,471 |
| 32 | 54,328 / 70,861 / 68,953 | 68,953 |

在该探针中并行提交显著快于逐次等待，但这不是 sokv 事务或 Scan 的 A/B 加速，也没有测试持续补充队列的新实现。小文件、SSD 内部缓存、macOS AIO 路径和短测量时间都限制外推；单请求结果有明显波动。它仅支持进一步测试有限批量获取/扫描预取以及持续在途 I/O。单次 Get 的根→叶→版本依赖无法凭空并行；不同事务、多个查询或已知版本引用之间才有可利用的并行性。

### 复现和产物

```sh
export GOCACHE=/private/tmp/sokv-go-cache
export GOFLAGS='-mod=readonly -buildvcs=false'
go test -tags research -run '^TestResearchSmallRecordFootprint$' -v
go test -tags research -run '^$' -bench '^BenchmarkResearchResidentGet$' -benchtime=500ms -benchmem -cpu=1,2,4,8 -count=3
go test -tags research -run '^$' -bench '^BenchmarkResearchAsyncPages$' -benchtime=500ms -cpu=8 -count=3
go vet -tags research ./...
```

原始输出、CPU/mutex profiles 和 profile 对应二进制保留在 `/private/tmp/sokv-nvme-research.CoQQvk`：`resident.txt`、`async.txt`、`profile.txt`、`resident.cpu`、`resident.mutex`、`resident.test`。全程没有擦盘、删除文件、修改系统配置或改动 main；测试创建的数据库也全部保留。普通 `go test ./...` 不会执行这些研究测量。

下一轮按收益证据而非论文名排序：先做 Buffer Pool 热路径的小改 A/B（已定位等待且不改磁盘格式）；并行设计版本槽页和 WAL 打包（已定位空间放大，但恢复协议改动较大）；随后测 clean-victim/批量刷脏和连续 I/O；热点提前分裂、精细 MVCC GC 根据工作负载再决定。8 KiB 页、快照语义和 durable Commit 是共同基线。
