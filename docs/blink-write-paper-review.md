# 当前 B-link 写入路径：论文核验与优化优先级

调研日期：2026-12-03。代码基线：`main`，`5133236`。本文只分析，不修改引擎。保留固定 8 KiB 页、事务读到自己的写入、Begin 快照、可选乐观/悲观策略及 ARIES 恢复。论文事实与针对 sokv 的工程推断分别标明；论文加速比不是 sokv 的预测值。

第一、二项现已落地：见 [WAL 并行构建结果](wal-parallel-results.md)（`2dc2188`）和 [增量 WAL 与恢复协议实测](wal-delta-results.md)（`6d3772b`）。除下面的落地状态外，正文仍保留调研时的基线结论，不能把其中的“当前瓶颈”当作 v06 实现状态。

前一轮 [NVMe 论文笔记](nvme-btree-paper-notes.md) 的代码基线为 `0d7e7b7`，描述了尚未实现版本槽页和 WAL 块打包时的问题。当前已有这些实现，不能再将“一条小版本至少占一页”“每条逻辑日志单独对齐”作为本轮瓶颈。

## 论文、实现与实测对应（截至 v06）

论文提供设计思路和实验依据；下表中的代码是适配 sokv 的工程实现，不能等同于复现整篇论文。历史报告各自保留当时的格式和基线，性能数据不能跨轮直接相乘。

| 来源或依据 | sokv 采用的部分与边界 | 代码入口 | 验证与状态 |
| --- | --- | --- | --- |
| 本地空间/锁等待采样；Bf-Tree、How to Write to SSDs 的密度和打包方向，见前轮笔记 | 常驻读绕过 pin/unpin、共享版本槽页、WAL 块打包；没有实现 mini-page 或整库 out-of-place 映射 | [buffer.go](../buffer.go)、[versions.go](../versions.go)、[wal_blocks.go](../wal_blocks.go) | 已实现；[第一轮报告](nvme-optimization-results.md)，是组合 A/B，不能逐项归因给论文 |
| LRU-C，见前轮笔记 §1 | 清洁 victim、共享批量刷脏；保留 CLOCK，未复现整套 LRU-C | [buffer.go](../buffer.go) | 已实现；[第一轮报告](nvme-optimization-results.md) |
| What Modern NVMe Storage Can Do / PA-Tree，见前轮笔记 §2、§8 | 完成后持续补充 I/O 空位；没有采用 SPDK、512 B 节点或论文任务调度器 | [internal/directio](../internal/directio) | 已实现机制；[第一轮报告](nvme-optimization-results.md)明确未证明独立吞吐收益 |
| Aether，见下文 §1 | 逻辑 LSN 预留、并行编码、连续前缀发布；不含 consolidation array、Early Lock Release 或多 WAL | [wal.go](../wal.go)、[buffer.go](../buffer.go) | 已实现；[并行 WAL 报告](wal-parallel-results.md)，含吞吐、p99、锁等待和失败路径测试 |
| Rethinking Logging，见下文 §2 | 叶子 key/head 和版本槽的页内操作日志；保留 ARIES、单一 WAL，未移植整套日志/checkpoint 架构 | [wal_delta.go](../wal_delta.go)、[blink.go](../blink.go)、[versions.go](../versions.go) | 已实现；[增量 WAL 报告](wal-delta-results.md)，含空间、写入和恢复测量及回退场景 |
| PostgreSQL full_page_writes 官方文档，见下文 torn-page 小节 | 借鉴完整基底保护撕裂页的原则；sokv 使用“每次 clean→dirty 首次更新留完整镜像”，不是照搬 checkpoint 后首次修改的规则 | [buffer.go](../buffer.go)、[wal_delta.go](../wal_delta.go)、[engine.go](../engine.go) | 已实现；[恢复不变量](storage-design.md#aries-and-wal)及[故障测试说明](wal-delta-results.md#正确性验证与复现)；这是工程适配规则 |
| B-Trees Are Back，见下文 §3 | fence prefix、key head、增量页布局/按需压实 | 尚未实现；现有槽页不能视作复现该布局 | 后续候选，无本项目收益结论 |
| Contention and Space Management，见下文 §4 | 热点提前分裂、XMerge | 尚未实现；当前仍是满页分裂，没有节点合并 | 后续候选，无本项目收益结论 |

Graveyard、FatTuple、Early Lock Release、SPDK/FDP/ZNS 等仍属于前轮笔记中的研究方向，不在已完成优化范围内。论文原文、章节、实验条件和不适用的假设见本篇及 [NVMe 论文笔记](nvme-btree-paper-notes.md)；最新协议以 [存储设计](storage-design.md) 为准。

## 结论

仍有值得做的写入优化，但优先处理写操作经过的日志和页面编码路径。现在不宜先更换 B-link 算法、增加 I/O worker，或直接实现另一篇论文的整套存储引擎。

| 顺序 | 候选 | 预期减少的工作（工程推断） | 主要前提 |
| --- | --- | --- | --- |
| 1 | 缩短 WAL 全局临界区，分离编号、编码和连续发布 | 不同页写入在同一 WAL mutex 下等待整页编码、压缩 | 保留无空洞日志前缀、顺序发布及 durable-LSN 规则 |
| 2 | 普通写使用页内操作日志；必要时保留完整页基底 | 每次小修改都编码、压缩完整 8 KiB 页 | 同时设计 torn-page 恢复、日志回收与 checkpoint 不变量 |
| 3 | 增量维护节点槽位和版本页，按需压实 | 小更新触发整页内容复制、重新排列和短命分配 | 保持已发布读视图不可变；新增布局必须可重做和撤销 |
| 4 | 实测确认后，对不同热 key 所在的争用叶页提前分裂 | 同页不同记录因页 latch 相互等待 | 不能替代 key 锁，也不能消除 WAL 或版本分片锁 |

以上排序以当前源码路径和独立实测为依据；实测部分另附于本文末尾。前两项的瓶颈证据应优先于论文中某个倍数。

## 调研时基线的对应位置（5133236）

- [`wal.go`](../wal.go) 的 `append` 持有 `w.mu` 执行 `build` 和 `encodeRecord`；[`buffer.go`](../buffer.go) 的 `logPage` 在 builder 内设置 pageLSN 并调用 `encodePage`。因此整个页编码、校验及记录压缩都进入全局临界区。树页的 DEFLATE 编码器已经池化，问题不是每次创建压缩器。
- [`versions.go`](../versions.go) 的 `writeSmallVersion` 在版本分片及页锁保护下更新槽页并记录页面。当前已有槽页，后续候选是减少一次插入对整个版本页的重排和重新编码。
- [`wal.go`](../wal.go) 的 `run` 合并待写块后执行一次 `WriteAt(...).Wait()`，随后 `Sync()`。数据文件配置多个异步 worker，不等于该 WAL 路径同时维持多个在途写请求。
- [`pages.go`](../pages.go) 的页面表示、克隆和编码，以及 [`blink.go`](../blink.go) 的叶页更新，是节点布局研究的对应位置。修改这些路径必须遵守当前读者持有页面快照的生命周期。

这些是代码事实，不是论文结论；具体 CPU、锁等待和写放大见本轮实测。

## 1. Aether：先把日志编码移出共享串行区

**论文：** Ryan Johnson 等，*Aether: A Scalable Approach to Logging*，PVLDB 2010。[原文，§5.1–5.3、Figure 6、§6.1–6.3](https://www.vldb.org/pvldb/vol3/R61.pdf)。

**论文结论：** 分配日志空间和填充内容可以分离。线程先保留互不重叠的区域，再并行填充，最后按 LSN 顺序释放可刷写区域。Consolidation 将多个分配请求合并，减少共享分配点的争用；混合方案结合两者。顺序释放是正确性要求：恢复遇到空洞就停止，不能确认空洞之后的事务已经持久化。[§5 与附录算法 3–4](https://www.vldb.org/pvldb/vol3/R61.pdf#page=5)。

**证据限制：** §6 使用 Sun Niagara II、64 个硬件上下文和常驻内存数据。日志插入微基准明确不执行磁盘 flush；整系统 TATP/TPC-B 实验才包含持久化。因此文中的日志 GB/s 不能作为 NVMe durable commit 吞吐。全系统改善还包含 Early Lock Release 和 flush pipelining，不能全部归于并行日志填充。[§6.1–6.3](https://www.vldb.org/pvldb/vol3/R61.pdf#page=6)。

**对 sokv 的推断：** 最贴近当前瓶颈的步骤是把重编码、校验和压缩移出 `w.mu`，保留单一有序 WAL。可先分配逻辑 LSN，并行构建完整记录，按完成的连续前缀交给现有块打包器；不必第一步就实现论文的 consolidation array 或多份日志。

这里不能机械地把 `encodeRecord` 挪到 `Lock` 之前：pageLSN 参与页镜像和校验，压缩后长度才决定物理位置。必须明确逻辑编号与物理偏移的关系，以及编码失败、取消、关闭和背压时如何处理已分配但未完成的编号。已确认 commit 的记录必须处于完整、已持久化的前缀。页面发布和 WAL-before-data 也要继续受正确水位约束。

暂不直接移植 Early Lock Release。提早释放事务锁与提早向调用者确认成功是不同动作，前者仍需处理持久性依赖；减少日志 mutex 持有时间不需要改变用户事务语义。

## 2. Rethinking Logging：记录变化，避免对每次变化做整页通用压缩

**论文：** Michael Haubenschild 等，*Rethinking Logging, Checkpoints, and Recovery for High-Performance Storage Engines*，SIGMOD 2020。[作者原文](https://db.in.tum.de/~leis/papers/rethinkingLogging.pdf)，[出版记录](https://doi.org/10.1145/3318464.3389716)。重点 §2.1、§3.1–3.2、§3.4、实现部分的 “Log Compression” 及 §4。

**论文结论：** 页导向日志可以用 page ID 定位页面，再描述页内修改；恢复仍能按页组织。其编码复用重复的 page/transaction ID，并仅保存更新属性的前后值，不使用 LZ4 这类通用压缩来压缩所有记录。文中这两种编码减少了约 30% 的 TPC-C 日志量。连续 checkpoint 根据日志增长推进，以平滑刷脏并约束恢复工作。[§2.1、§3.4 和实现部分](https://db.in.tum.de/~leis/papers/rethinkingLogging.pdf)。

**证据限制：** 实验为 16 KB 页、24 核/48 线程 Xeon、真实 Optane PMem 和 NVMe 数据盘；§4 明确所有实验有效隔离级别为 read uncommitted。主设计先把 WAL 持久化到 PMem/电池保护内存，之后批量转存 SSD。§3.2 也讨论普通 DRAM 搭配 group commit 的变体，因此思路并非只能用于 PMem；但是低延迟提交和整系统倍数不能外推到仅有 O_DIRECT NVMe、带当前 MVCC 语义的 sokv。[§3.1–3.2、§4](https://db.in.tum.de/~leis/papers/rethinkingLogging.pdf)。

**对 sokv 的推断：** 普通叶页插入、版本槽插入、head 指针替换可以分别记录少量参数；复杂的 split/merge、初始化和必要的恢复基底仍使用完整镜像。小日志不再反复包含页内所有旧内容，可能同时减少 WAL 字节、CPU 和复制量。应分项测量，不能将论文中的 30% 直接用于本项目。

这仍可保持 ARIES：保留事务 prevLSN、页 pageLSN、undo/CLR、幂等 redo 及结构变更的系统动作规则。版本插槽不能因压实而让旧日志指向另一条记录；页复用需要可靠地区分页身份和代次。也不能随意把同一页的多条历史日志合并掉，除非证明不会破坏未提交事务的撤销及恢复。

### 小日志必须配套 torn-page 保护

完整页镜像不只是压缩对象，也是修复页写入被中断时的恢复材料。PostgreSQL 官方文档说明：部分完成的页写入会混合新旧内容，仅有行级 WAL 不足以重建；其做法是在 checkpoint 后首次修改时保留整页镜像，再使用较小日志。[官方 `full_page_writes` 说明](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-FULL-PAGE-WRITES)。

**对 sokv 的推断：** 可以研究“可重建的完整页基底 + 后续增量”，但不能直接照搬 PostgreSQL 的 checkpoint 时间点。sokv 的 fuzzy checkpoint、脏页 recLSN、WAL recycle 和版本回收必须共同保证：对每个可能撕裂的数据页，恢复需要的基底及后续记录仍然存在；只有确认不再需要它们才可回收。页校验和只能识别损坏，pageLSN 也不能单独重建破损页。若改用 double-write 或其他保护，也必须计入额外写入后重新比较。

## 3. B-Trees Are Back：固定页内布局可以继续优化

**论文：** Marcus Müller、Lawrence Benson、Viktor Leis，*B-Trees Are Back: Engineering Fast and Pageable Node Layouts*，SIGMOD 2025。[可访问的作者原文](https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrees-are-back.pdf)，[出版记录](https://doi.org/10.1145/3709664)。重点 §2、§3.1–3.4、§4、§7。

**论文结论：** 基本布局是排序的槽目录加页内记录堆，移动槽位不必移动整个记录。Fence 决定的公共前缀在普通插入时不变；槽中存短 key head，减少访问完整 key 的次数。另一种叶布局允许无序插入、扫描时再排序。前缀压缩和 heads 分别改善密度及 CPU 局部性；heads 本身占用额外空间，效果取决于 key 分布。[§2–4](https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrees-are-back.pdf)。

**证据限制：** §4–6 是单线程内存实验，使用约 300 MB 数据、8 B payload，比较整数、URL 和 Wikipedia 标题，5 次取中位数。§4.2 的 heads 对 lookup/insert 提升范围为 16–64%，同时增加空间。§7.2 的 Samsung 980 PRO、256 线程实验测的是 lookup；论文没有提供与 sokv 等价的 ARIES、MVCC、durable commit 写入结果。这些是索引布局证据，不是完整持久 KV 的承诺。[§4.2、§7](https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrees-are-back.pdf)。

**对 sokv 的推断：** 优先减少整页克隆后的逐记录编码，以及版本页每次插入的全量重排；在固定 8 KiB 页中维护稳定槽位、已用空间和碎片，只有空间不足时压实。再用实际业务 key 分布判断 fence prefix/head 是否值得其元数据成本。论文支持固定页，页内记录可以变长，这与用户已经放弃的非固定节点大小不同。

不能把“页内修改”理解成直接修改读线程正在访问的对象。若保留不可变发布视图，先考虑减少多次复制、使用紧凑槽目录和延迟构建；若更改读写同步机制，必须单独证明快照读取和内存生命周期安全。Fingerprint 无序叶需要维护范围扫描顺序，dense leaf 依赖特殊 key 分布，均不宜作为第一步。

## 4. Contention and Space Management：提前分裂只处理真正的页热点

**论文：** Adnan Alhomssi、Viktor Leis，*Contention and Space Management in B-Trees*，CIDR 2021。[原文，§3–5](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper21.pdf)。

**论文结论：** Contention Split 对争用严重但尚未装满的页提前分裂，将同页不同热点记录分开；XMerge 延迟合并邻页恢复空间利用率。实验使用 16 KiB 页、64 核/128 线程、4 块 Huawei NVMe。§5.1 的 100-warehouse TPC-C 放在可容纳全部数据的内存池中，未优化版本在约 60 线程后停止扩展，提前分裂恢复扩展性；低争用工作负载的额外开销最多 1.1%。不能据此称其为 NVMe durable commit 加速比。[§3、§5.1](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper21.pdf)。

**对 sokv 的推断：** 符合“不同 key 尽量允许并发写”的目标，但须先确认等待发生在同一个叶页 latch，而非 WAL mutex、版本分片锁或真正的同 key 冲突。固定 8 KiB 页可以使用该策略；当多个事务更新同一 key 时，分裂没有帮助。

实现时还要防止把热点叶分裂成大量稀疏页后扩大缓存和 WAL 成本。应以采样等待和不同 key 分布驱动，使用冷却期；结构变更必须兼容右链、父分隔键、旧读视图及恢复。XMerge 的空间收益不等于总数据库收益，因为 sokv 的 value 主要在独立版本页；本轮不把主动合并列为首项。

## 建议的落地顺序与验收

1. **先做单一 WAL 的并行构建实验。** 分别记录编码 CPU、`append` 锁等待、待发布前缀长度、bytes/op、durable commits/s 和 p50/p99。不要同时换日志格式、页格式和同步策略，否则无法归因。
2. **再做小日志及页基底协议。** 先写清 checkpoint/recycle 正确性条件，再实现一两个常见页操作。比较 WAL 字节和 CPU，并验证 split、事务撤销、CLR、长快照及页复用。故障注入覆盖写入撕裂、完整记录前缀后的损坏尾部、刷页与 checkpoint 交错、回收边界；正常关闭后 reopen 不足以验证这些性质。
3. **随后优化增量页布局。** 测 16 B key + 小 value、大 value、随机/顺序插入和热点更新，关注整页编码次数、memcpy 字节、分配及 GC。保持同样的内存预算和 8 KiB 页。
4. **最后按热点证据评估提前分裂。** 比较随机分散 key、同页不同 key、同 key 三类。连续递增 key 容易集中在最右叶，不能仅因 key 不重复就称为“完全独立叶并发”。

所有 A/B 都维持相同 durable commit 规则、MVCC 语义、数据集、缓存预算和并发度。I/O worker 数、QD 和 group-commit 等待时间分别控制；吞吐提高而 p99 大幅上升应显式报告。PMem、关闭日志、降低隔离级别或只读 SSD 的论文结果不进入持久写入性能对比。

## 当前版本实测：2026-12-03

本节为本次重新运行的结果，不是复用旧报告，也没有实施论文优化。引擎基线 `513323685ba75ebdf7d81397182e18bbbe214992`；Apple M1 Pro（10 核、32 GiB），macOS 27.0.1 arm64，Go 1.25.0，`CGO_ENABLED=0`。无 profile 的吞吐样本先独立顺序执行，再单独采样 CPU/heap/mutex；没有同时跑其他测试或构建。

### 空间和无采样吞吐

| 测量 | 工作量与配置 | 三个样本 | 解释 |
| --- | --- | --- | --- |
| 小记录 WAL | 单悲观事务，1024 条；16 B key + 100 B 确定性伪随机 value；2048 帧 | 全部 4,644,864 B，即 4,536 B/条 | 逻辑数据 118,784 B，WAL / logical = **39.10×** |
| 小记录新分配页 | 同上，排除初始化；提交并 flush 后统计 | 全部 196,608 B，即 192 B/条；5 次 split | 数据分配 / logical = 1.66×；版本槽页已改善空间密度 |
| 小记录写入 | 单事务 8192 条，同样 key/value/2048 帧；包含最终 durable Commit | 78,081 / 77,094 / 76,201 ns/op | 中位数 **77.094 µs/条**；包含生成 key/value 的成本 |
| 小记录内存分配 | 同一无 profile 基准 | 85,649 / 83,003 / 82,989 B/op；均 26 allocs/op | 中位数 **83,003 B/条** 是累计堆分配，不是每条常驻内存 |
| 并发 durable 单条事务 | 32 个 writer；每轮 4096 次事务；8 B key、4 KiB value；256 帧；4 workers / requested QD 256；group delay 200 µs | 3,087 / 3,105 / 3,032 commit/s | 中位数 **3,087 commit/s**；每次 Commit 等待 WAL 持久化 |
| 上述事务 WAL force | 同上 | 0.05615 / 0.05640 / 0.05615 force/op | 已有 group commit，不能把它当成待实现的优化 |

小记录两项测试的 group delay 为 1 µs，配置请求 QD 32、默认 4 个数据 I/O worker。8192 条事务的 force/op 为 0.0006104 / 0.0007324 / 0.0007324，约 5–6 次 force/事务。所有测试 `FlushInterval=1h`、自动 Vacuum 关闭；达到脏页阈值或缓存压力仍会触发清理。小记录吞吐的事务大小与上一轮 1024 条不同，不据此计算跨版本加速比。

这里的 WAL 数量是**主机 WAL 文件增长**，不是 NAND 写放大或数据页累计刷写量。32 writer 使用不同但递增的 key，会形成最右叶页热点，不能解释为不同叶页完全无竞争。Darwin 使用 `F_NOCACHE`、原生 AIO、`F_FULLFSYNC`；数据文件原生窗口最多 4 × 16，请求 QD 256 不代表实测硬件 QD 256。这些短测试不代表 Linux NVMe 稳态吞吐，没有测 p99 或设备垃圾回收阶段。

### 单独的诊断采样

| 采样 | 结果 | 可支持的判断 |
| --- | --- | --- |
| 小记录 CPU：8192 条 × 5，进程累计 CPU 样本 2.91 秒 | `encodeRecord` cumulative **41.92%**；其中 `flate.Writer.Close` cumulative **31.27%**；`encodePageRuns` cumulative 8.93% | WAL 编码/压缩是本负载的重要 CPU 成本；这些调用存在包含关系，比例不能相加 |
| 同组 heap `alloc_space` | `encodePage` flat 19.29%；key slice clone flat 14.02%；`encodePageRuns` flat 9.87%；`packVersions` flat 4.95% | 减少反复建页、复制和重打包有代码与分配采样依据 |
| 并发 durable mutex：8192 次 × 2，32 writers，采样率 1 | `wal.append` cumulative **81.86%**；叶页 release 路径 15.44% | 全局 WAL 临界区是优先排查对象；不是单纯增加数据文件队列数能解决的 |

mutex 的分母是所有 goroutine **累计的采样等待**（约 37.36 秒），不是 5.41 秒墙钟时间，也不是 CPU 时间。采样覆盖进程的初始化和关闭，不能视为只含被计时的 Put；吞吐数字取前面的无采样测试。小记录 CPU 中还有明显的运行时内存管理成本，这里没有据此声称一个精确的 GC 墙钟占比。

`flate.Writer` 已通过 `sync.Pool` 复用；问题是每次镜像仍需执行压缩，并非每次 Put 必然新建一个压缩器。`Put` 丢弃返回旧 value，但 `apply` 仍调用 `visible`；`lockManager.release` 每次遍历所有 64 个 shard。这两项也是源码中可精简的路径，但本次采样没有证明它们是首要瓶颈。

### 复现与原始产物

在同一提交执行现有基准即可；不需要修改测试代码：

```sh
export CGO_ENABLED=0
export GOCACHE=/private/tmp/sokv-go-cache
export GOFLAGS='-mod=readonly -buildvcs=false'
go test -tags research -run '^TestResearchSmallRecordFootprint$' -count=3 -v
go test -tags research -run '^$' -bench '^BenchmarkResearchSmallRecordWrites$' -benchtime=8192x -count=3 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkIOScalingKVWrite$/^workers=4$/^qd=256$' -benchtime=4096x -count=3 -cpu=8 -benchmem
```

本次实际先 `go test -c -tags research` 编译，再用 `-test.*` 参数执行二进制，完整命令、耗时和退出码在 `commands.json`。原始目录 `/private/tmp/sokv-write-research-m4t08gy2` 保留了 `metadata.json`、全部样本、基准二进制、`.cpu` / `.mem` / `.mutex` 文件和 `pprof` 文本。`small-cpu-cumulative.txt` 提供 CPU cumulative 统计。所有数据库 fixture 路径记录在测试输出中，未删除文件或修改系统配置。
