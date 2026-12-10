# 数据库页分配与空间回收调研

调研日期：2026-12-11。

后续选择：采用简单无序 freelist；已实现的范围与验证见[实现说明](freelist.md)。下文保留调研时的基线和其他候选，不表示所有建议都已落地。

本文区分三件事：**找可用页、证明页可以安全复用、把已删除数据真正变成可用空间**。更换 freelist 数据结构只直接影响第一件事；持久化分配状态与恢复协议影响第二件事；MVCC 清理、树节点整理影响第三件事。

本文的产品部分来自官方文档、工程文章和源码，不能视为学术论文或 sokv 性能验证。以下“对 sokv 的建议”是面向固定 8KiB 页、MVCC、ARIES、多 Bucket 并发写的工程推导。

## 本次对照的 sokv 基线

基线为 `codex/bucket-buffer-pools` 工作区的当前实现（基于 `05d6ff9`，含未提交的 Buffer Pool 实验与回退），不是声称远端 main 已有本次建议。

- [`blink.go`](../blink.go) 的 `treeStorage.alloc()` 从共享 `free []uint64` 栈取页，栈空时增加 `next`，每次先经过 `freeMu`。各 Bucket 共享文件页号空间。
- [`versions.go`](../versions.go) 已有 16 个版本页分片，每个用 128 个、间隔 64 字节的 free-space bins 查找可容纳小版本的页。这属于页内空间搜索，和整页 freelist 是两件事。
- [`vacuum.go`](../vacuum.go) 当前先扫描树剪枝，再处理 retired 对象，必要时做可达性 sweep；整页回收先写并持久化 `logReclaim`，再公布给 free 栈。它已经有安全回收基础，但候选发现仍有大范围扫描。
- [`restart.go`](../restart.go) 的 clean-restart 路径保存 free、版本页空间索引和 retired 等状态；记录过大时不生成快速重开标记。[`engine.go`](../engine.go) 的普通恢复路径仍遍历可达页，以重建分配状态和处理遗留分配。

因此，应分别衡量“减少恢复扫描”“缩短回收积压”“降低分配锁竞争”。当前 free 栈的取页本来就是 O(1)，换一种结构不能仅凭复杂度宣称更快。

## 学术论文

下面四篇是数据库研究；第五篇是可借鉴并发组织方式的操作系统研究。它们解决的是不同层次的问题，可以组合，不能直接用吞吐数字相互排名。

### 1. LLAMA：逻辑页号与物理位置分离

Justin Levandoski、David Lomet、Sudipta Sengupta，*LLAMA: A Cache/Storage Subsystem for Modern Hardware*，PVLDB 6(10)，2013。

**论文机制。** 用 mapping table 将逻辑 PID 映射到缓存或磁盘位置，刷盘采用 log-structured 写入；清理旧区间时搬走仍有效的页。Allocate/Free 属于 system transaction，PID 复用受 epoch 保护。恢复先加载 mapping checkpoint，再重放后续存储日志，并从映射表重建空闲 PID。[原文 §§2.2–2.3、4.3、5.4、6](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/llama-vldb2013.pdf)

**对 sokv 的判断。** 这是允许页面搬迁、集中整理空间的一条完整路线，但需修改当前 `pageID * 8192` 的定位方式、缓存身份、刷盘与恢复协议，属于高成本重构。清理还会复制有效数据，产生写放大。可先借鉴“持久状态与搜索结构解耦”，不建议为解决启动扫描而整体移植 LLAMA；2013 年硬件上的实验也不能证明它在今天 NVMe 上更快。

### 2. Deferred Action Framework：把回收变成有顺序的任务

Ling Zhang 等，*Everything is a Transaction: Unifying Logical Concurrency Control and Physical Data Structure Maintenance in Database Management Systems*，CIDR 2021。

**论文机制。** NoisePage 把维护动作放入带时间戳的队列，等早于该时间戳的事务退出后执行。通过重复 deferral 处理“先剪枝、后销毁容器”等依赖，并研究批处理与事务工作线程协助维护。实验对象采用内存存储；它没有直接提供 sokv 所需的磁盘页回收日志协议。[原文 §§3–5](https://www.vldb.org/cidrdb/papers/2021/cidr2021_paper06.pdf)

**对 sokv 的判断。** 很适合借鉴到删除、旧版本、DropBucket 的候选发现：在产生垃圾时登记任务，再按预算处理，减少靠全库扫描重新发现垃圾的需求。**任务持久化是本项目需要另行设计的扩展**：候选、脱链、等待引用退出、释放四个阶段须可恢复且幂等，检查页/对象身份以防页号复用后的陈旧任务误删新对象。仅把内存闭包放队列，无法解决崩溃后的恢复问题。

### 3. Steam：比“等最老事务结束”更精确的版本剪枝

Jan Böttcher、Viktor Leis、Thomas Neumann、Alfons Kemper，*Scalable Garbage Collection for In-Memory MVCC Systems*，PVLDB 13(2)，2019。

**论文机制。** 根据活跃快照精确判断版本可见区间，在更新版本链时顺便剪枝；线程局部事务列表及缓存减少维护开销。它能跳过单一最老快照水位的限制，剪掉中间无人需要的版本。但论文将版本存放在事务 undo 中，**链上摘除与释放其内存并非同一时刻**。[原文 §§3、4.2–4.3](https://www.vldb.org/pvldb/vol13/p128-bottcher.pdf)

**对 sokv 的判断。** 例如四个已提交版本时间为 10、20、30、40，活跃快照只有 15、45：它们分别需要 10、40，20、30 可成为剪枝候选。这个简化例子只说明可见性；实际释放还受并发引用和恢复保护。sokv 可研究有界的更新时剪枝，减少热点链积压；但 packed page 只有部分槽位空闲时，仍不能把整页归还分配器。冷数据也需要队列或后台补充处理。

### 4. XMerge：把页内碎片整理成真正的空闲页

Adnan Alhomssi、Viktor Leis，*Contention and Space Management in B-Trees*，CIDR 2021。这篇已在[此前 NVMe 笔记](nvme-btree-paper-notes.md)讨论过，本次重新核验其空间回收部分。

**论文机制。** 将一组相邻兄弟节点的记录重排，从 X 页装进 X−1 页。它可配合 Buffer Pool 压力触发，只合并已经驻留的兄弟页，避免为了整理主动读入冷页。论文实验使用 16KiB 页，其 LeanStore 基线尚无事务隔离，因而结果不包含 sokv 的完整 MVCC/ARIES 成本。[原文 §§4、5](https://www.vldb.org/cidrdb/papers/2021/cidr2021_paper21.pdf)

**对 sokv 的判断。** 适合解决“大量删除后，树里还有很多低占用页”，仍可保持固定 8KiB 页；它处理的是页内碎片，而不是查找既有空闲页。移植需要处理父节点、B-link 右链、范围边界、旧读者和 WAL 原子性。版本数据另存时，仅合并树节点不会自动压紧版本页。应作为独立阶段，与分配器改造分别测量。

### 5. LLFree：分层位图与局部预留（相邻领域）

Lars Wrenger 等，*LLFree: Scalable and Optionally-Persistent Page-Frame Allocation*，USENIX ATC 2023。

**论文机制。** 研究 OS 内存页框分配，用紧凑位图、层次计数和 per-CPU 预留减少共享状态争用；持久模式把底层状态放入 NVRAM，上层摘要可重建。其无日志持久性依赖相应内存硬件条件，不能直接套用到 NVMe 文件。[原文 §3.2](https://www.sra.uni-hannover.de/Publications/2023/llfree-atc23/wrenger_23_atc.pdf)、[会议记录](https://www.usenix.org/conference/atc23/presentation/wrenger)

**对 sokv 的判断。** 可以借鉴“共享空闲区 + 少量有上限的局部批次”，先减少每次分配都访问 `freeMu` 的频率，再决定是否需要更复杂的原子位图。Go 的 goroutine 会迁移，不宜直接照搬 CPU-local 假设；可按固定 allocator shard 管理。批次剩余页必须能归还、崩溃后可恢复，分配状态仍需 WAL。论文的内存分配加速数字不代表 sokv 写入收益。

## 产品实现：四种值得参考的组合

| 系统 | 主要管理结构 | 重点解决的问题 | sokv 可借鉴的部分 |
| --- | --- | --- | --- |
| InnoDB | extent 位图、segment 空闲列表、fragment pages | 大对象局部性与小对象空间利用率 | 小 Bucket 逐页分配，大对象按需领取批次 |
| SQL Server | GAM/SGAM、PFS、IAM | 分配状态、页内空间、对象归属分别管理 | 持久化分配图与可重建搜索摘要分层 |
| WiredTiger | 按地址和大小索引的 extents、checkpoint 列表 | 变长块匹配、合并空洞、安全复用旧块 | retired 与 available 分离；连续空洞用区间表示 |
| LMDB | 以事务号组织的 freeDB、reader table | 旧快照仍可见时延迟页面复用 | 持久化待回收批次与可解释的回收水位 |

表中机制的来源及限制见下面各节。

### InnoDB：小 segment 用零散页，大 segment 用 extent

**机制。** InnoDB 每个索引有叶子与非叶子两个 segment。小 segment 先逐页分配，增长后分配整 extent；在 8KiB 页配置下，一个 extent 是 **128 页、1MiB**，并非通常按 16KiB 页介绍时的 64 页。删除记录还要等待 purge 满足回滚和一致性读约束，空间才可能被释放。[MySQL 8.0 File Space Management](https://dev.mysql.com/doc/refman/8.0/en/innodb-file-space.html)

手册常见的“前 32 页”不宜作为所有页大小下的固定阈值：MySQL 8.4.0 源码的 `FSEG_FRAG_LIMIT` 由 `FSP_EXTENT_SIZE / 2` 推导。[固定版本阈值定义](https://github.com/mysql/mysql-server/blob/mysql-8.4.0/storage/innobase/include/fsp0fsp.h)

XDES 是磁盘上的 extent 描述信息，包含状态与页位图；共享 fragment extents 可以向不同 segment 提供单页。MySQL 8.4.0 的 `xdes_set_bit()` 使用 mini-transaction 的 `mlog_write_ulint()` 修改位图，`fseg_alloc_free_page_general()` 获取 tablespace latch 后操作 segment 元数据。因此它属于受恢复协议保护的分配状态，并不只是丢失后重新扫描即可的空间提示。[官方 XDES 工程文章](https://dev.mysql.com/blog-archive/extent-descriptor-page-of-innodb/)、[MySQL 8.4.0 分配源码](https://github.com/mysql/mysql-server/blob/mysql-8.4.0/storage/innobase/fsp/fsp0fsp.cc)

**代价与 sokv 建议。** extent 归属和预留可减少跨对象混杂，但也可能让某 Bucket 手里有空页，其他 Bucket 却只能扩文件。对于约 1,000 个 Bucket，不宜创建时就给每个 Bucket 保留大 extent。可采用“共享空闲区 + 有上限的局部分配批次”，空闲时归还批次；这是分配器局部性，不要求拆分 Buffer Pool。分配元数据仍需同步和 WAL，不能把 segment 等同于无锁分配。文件中的连续页也不保证 SSD 内部物理连续，NVMe 收益必须实测。

### SQL Server：把空闲、页内容量和对象归属分开

**机制。** SQL Server 使用 8KiB 页、每 extent 8 页。GAM 标记空闲 extent，SGAM 标记仍有空页的 mixed extent；PFS 用每页一个字节记录分配状态和粗粒度占用率；IAM 记录 allocation unit 的 extent 归属。GAM/SGAM 每组覆盖约 4GiB，PFS 按 8,088 页间隔设置。PFS 的页内空闲空间分类主要用于 heap 与 LOB；B-tree 的插入位置由 key 决定。[Pages and Extents Architecture Guide](https://learn.microsoft.com/en-us/sql/relational-databases/pages-and-extents-architecture-guide?view=sql-server-ver17)

**持久化与并发。** 官方事务日志文档明确将每次 extent/page 分配和释放列为日志操作。分配图不能像缓存提示一样随意遗失。[Transaction Log Architecture](https://learn.microsoft.com/en-us/sql/relational-databases/sql-server-transaction-log-architecture-and-management-guide)

紧凑位图也可能成为锁热点。Microsoft 对 tempdb 的工程说明指出，旧版本的 GAM update latch 会让分配线程排队；SQL Server 2022 加入 GAM/SGAM 并发更新，不能把旧版本瓶颈当作现版本的固定行为。SQL Server 2016 起，用户库和 tempdb 默认更偏向 uniform extents，mixed allocation 的适用范围也有版本差异。[SQL Server 2022 官方并发改进说明](https://www.microsoft.com/en-us/sql-server/blog/2022/07/21/improve-scalability-with-system-page-latch-concurrency-enhancements-in-sql-server-2022/)

**对 sokv 的建议。** 可以分别设置：权威 allocated/free 位图、页内可用字节摘要、Bucket/用途归属。后两项的粒度与必要性应单独决定，不必复制四种 map。分区位图和局部领取批次可作为降低共享分配锁频率的候选，但同一位图页的 WAL、刷盘和 latch 仍可能竞争。IAM 式归属信息有利于定位 Bucket 的页面范围；只有满足 MVCC、恢复与共享页面约束，整批释放才安全。

### WiredTiger：区间双索引，加上 checkpoint 生命周期

**机制。** WiredTiger 采用 no-overwrite 的磁盘块写入，块大小是 allocation unit 的整数倍。extent 以 `(offset, size)` 表示连续区间；`alloc`、`discard` 按地址排序，`avail` 另有按大小排序的 skiplist。前者支持邻接区间处理，后者支持 best-fit；`block_allocation` 可配置 `best` 或 `first`，默认 `best`。[Block Manager 11.3.0](https://source.wiredtiger.com/11.3.0/arch-block.html)、[WT_SESSION 配置参考](https://source.wiredtiger.com/develop/struct_w_t___s_e_s_s_i_o_n.html)

**持久化与恢复。** `discard` 不能直接当作 `avail`：仍被保留 checkpoint 引用的旧块不能覆盖。核对的 `mongodb-8.0` 源码快照为 `4da7387f855f50ff9957af31f0858a7d11d08818`。其中 `__wt_block_checkpoint_resolve()` 要等上层将 checkpoint 信息写到稳定存储后，才在 `live_lock` 下把 `ckpt_avail` 合并进真正可分配的列表；打开 checkpoint 则加载已保存的 avail list。[固定版本 block_ckpt.c](https://github.com/wiredtiger/wiredtiger/blob/4da7387f855f50ff9957af31f0858a7d11d08818/src/block/block_ckpt.c)

持久化空间列表避免的是“为找空洞而遍历所有业务页”；整个数据库的异常恢复仍可能涉及 checkpoint 与日志重放，不能据此宣称恢复总是常数时间。[官方 Checkpoint 架构文档](https://source.wiredtiger.com/develop/arch-checkpoint.html)

**代价与 sokv 建议。** 双索引要付出节点和更新维护成本；`live_lock` 也表明 skiplist 不自动意味着无锁。sokv 若始终分配单个 8KiB 页，所有候选大小相同，按大小做 best-fit 没有同等价值；若分配连续 overflow 页或大批页，区间长度索引才更有意义。优先借鉴“连续空洞压成区间”和“待回收、可分配分开持久化”，不必把现有 ARIES 引擎改成 no-overwrite。

### LMDB：把释放年代写进内部 freeDB

**机制与恢复。** LMDB 0.9.33 的 `mdb_freelist_save()` 以事务号为 key，将该事务释放的页号列表写入内部 freeDB；`mdb_page_alloc()` 配合 `mdb_find_oldest()`，避免使用释放年代仍过新的记录。正常持久化路径先写数据页并同步，再更新元数据，freeDB 与业务树随同一个提交状态发布。[LMDB 0.9.33 mdb.c](https://github.com/LMDB/lmdb/blob/LMDB_0.9.33/libraries/liblmdb/mdb.c)

LMDB 使用 copy-on-write 和单写事务，长期读事务会阻止较新释放页复用，导致文件增长。这与“删除后没有立刻复用”是否属于 bug 必须分开判断。[LMDB 官方接口及架构说明](https://github.com/LMDB/lmdb/blob/LMDB_0.9.33/libraries/liblmdb/lmdb.h)

**代价与 sokv 建议。** 可借鉴按回收年代组织持久化批次，在推进安全水位时批量释放，减少逐页查询；同时暴露最老快照和阻塞回收的页数。freeDB 自身也需要空间，提交期间维护它可能继续产生待释放页，代码专门处理了这个自引用问题。sokv 是多写 + ARIES，不能直接把“最小 begin transaction ID”当作唯一安全条件：还需考虑提交/回滚、旧版本可达性、读者或 pin 对页面的引用，以及 WAL 对新旧页面身份的解释。

## 对 min-heap、位图与区间树的选择建议

下面是数据结构与需求的对应关系，不是某产品的性能结论。

| 需求 | 较直接的结构 | 局限 |
| --- | --- | --- |
| 优先取最小 page ID | page ID min-heap | 单次取最小通常为 O(log F)；不直接表达相邻空洞或安全回收年代 |
| 任意取一个固定大小空闲页 | freelist/栈，或分层位图 | 栈不保证地址顺序；位图需摘要/游标避免每次从头扫 |
| 找连续 N 页、合并相邻空洞 | 地址有序区间 + 长度索引 | 元数据和双索引维护更复杂；高度碎片化时区间很多 |
| 找一个能放 K 字节记录的已有页 | 分桶或最大值聚合的空间摘要 | 解决页内容量，不应独立授权整页覆盖 |
| 判断旧页何时可复用 | 按回收年代分批 + 读者/恢复安全水位 | 水位推进不替代 unlink、日志和引用检查 |

其中 F 是当前空闲页数量。最小 page ID 堆对“优先填前面的洞”有明确价值，换成 bitmap 未必更快；但持久化位图/区间表可以将恢复依据与内存搜索算法解耦。可以在磁盘保留权威状态，在内存按负载选择摘要、批次或堆，避免把磁盘格式绑定到某个堆布局。

### 200GiB 文件的元数据量级

这是按 8KiB 页计算的容量估算，不是实测内存占用：200GiB 有 26,214,400 页。每页 1 bit 的占用位图原始载荷为 3.125MiB，2 bit 为 6.25MiB；若全是空闲页，逐页保存 uint64 ID 的原始数组为 200MiB，若仅 10% 页空闲则为 20MiB。位图还需要页头、摘要、锁等，回收年代/队列也另占空间；稀疏 freelist 或连续区间压缩可能更省，不能只比较最坏情形。

这里的主要吸引力是元数据更容易分页、限制驻留规模和按需加载。即使不用业务树全扫，恢复仍有 WAL 重放等成本，不能承诺 O(1) Open。填补文件中部空洞也不等于缩小文件；归还尾部空间、打洞或搬迁整理是另一个问题。

## 面向 sokv 的候选次序与验证边界

1. **先解决恢复依据。** 将分配/回收状态分页持久化并纳入 WAL，记录仍待满足安全条件的回收工作。正常与异常启动都从 checkpoint + 必要日志恢复元数据；全树扫描保留为校验/修复路径。是否能真正取消启动扫描，必须由现有分配、回滚、重放协议的完整覆盖证明。
2. **再降低在线分配争用。** 分区维护空闲区，用有上限的线程/工作组批次摊薄共享锁，而非给每个 Bucket 永久划走大量页。先测 allocator 等待比例，再决定批次规模。
3. **分别治理页内碎片和 MVCC 回收滞后。** 持久化 free map 不会自动把仍在树中的旧版本或稀疏节点变成空闲页；需要有界 GC、候选页目录，必要时再研究节点合并/整理。

建议对比的不只是写入吞吐，还包括异常重开耗时、重开读取字节数、WAL 字节/操作、分配锁等待、总文件尺寸、pending 与 available 页数。场景至少覆盖“批量删除后崩溃重开”“长读事务跨过删除”“单文件 1,000 Bucket 并发增长”“磁盘接近容量上限”。发布更快的数字之前，必须注入分配、unlink、回收日志、页复用与 checkpoint 各边界的崩溃，检查无重复分配、无可见旧版本被覆盖、无永久泄漏。

这些结构只构成候选方案；本次调研没有实现新的分配器，也没有获得 sokv 吞吐提升数据。WiredTiger 的架构文档自身声明不与代码同步更新，因此关键复用顺序另用固定源码快照核验；SQL Server 的 tempdb 并发文章用于说明元数据热点，不把其测试数字外推到 sokv。
