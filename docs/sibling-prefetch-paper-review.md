# B-link 多页预取：论文核验与 sokv 适用边界

调研日期：2026-12-11。本文是论文原文核验和工程分析，不是性能实测结果。

后续已完成可选实验实现与 190 个正式样本，见 [实现与限制](scan-read-ahead.md) 和 [性能报告](../benchmarks/read-ahead/README.md)。冷叶遍历有提升，完整业务收益较小，短 LIMIT 与并发 SQL 有退化，已按用户决定撤回运行时代码，研究和实测记录保留。

## “四个兄弟 key”对应什么

本轮尚未找到同时满足“每个节点记录固定四个右兄弟”和“在现代 SSD 上验证”的原文，不能据此确认用户记忆中的论文名称。不过，提前取得多个叶页地址、并行提交读取以打断单一右链依赖，确实有明确的研究依据。最接近的来源是 *Modern B-Tree Techniques*、*Fractal Prefetching B+-Trees* 和 *PIO B-tree*；它们没有把预取窗口固定为四。

经典 B-link 的两个概念要分开：`high key` 是当前页的路由上界，`right link` 是同层右邻页的地址。前者用于发现父路由已经落后于并发分裂，后者让搜索继续向右纠正。并行发起页面读取需要的是多个 page ID / pointer，仅有四个 key 并不能直接生成四个读请求。[Lehman–Yao，1981，§3，pp. 655–657](https://cs.stanford.edu/people/chrismre/cs345/rl/blink.pdf#page=6)

## 原始研究证据

| 来源 | 原文位置 | 可核实的机制 | 与本任务的区别 |
| --- | --- | --- | --- |
| Goetz Graefe，*Modern B-Tree Techniques*，2011 | §2.3，印刷 p.218；PDF p.19 | 仅依赖邻页指针的扫描最多提前取得一个后续页；父/祖父节点提供多个子页地址，可支持多个异步请求 | 综述，没有规定四个兄弟，也不是该优化的 NVMe 消融实验 |
| Chen 等，*Improving Index Performance through Prefetching*，SIGMOD 2001 | §2、§3 | 通过预取多个 cache line 构造较宽内存节点；通过叶指针数组提前取得多个叶节点 | 主要实验对象是 CPU cache / DRAM，不可将其加速倍数当作 SSD I/O 收益 |
| Chen 等，*Fractal Prefetching B+-Trees: Optimizing Both Cache and Disk Performance*，SIGMOD 2002 | §2.2 / Figure 2，PDF p.3；§4.3.2–3，PDF pp.11–12 | 在叶父节点之间建立链接，把父节点中的已有子页指针作为 internal jump-pointer array；提前并行读取将要扫描的叶页 | I/O 实验使用 SCSI / SSA 磁盘阵列，不是 NVMe |
| Roh 等，*B+-tree Index Optimization by Exploiting Internal Parallelism of Flash-based Solid State Drives*，PVLDB 5(4)，2011（VLDB 2012 会议） | §2.3、§3.1.1–2，pp.288–290 | 从父节点提取查询涉及的子页地址，按 `PioMax` 分组，以 Linux native AIO 模拟 `psync` 批量提交、批量等待；范围查询复用 Multi Path Search | 是 SSD 实验，但采用较早一代设备；`PioMax` 是可调上限，文中讨论约 32，而非固定 4 |

原文链接：[Graefe 综述全文](https://notryan.com/pdf/modern_b_tree_techniques.pdf#page=19)、[pB+-Tree 作者全文](https://www.shimin-chen.com/papers/index_pf_final.pdf)、[fpB+-Tree 作者全文](https://www.shimin-chen.com/papers/fpbtree.pdf#page=3)、[PIO B-tree 正式论文](https://vldb.org/pvldb/vol5/p286_hongchanroh_vldb2012.pdf#page=4)。Graefe 文件是原文的公开镜像，内容不是博客转述。

fpB+-Tree 对页粒度预取特别处理范围终点，避免多读昂贵且不需要的页。其 DB2 实验报告范围扫描 2.5–5.0 倍加速，并为双向扫描在各层维护双向链接；这些链接需要在相关分裂、合并时调整。该实验证明“提前知道多个页地址”有价值，但不能预测 sokv 在单块 SSD 上能快多少。[fpB+-Tree，§2.2、§4.3.3](https://www.shimin-chen.com/papers/fpbtree.pdf#page=12)

## 为什么可能有效

这是对本项目的分析，而不是论文结果：

```text
单一右链：读 A → 知道 B 地址 → 读 B → 知道 C 地址 → 读 C

已有地址：从父节点取得 B、C、D、E
          同时提交 B/C/D/E → 按扫描顺序消费完成的页面
```

SSD 允许多个独立读取同时在途，但不能自动打破“先读 A 才知道 B 地址”的软件依赖。四页窗口能将地址已知的请求重叠起来；它既不是四个 I/O worker，也不等同于硬件 QD=4。跨请求、跨文件与其他业务的在途 I/O 还会叠加。

有希望获益的是低并发、跨多叶、叶页不在 Buffer Pool 的范围扫描。预取窗口大小需结合页处理时间、I/O 延迟及设备吞吐选择；四可作为首轮实验值，不能当成普适最优值。多个业务已经将设备打满时，再预取可能只增加排队、缓存污染和尾延迟。

对单 key 点查，兄弟页大多不会被访问；盲目读取四个兄弟会增加读放大。对批量点查，可以从多条独立搜索路径中提取地址并行读取，但那是批量查询优化，不能把它描述成同一个点查凭空获得四路并行。一个页内就结束的范围、`LIMIT 1`、缓存全热查询也可能只增加软件开销。

## sokv 中应该从哪里落地

调研时的代码状态：

- [`blink.go`](../blink.go) 的 `scanLimit` 先 `seek`，然后逐页读取 `p.right`；下页加载存在依赖链。内部节点已经保存 `keys` / `refs`，可以成为多页地址提示的来源。
- [`buffer.go`](../buffer.go) 的 miss 路径通过 `ReadAt(...).Wait()` 等待单页，尽管底层 API 已返回 Future。需要让多页请求在等待前真正提交，才有 I/O 重叠。
- [`scan_page.go`](../scan_page.go) 和 [`transactions.go`](../transactions.go) 收集叶子的 key/head 后，仍逐条执行 MVCC 可见性查询。真实 KV / SQL 扫描还要读取版本槽页、旧版本或 overflow；只加速叶页，端到端收益可能很小。
- [`scan_reverse.go`](../scan_reverse.go) 不维护磁盘左链，每个前驱叶通过根重新定位。正向右链实验不能自动代表反向 `ORDER BY ... DESC` 的收益。

建议先保留固定 8KiB 节点和唯一权威右链，利用已有父路由在扫描期间取得一个有界的未来页 ID 窗口。它们只用于预取，实际遍历仍按原有 high key / right link 规则进行。这样先验证“多请求重叠”是否有效，再决定是否值得给每个磁盘页添加更多兄弟字段。

如果把四个右兄弟做成始终精确的磁盘字段，在 A 与 B 之间插入一个分裂页时，A 之前多个节点的邻居窗口也可能需要修改；维护对象不再局限于分裂页与父节点。若允许这些字段变旧，它们应是非权威 hint：可以多读、少预取，不能据此跳过扫描页。此处的维护成本判断是对该设计的推导，不是声称上述论文已经采用这种固定四邻居格式。

## 正确性与资源限制

以下条件应独立于速度验收：

1. **分裂不能漏行。** 父页快照可能尚未包含刚产生的新叶，缓存的未来页数组更可能落后；数组不能替代权威扫描链。新页出现时，依靠现有右链补遍历。
2. **完成不能覆盖新数据。** 预取必须加入同一 Buffer Pool 的 loading 去重、页目录与发布协议，不能绕开它把陈旧磁盘映像写回已经被 writer 更新的 frame。
3. **生命周期必须闭合。** 事务 epoch 已保护相关旧引用，但异步任务若在事务关闭后继续执行，就不能继续借用该保护。应在释放 epoch 前收割请求，或显式持有等价保护；文件关闭同样要等待在途任务。
4. **预取内存计入预算。** 四张 8KiB 页是 32KiB 原始缓冲，还不包括解码结果；多扫描并发会累积。限制每扫描和实例总在途量，不能在 Buffer Pool 外无限持有解码页而仍声称遵守总页数限制。
5. **让需求读取先走。** 预取不应为了抢 frame 强迫前台刷脏；缓存紧张或清洁帧不足时应跳过可选预取。已经在缓存或 loading 的页应去重。
6. **保留可见性语义。** 只预取物理数据，仍通过原来的 MVCC 判断、快照与读己之写逻辑返回结果；取消、错误和短扫描退出都要收割资源。

[`epochs.go`](../epochs.go) 和 `bufferPool.view` 的现有注释说明了页号复用与读者寿命约束。新增预取必须延续这些约束，不能只因当前树没有节点合并而忽略版本页、Bucket 回收及 Close 的生命周期问题。

## 怎么判断落地有效

建议使用相同二进制的独立开关，比较无预取、窗口 1、4、8；持久性、缓存预算、数据与读写比例保持一致。窗口 1 可以区分“普通提前读一页”和“多地址并发读取”的贡献。

| 场景 | 要解决的问题 |
| --- | --- |
| 单棵大树、冷叶、低并发、长范围 | 地址依赖确实限制在途 I/O 时，预取能否改善吞吐与延迟 |
| 相同数据但全热 | 额外查父路由、分配与调度有无 CPU 回退 |
| `LIMIT 1 / 16 / 128` 及范围末端 | 多读了多少不需要的页，是否拖慢短查询 |
| 多扫描并发与热点点查并行 | 是否污染共享缓存、挤占需求读取，点查 P99 是否变差 |
| 仅遍历树叶与完整 KV / SQL 扫描分别测 | 叶页收益有没有被版本页读取、SQL 处理掩盖 |
| 正序、倒序分别测 | 不把正向右链结果外推到反向实现 |
| 并发分裂、删除、Vacuum、Bucket 删除及关闭 | 结果完整、无重复、不读到复用后的旧页，不遗留在途任务 |

数据需要让单棵树横跨足够多叶页，且活跃数据明显超过 Buffer Pool。上一轮 freelist 压测每表只保留 16 条记录，不适合检验本优化，约 1GiB 的已回收空洞也不能充当冷扫描工作集。

除 ops/s、p50/p99 外，应记录提交页数、实际使用的预取页数、cache miss/eviction、在途峰值、CPU/alloc 和取消后完成的多余读取。若只有 tree-only microbenchmark 提速，完整 KV / SQL 没提高，应明确保留这一区别。macOS AIO 可以验证共用层机制和本机效果，Linux io_uring / NVMe 饱和能力仍需在相应硬件原生复测。

本调研建议的保留标准是：目标冷扫描至少多轮稳定改善，热读和短扫描没有明显回退，且额外 I/O、内存和维护成本可以解释；在实测以前不默认启用，也不把历史论文的倍数填入 sokv 结果。
