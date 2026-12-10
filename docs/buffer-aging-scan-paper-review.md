# Buffer Pool 频次老化与扫描处理：论文调研

调研日期：2026-12-10。本文保留实施前的候选分析与验证计划；后续落地见[实现说明](buffer-policy-implementation.md)和[性能报告](../benchmarks/buffer-aging/README.md)。最初的问题及测量见 [LFU 实验说明](buffer-lfu-experiment.md)和[首轮压测报告](../benchmarks/buffer-lfu/README.md)。以下将论文机制与对 sokv 的工程推断分开。

## 结论与实施顺序

有可落地的工作，但“老热点不退出”和“并发扫描被误判为热点”需要分别处理。建议保留 CLOCK 基线，按下面顺序做独立实验，不把所有机制一次叠上去：

1. **先补一个正确的 LFU 老化对照**：借鉴 TinyLFU 的周期衰减，处理全部驻留页，包括从此不再被访问的高频页。它用来验证当前热点切换退化有多少来自历史频次；不是完整 TinyLFU。
2. **主要替换候选选 S3-FIFO**：命中只改有界频次，队列维护移到替换路径，比较适合现有无管理锁命中路径。它改变的是替换结构，不是给 LFU 桶加一个补丁。
3. **重复／重叠扫描单独试 SR-S3-FIFO**：SR-Gadgets 直接研究这类问题，且有 InnoDB 实验；不过目前核验的是 2026 年预印本，需要自己复现，不能据此保证收益。
4. **CLOCK-Pro 保留作页缓存方向的对照**；SIEVE 单独不能作为扫描问题的修复方案。

当前已有负载中，LFU 对稳定热点＋错开扫描有收益，对热点切换＋重叠扫描有明显退化。原压测中的预热会让热点频次达到上限 63，因而特别容易暴露历史高分滞留；它支持继续调查，尚不能证明每项退化都只由这一原因造成。详细数字沿用原报告，不在这里重复。

## 论文提供了什么

| 工作 | 主要机制 | 对本问题的作用 | 必须保留的边界 |
| --- | --- | --- | --- |
| TinyLFU / W-TinyLFU | 近期频次估计、周期减半、候选与 victim 比较；另加短期窗口 | 给频次遗忘和新热点入场提供依据 | admission 不是完整页替换协议，sketch 老化不等于 LFU 桶老化 |
| S3-FIFO | 小 FIFO、主 FIFO、ghost；有界频次与淘汰时减分 | 低成本命中；过滤短命页；限制一次积累的保护量 | 不是传统 LFU；抵抗一次扫描不代表解决重复扫描 |
| SR-Gadgets | probation / protected 分区，按近期性限制 ghost 与晋升 | 直接针对重复扫描导致的错误保护 | 预印本；需评估时间戳与真实可淘汰页选择的成本 |
| CLOCK-Pro | hot / cold / nonresident test，三个 CLOCK 指针 | 结合近期复用与低成本命中标记 | 状态机及双重容量约束的移植复杂度较高 |

### TinyLFU / W-TinyLFU

**论文事实。** TinyLFU 是 admission 策略。§3.3 在样本计数达到 W 时将频次和样本计数减半，属于衰减历史，并非精确滑动窗口；§3.4.2 的 Doorkeeper 减少单次访问占用的频次记录。§3.6 特别指出：接入 LFU 时，缓存内条目的频次也要与 TinyLFU 的 reset 协调。§4 的 W-TinyLFU 先接纳新对象到小窗口，再让窗口淘汰候选与主缓存候选比较；§5.3.2 显示窗口大小随工作负载变化。[原文 §§3.3–3.6、4、5.3.2](https://arxiv.org/pdf/1512.00727)

**对 sokv 的推断。** 最小实验可以只借鉴减半机制，让旧热点逐渐失去保护；必须称为“带老化的 LFU”，不能称为完整 TinyLFU。若继续做完整 admission，应给新读入页一个受预算限制的 probation / window，再决定长期保留资格。不能直接拒绝执行本次读写所需的 frame。

当前频次桶只在触碰或选 victim 时修正，直接在旁边添加一个会 reset 的 sketch，不能消除旧高频桶。只衰减当前被访问页、或只衰减最低桶候选，同样可能永远碰不到已经冷掉的高频页。可行的小改法是维护路径分批遍历驻留 frame，更新分数并重挂全局、文件两个索引；每批工作可界定，但完整老化一轮不是 O(1)。衰减与并发 hit 的 CAS、索引修正及 epoch 必须定义清楚。

### S3-FIFO

**论文事实。** §4.1 使用 S、M 两个驻留 FIFO 和只存历史标识的 G；论文配置将驻留容量约 10% 给 S、90% 给 M。Algorithm 1 的新条目频次从 0 开始，hit 加至上限 3；S 中频次大于 1 才晋升 M；M 候选有分则减一并重新排队，无分才淘汰。命中不搬动队列。§4.2–4.3 讨论实现和并发成本。[作者原文 §4、Algorithm 1](https://jasony.me/publication/sosp23-s3fifo.pdf)

**对 sokv 的推断。** 有界分数表示有限的保护机会，替换压力会消耗旧保护，有望缓解当前 63 分历史热点滞留；这不是按墙钟时间衰减。命中端可继续原子更新，保留 atomic pin 的生命周期协议。代价是用队列替换频次桶，并处理 ghost、文件 cap 和脏页跳过。

它值得作为主要候选，但不保证当前重叠扫描会改善：多个扫描调用者可能把一次业务扫描里的同一页反复命中，越过 S 的晋升门槛。不能把“过滤单次访问”写成“不会污染主队列”。10% 队列比例也是待测参数，不能当成 sokv 的最佳值。

### SR-Gadgets / SR-S3-FIFO

**论文事实。** 该工作区分一次扫描与重复扫描，讨论多队列算法在后者上的 miss-ratio cliff 和 Belady 异常。§§5.2、6.1–6.3 的 G0 区分 probation / protected；G1 仅在首次淘汰前的预热阶段允许直接进入 protected；G2 RecencyGuard 比较上次访问的虚拟请求时间和 protected 下一个淘汰候选的时间，限制 ghost 记录及 ghost-hit 晋升。SR-S3-FIFO 使用 M 中下一个零频候选的时间作 watermark，惰性重算；§6.4 给出 InnoDB 适配。[原文 §§5.2、6.1–6.4](https://arxiv.org/html/2609.30468v1)

**证据状态。** 核验版本为 arXiv:2609.30468v1，2026-09-24，未核验到会议录用。本文把它列为实验候选，不把文中其他系统的提升数字转述成 sokv 的预期收益。

**对 sokv 的推断。** 相比无限相信 ghost hit，这个近期性门槛更直接针对重复扫描。可以先做普通 S3-FIFO，再单独增加 guard，观察它是否减少扫描页进入 protected；不要同时换队列、加 guard、改 SQL 扫描路径，否则难以归因。每 hit 更新全局虚拟请求时钟可能制造新的热点缓存行，应在 profile 中检验。把计时改成分片或批量只是新的工程变体，不能默认仍有完全相同的排序效果。

### CLOCK-Pro 与 SIEVE 对照

**论文事实。** CLOCK-Pro §§4.1–4.3 将页面分为 hot、cold，保留有界的非驻留 test 信息，用三个时钟指针维护。访问端主要设引用位，复用在 test 期内发生时可提升保护；论文在虚拟内存／I/O 轨迹与当年的 Linux 内核中评估。[USENIX 2005 原文 §4](https://www.usenix.org/legacy/publications/library/proceedings/usenix05/tech/general/full_papers/jiang/jiang_html/html.html)

**对 sokv 的推断。** 它比对象 admission 更接近页面替换，值得作为另一条路线，但移植需要处理多个指针和 test 生命周期，也要满足实例总量与单文件 cap。旧内核结果无法直接代表现代 NVMe、Go 原子操作或本项目的吞吐。

SIEVE 的命中标记和淘汰端处理值得借鉴，不过作者在 §7.2 明确讨论它不具备扫描抵抗能力。它也不是频次老化算法，因此不建议用“换成 SIEVE”单独解决这里的两项问题。[NSDI 2024 原文 §7.2](https://www.usenix.org/system/files/nsdi24-zhang-yazhuo.pdf)

## 移植时不能改变的约束

以下来自 [buffer.go](../buffer.go)、[buffer_lfu.go](../buffer_lfu.go)、[buffer_pool_manager.go](../buffer_pool_manager.go) 的现有实现及工程分析，并非论文已经解决的内容。

- **替换分数不负责生命周期。** 驻留读命中保持无管理锁；原始页访问仍受 atomic pin 保护。只有成功将 pin 从 0 退休的 frame 才能回收其原始字节；频次、visited bit、队列位置均不能替代这一协议。
- **只淘汰干净、未 pin 的页。** 所谓 admission 拒绝是不给长期保护，不是丢掉脏页或未完成读写的 frame。S、M、window 都应在现有 Buffer Pool 容量内，不再造一个额外的页数据缓存。
- **保持 ARIES WAL-before-data。** 刷脏前必须先保证相应 WAL 持久化；刷写期间保留 pin，写完只将 pageLSN 未变的页标干净。替换策略不得为赶走低分页而绕过 cleaner 或提前复用字节。
- **共享预算与文件 cap 同时成立。** 实例满时允许跨文件选 victim，文件满时必须从该文件回收。不能照搬一个全局 FIFO 后，在文件超限时无界扫描全部队列；需要有界局部索引或另行定义局部候选机制。
- **脏页和 pin 会改变真正的淘汰顺序。** 队尾不一定可回收，RecencyGuard 的 watermark 也不能不加分析地等同于真实 victim。跳过、暂存、重新入队均要限制每次管理锁工作量；不能持有策略锁等待 WAL、I/O 或其他调用者 unpin。
- **历史元数据也要有容量和身份边界。** ghost / sketch 键至少区分文件和 pageID；页号复用要有代次或相应失效机制，文件关闭要清理或隔离历史，避免同页号跨文件、跨生命周期污染。ghost 只保存身份和策略元数据，不保留可解引用的旧 frame。
- **元数据不是免费内存。** 同样的 8 KiB 页预算之外，还需报告队列节点、ghost、sketch、解码视图及写回副本；不能用增加总内存换命中率后归功于策略。

## 扫描路径的一个独立工程候选

PostgreSQL 18 的官方 Buffer Manager README 中，`Buffer Ring Replacement Strategy` 说明了在共享池里约束批量扫描工作集的办法。这是成熟实现参考，不是本文新增的一篇论文。[PostgreSQL 官方源码说明](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/storage/buffer/README#L187)

对 sokv 可以研究“扫描意图＋受限复用预算”，允许邻近并发扫描共享近期页，同时避免每次命中都无限累计普通热点分数。它与自动推断扫描的替换算法是不同实验轴，优先等策略对照完成后再加入。

意图必须沿 `scan_page.go → scanLimit / scanReverseLimit → loadPage → pool.view` 传递，并覆盖 `tx.visible` 读取的 version / overflow 页；只标记 SQL 外层或 B-tree 叶页，会漏掉大量实际数据 I/O。内部路由页仍按正常复用处理。短范围查询和 `ORDER BY ... LIMIT` 可能具有高复用，不宜一律降权。判断何时启用、预算如何在并发扫描间分配，都需要新的测量。

## 最小验证方案

1. **先做策略与减锁的拆分。** 对照至少包括原 CLOCK、CLOCK＋原子 pin、当前 LFU＋原子 pin。再逐个加入 aged LFU、S3-FIFO，最后只对重复扫描加入 SR-S3-FIFO。否则不能区分命中率收益和减少 pin/unpin 锁竞争的收益。
2. **先固定访问 trace，再测并发真实 I/O。** 记录包含文件、页、访问类型和阶段的页访问序列，离线逐条重放比较 miss ratio；另固定每个 worker 的序列和工作量，保留实际并发交错。现有 `b.RunParallel` 固定总 b.N，各调用者的操作数、热点切换进度仍受调度与策略速度影响，因此两版不是逐页顺序完全相同的 trace。
3. **最小负载矩阵。** 稳定热点、热点切换各配无扫描／单次扫描／同起点重叠扫描／错开扫描；热点切换再分各 worker 同相与错相。保留现有预热到饱和的压力场景，同时补冷启动和较短预热；改变缓存容量跨过热点、扫描工作集边界，避免只测一个有利点。
4. **少量参数扫描。** 令 C 为页容量，aged LFU 可试每 4C／8C／16C 次逻辑页访问推进一轮衰减；S3-FIFO 可试 S 占 5%／10%／20%。这些是本项目的初始实验参数，不是论文保证的最佳值。记录衰减维护完成一轮的实际延迟，以及热点切换后旧热点占用和新热点命中率的恢复时间。
5. **观察结果和代价。** 报逐阶段 miss ratio、物理读次数、吞吐、p50／p95／p99、CPU、管理锁等待、每次淘汰检查次数、原子热点、元数据内存；区分热点与扫描请求。延迟采样避免与固定操作周期总是对齐。相同页预算、I/O 配置及固定工作量多次运行，同时报告波动。
6. **再做实际 KV／SQL 与持久性回归。** 使用相同数据集上的点查、范围查、并发插入更新，增加脏页压力、长 pin、文件 cap、跨文件争抢、关闭／页号复用。验证无误淘汰、无丢失唤醒和有界容量；运行相关 race、故障恢复及 WAL-before-data 测试。策略 trace 通过不代表数据库协议通过。

只有当新的策略修复热点切换／扫描退化，并且普通点查和混合读写没有不可接受的回退，才讨论默认切换。论文提供的是可检验机制；是否更快、快多少，由上述 sokv 实验决定。

## 原始来源

- Gil Einziger、Roy Friedman、Ben Manes：[*TinyLFU: A Highly Efficient Cache Admission Policy*](https://arxiv.org/abs/1512.00727)，重点 §§3.3–3.6、4、5.3.2。
- Juncheng Yang 等：[*FIFO Queues are All You Need for Cache Eviction*](https://jasony.me/publication/sosp23-s3fifo.pdf)，SOSP 2023，重点 §4.1 Algorithm 1、§§4.2–4.3。
- Yunjia Zheng、Juncheng Yang：[*SR-Gadgets: Make Scan-Resistant Caching Practical*](https://arxiv.org/html/2609.30468v1)，2026-09-24 v1 预印本，重点 §§5.2、6.1–6.4。
- Song Jiang、Feng Chen、Xiaodong Zhang：[*CLOCK-Pro: An Effective Improvement of the CLOCK Replacement*](https://www.usenix.org/conference/2005-usenix-annual-technical-conference/clock-pro-effective-improvement-clock-replacement)，USENIX ATC 2005，重点 §§4.1–4.3。
- Yazhuo Zhang 等：[*SIEVE is Simpler than LRU: an Efficient Turn-Key Eviction Algorithm for Web Caches*](https://www.usenix.org/system/files/nsdi24-zhang-yazhuo.pdf)，NSDI 2024，重点 §7.2 的扫描限制。
- PostgreSQL：[`REL_18_STABLE` Buffer Manager README](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/storage/buffer/README)，工程参考，`Buffer Ring Replacement Strategy` 小节。
