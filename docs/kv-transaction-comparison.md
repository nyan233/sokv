# sokv 与常见嵌入式 KV 的事务并发语义

调研日期：2026-12-01。sokv 基线：`codex/blink-aries-mvcc` 的 `b72cc89`。本文比较单机嵌入式库的事务接口与实现语义，不比较吞吐量；GitHub 星数只用于解释样本选择，不代表隔离正确性或生产使用量。市场资料采用项目官方文档、头文件和源码；源码推断单独标明。

后续实现说明：本分支已增加每事务 `Pessimistic/Optimistic` 选择和显式 `GetForUpdate`。下文“当前实现”和建议保留调研时的 `b72cc89` 基线，新的行为以 [README 的并发策略说明](../README.md#选择并发策略) 和 [存储设计](storage-design.md#transaction-contract) 为准。

## 结论

sokv 目前最准确的定位是：**多读多写、Begin 固定快照、事务内读己之写、同 key 写冲突检测的快照隔离（SI）**。这符合“像 bbolt 一样使用快照，但允许不同 key 的写事务重叠执行”的目标。它不等于 SQL 串行化：两个事务读取相同条件、修改不同 key，仍可能都提交，形成 write skew。现有测试还明确保留这种行为。[sokv 事务实现](../transactions.go)、[Begin](../engine.go)、[事务测试](../engine_test.go)

最值得参考的是 RocksDB 的显式读依赖保护，以及 Badger 的提交时读集验证。建议保留默认 SI，先增加精确定义的 `GetForUpdate` / `Watch` 能力、冲突原因和重试约定、长事务观测；不要仅为一个“serializable”标签立即加入完整谓词冲突检测。

## 样本和版本范围

| 项目 | GitHub 约星数 | 本次核验范围 |
|---|---:|---|
| [LevelDB](https://github.com/google/leveldb) | 39.6k | 源码 `29465588d3df` |
| [RocksDB](https://github.com/meta/rocksdb) | 32.4k | 源码 `6773d38b79cf`，官方 Transactions / Snapshot / FAQ |
| [Badger](https://github.com/dgraph-io/badger) | 15.9k | 源码 `78b99b8b0f01`，默认 `DetectConflicts=true`，非 managed 模式 |
| [Bolt](https://github.com/boltdb/bolt) / [bbolt](https://github.com/etcd-io/bbolt) | 14.6k / 9.9k | Bolt 已归档；主要核验 bbolt `163654d317f0` |
| [sled](https://github.com/spacejam/sled) | 9.2k | 发布版 0.34.7 的事务 API 与对应 tag 源码；不把 README 的 optimistic 描述直接当作实现结论 |
| [Pebble](https://github.com/cockroachdb/pebble) | 6.2k | 源码 `dc2b384cab52`，普通 Get/Set/Delete/Batch/Snapshot 接口 |
| [redb](https://github.com/cberner/redb) | 5.0k | 发布文档 5.0.0，源码 `c4c5d097cc02` |
| [LMDB](https://github.com/LMDB/lmdb) | 3.1k | 官方 GitHub 镜像源码 `ba47717cc877`；OpenLDAP 是其上游，镜像星数不足以衡量使用量 |

星数为调研日仓库页面显示的近似数。上表 SHA 是核验时各仓库 HEAD，sled 另按明确发行版核验，**不表示统一选择了最新稳定发行版**。尤其不应把当前开发分支的扩展接口无条件套用到所有已发布版本。

## 核心语义对照

“读写互不阻塞”在这里指不持有整个事务生命周期的互斥读写锁；不意味着没有短暂内部锁、提交队列、缓存争用或 I/O 等待。

| 库 / 接口 | 快照和读己之写 | 多写与冲突处理 | 隔离边界 |
|---|---|---|---|
| **sokv 当前实现** | Begin 固定快照；Get/Scan 叠加本事务未提交写入和删除 | 不同 key 的事务可并发；同 key 持锁到结束，wait-die；获得锁后拒绝覆盖快照之后的新版本 | SI；普通读集、范围和不存在区间不验证，可发生跨 key write skew |
| **bbolt / Bolt** | 事务开始时固定视图；写事务看到自己的更新 | 整个 DB 同时一个写事务，其余写者等待；多个只读事务可并行 | 单写者使读改写事务串行执行；无需多写冲突回滚机制。[bbolt README](https://github.com/etcd-io/bbolt/blob/163654d317f075e0046595a96458816da42a2d72/README.md#transactions) |
| **LMDB** | 事务版本视图；写事务在自己的更新树上继续读写 | 整个环境一个写事务；MVCC 读者与写者并行 | 单写者模型；不能把多个写线程能调用 API 理解为多个活跃写事务。[官方头文件](https://github.com/LMDB/lmdb/blob/ba47717cc87753f86f24135c17bfaaa82d5daf53/libraries/liblmdb/lmdb.h) |
| **redb** | `begin_read` 捕获快照；写事务提供读写接口 | 一个活跃写事务；`begin_write` 等待，`try_begin_write` 可返回 WouldBlock | 与 bbolt 同类。`ConcurrencyMode::MultiWriter` 表示多个进程可持有写句柄，仍只有一个活跃写事务。[Database](https://docs.rs/redb/5.0.0/redb/struct.Database.html)、[源码](https://github.com/cberner/redb/blob/c4c5d097cc021972654bead2a9f88282be5b71a5/src/db.rs#L1892-L1910) |
| **sled 0.34.7** | 事务闭包内先查自己的写集合；提供可串行化的多 Tree 事务，但没有 sokv 式显式 Begin 快照 API | 此发行版在闭包执行前取得全局排他锁，直到提交后释放；普通 Get 也可能等待该锁 | 可参考闭包重试 API；不能依据 README 的 optimistic 一词推断为按 key 并行事务。[发行版事务源码](https://github.com/spacejam/sled/blob/v0.34.7/src/transaction.rs)、[并发控制](https://github.com/spacejam/sled/blob/v0.34.7/src/concurrency_control.rs) |
| **Badger** | NewTransaction 取得 readTs；Get 优先读 pendingWrites，随后按 readTs 读取 | 多个写事务乐观执行；提交时比较本事务点读集与快照之后已提交事务写集，不需要长期排他的 key 写锁 | 官方称 SSI；实际覆盖范围取决于记录了哪些 key。点读依赖强于 sokv 当前 SI；不能据此承诺任意范围谓词串行化。[txn.go](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/txn.go) |
| **RocksDB TransactionDB** | 支持读己之写；Begin 默认不是“固定快照读”，需显式配置 | 悲观 key 锁；Put/Delete/Merge 和 GetForUpdate 参与保护；不同 key 事务可重叠，同 key 可能等待、超时或冲突 | 普通 Get 不自动成为受保护读依赖；具体隔离由 snapshot 和 GetForUpdate 使用方式决定。[Transactions](https://github.com/meta/rocksdb/wiki/Transactions) |
| **RocksDB OptimisticTransactionDB** | 同上，读快照必须显式配置 | 不为事务执行过程持有悲观 key 锁；提交检查写入和 GetForUpdate 跟踪的 key | 普通 Get 并不自动纳入验证；乐观执行也不等于完全无内部同步。[Transactions](https://github.com/meta/rocksdb/wiki/Transactions)、[transaction.h](https://github.com/meta/rocksdb/blob/6773d38b79cf507d75cd63b667a1d41124dfab19/include/rocksdb/utilities/transaction.h) |
| **LevelDB** | 显式 Snapshot 提供固定只读视图；WriteBatch 本身没有事务读接口 | 多线程可并发调用 DB；WriteBatch 原子提交多个更新 | 不提供通用读改写事务、读集验证或 key 锁事务；Snapshot + WriteBatch 不会自动防止丢失更新。[官方文档](https://github.com/google/leveldb/blob/29465588d3dfdc80fba5e198037582b8fdb5dd60/doc/index.md#atomic-updates) |
| **Pebble** | Snapshot 提供版本视图；IndexedBatch 可读到自己的写，但 Get 底层 DB 读取没有绑定 batch 创建时的快照 | 多个 batch 可并发准备/提交；批次原子应用 | IndexedBatch 是读写批次，不是自带冲突验证的通用事务；不能直接等价为 SI。[batch.go](https://github.com/cockroachdb/pebble/blob/dc2b384cab52e5d25542e21918be8da7f8827b02/batch.go#L123-L162)、[Get](https://github.com/cockroachdb/pebble/blob/dc2b384cab52e5d25542e21918be8da7f8827b02/batch.go#L716-L728) |

## 必须区分的行为

### Badger：点读验证不等于完整范围验证

默认 `DetectConflicts=true`。`hasConflict` 检查快照之后已提交写集是否碰到本事务读集；没有读集时直接通过。因此两个只做 `Set(k, ...)` 的盲写事务可以都提交，按提交顺序决定最终值。相反，普通 `Get(k)` 在实际查找之前就登记 k，**读到不存在的点 key 也受检测**。这不是简单的“Badger 一定比 SI 更严格”：它保护更多点读依赖，同时允许不带读取依赖的同 key 盲写依次提交。[冲突检测](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/txn.go#L128-L150)、[Get](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/txn.go#L434-L477)、[默认选项](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/options.go#L175)

源码中，Iterator.Item 登记实际返回的 key，Seek 登记传入的点 key；这里没有区间或 gap 的读集表示。**源码推断，未在本调研运行复现**：两个事务扫描同一空前缀 `p/`，随后分别写 `p/a` 与 `p/b`，只要没有额外共同点读依赖，现有检测未覆盖这两个新 key 与扫描谓词的冲突。快照会令重复扫描仍看到旧范围，但不阻止两个事务共同违反“该范围最多一条记录”的约束。不能仅引用其 SSI 注释就宣称具备通用谓词串行化。[Item](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/iterator.go#L514-L520)、[Seek](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/iterator.go#L747-L755)

无长期 key 写锁也不意味着开始读事务完全不等待写者：`readTs()` 会等待已经分配提交时间戳的提交完成，再返回相应读时间戳。[readTs](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/txn.go#L78-L94)

### sled：接口承诺与发行版并行度分开核验

0.34.7 文档承诺可串行化事务，`transaction` 接口允许冲突时重新执行用户闭包；`TransactionalTree` 提供点读写和 batch，没有事务范围扫描接口。[事务 API](https://docs.rs/sled/0.34.7/sled/transaction/trait.Transactional.html)、[TransactionalTree](https://docs.rs/sled/0.34.7/sled/transaction/struct.TransactionalTree.html)

**源码判断**：该版本 `transaction()` 在执行闭包前调用 `stage()`，后者取得 `concurrency_control::write()`；`validate()` 本身直接返回 true。并发控制对象是静态全局 RW 锁，普通 `Tree::get` / `insert` 则取得它的读侧保护。因此这个版本的事务闭包互斥，也可能阻塞普通读写。README 中的 optimistic 描述与这里的实际锁粒度应分别记录；此结论限定在已核验的 0.34.7，不外推其他版本，也不是本次性能实测。[事务执行顺序](https://github.com/spacejam/sled/blob/v0.34.7/src/transaction.rs#L354-L489)、[全局锁](https://github.com/spacejam/sled/blob/v0.34.7/src/concurrency_control.rs)、[普通 Get](https://github.com/spacejam/sled/blob/v0.34.7/src/tree.rs#L398-L405)

### RocksDB：三个独立选项

1. `Transaction::SetSnapshot()` 设置写入 / GetForUpdate 冲突检查的时间基线；**不会自行改变普通 Get 返回的数据版本**。
2. `ReadOptions.snapshot = txn->GetSnapshot()` 才会令读操作使用该固定快照；自己的未提交写入仍优先可见。
3. `GetForUpdate` 把读到的 key 加入保护，key 不存在也同样处理。普通 Get、普通 iterator 读取不能自动得到这个保证。

这是 sokv 最适合借鉴的接口区分。RocksDB 当前头文件也有 `GetRangeLock` 扩展入口，但基类默认返回 NotSupported；应核验具体锁管理器、配置和版本，不能假定普通扫描自动获得范围保护，也不能绝对声称 RocksDB 的任何配置都没有范围锁。[SetSnapshot 与 Get](https://github.com/meta/rocksdb/blob/6773d38b79cf507d75cd63b667a1d41124dfab19/include/rocksdb/utilities/transaction.h#L159-L179)、[Get 实际版本](https://github.com/meta/rocksdb/blob/6773d38b79cf507d75cd63b667a1d41124dfab19/include/rocksdb/utilities/transaction.h#L311-L323)、[GetForUpdate 与 GetRangeLock](https://github.com/meta/rocksdb/blob/6773d38b79cf507d75cd63b667a1d41124dfab19/include/rocksdb/utilities/transaction.h#L393-L452)

### bbolt：常态读写并行，重映射有例外

bbolt 允许只读事务与写事务共存，但其 README 明确提醒：写入导致 mmap 扩容重映射时，仍持有旧映射的读事务会阻止重映射。一个 goroutine 让读事务等待依赖它的写事务，可能形成死锁。因此产品说明宜写“读者不与写事务竞争事务级 key 锁”，不宜写任何条件下的“读写永不阻塞”。[bbolt 事务说明](https://github.com/etcd-io/bbolt/blob/163654d317f075e0046595a96458816da42a2d72/README.md#transactions)

### Pebble：批次、快照、迭代器各有生命周期

IndexedBatch.Get 合并本地修改和当前 DB，不能推导出整个 batch 读取固定在创建时刻。Batch.NewIter 只观察创建 iterator 之前已有的 batch 修改，后续修改需通过 SetOptions 刷新其视图。当前开发分支还明确记录普通 Snapshot 遇到特殊 Excise 操作的例外；本文表格的快照描述只讨论常规写入路径，不将这种存储维护 API 包装为事务保证。[Get](https://github.com/cockroachdb/pebble/blob/dc2b384cab52e5d25542e21918be8da7f8827b02/batch.go#L716-L728)、[NewIter](https://github.com/cockroachdb/pebble/blob/dc2b384cab52e5d25542e21918be8da7f8827b02/batch.go#L1346-L1363)、[Snapshot 限制](https://github.com/cockroachdb/pebble/blob/dc2b384cab52e5d25542e21918be8da7f8827b02/db.go#L1770-L1789)

## 用三个场景看差别

以下对多写库假定多个事务已取得相同旧快照；单写库作为对照，写事务依次开始实际工作。“都提交”指可以存在这样的有效执行，不代表所有调度都如此。

| 场景 | sokv SI | Badger 默认检测 | bbolt / LMDB / redb | RocksDB 事务 |
|---|---|---|---|---|
| 两个事务都不读，直接写同一个 key | 同 key 锁；输家可能因 wait-die 或快照过旧失败，不能覆盖新版本 | 无读依赖时可都提交，最后提交的值获胜 | 写事务不能重叠；第二个在前一个结束后开始实际工作 | 悲观锁或提交验证；是否设快照影响检查起点，不能概括成统一结果 |
| T1、T2 都读 A/B，分别写 A/B，破坏跨 key 不变量 | 可都提交：write skew | 点读集覆盖 A/B 时，后提交者会遇到冲突 | 写事务串行；第二个看到第一个结果后重新判断 | 普通 Get 不够；应将依赖用 GetForUpdate 保护，并按所需语义设快照 |
| 都扫描空范围，各插入不同新 key | 可都提交 | 当前点集检测未覆盖此谓词，源码推断可都提交 | 写事务串行，第二个扫描能看到前者插入 | 普通 GetForUpdate 点锁无法代表整个空范围；需要明确范围方案 |

LevelDB/Pebble 的单独 snapshot/batch 组合不承担上表的事务验证责任；若要实现这些不变量，应用层必须添加并发控制。上表 Badger 范围结论是静态源码分析，不冒充已经执行的产品测试。

## 读事务的代价，以及同一个事务能否并发调用

| 库 | 长读 / 快照保留代价 | 同一个事务对象 |
|---|---|---|
| sokv | 最老活跃 snapshot 限制 MVCC 清理；活跃写事务还会保留 undo 所需 WAL；两种保留水位应分别观测 | 当前 Transaction mutex 令调用串行；多个事务之间才能实现主要并行度 |
| bbolt | 旧 COW 页面不能重用，文件增长；也可能阻止 mmap 重映射 | Tx/Bucket 等不保证线程安全；每 goroutine 一个 Tx 或外部同步 |
| LMDB | 旧读事务阻止被新写事务淘汰的页面重用 | 默认事务与 cursor 绑定单线程；MDB_NOTLS 放宽只读事务跨线程使用，但仍要求用户同步 |
| Badger | readMark 的最老未结束读时间戳限制历史和冲突信息回收；应及时 Discard | 官方要求 Txn API 串行调用；不同 Txn 可以并发 |
| RocksDB | Snapshot 要求保留相应历史，使用后 ReleaseSnapshot | FAQ 明确同一 transaction 不支持并发操作 |
| LevelDB / Pebble | snapshot 保留历史；iterator 还可能钉住文件/memtable。Pebble 显式 Snapshot 可允许文件替换，但仍保留所需版本 | DB 可并发；同一 batch/iterator 的并发访问要遵守各自规则，不能从 DB 安全推导 |
| redb | 活跃读快照 / savepoint 保留对应历史页；应及时结束 | 5.0.0 ReadTransaction、WriteTransaction 类型提供 Send + Sync；具体写表操作仍受 Rust 借用和各接口约束 |

依据：[bbolt caveats](https://github.com/etcd-io/bbolt/blob/163654d317f075e0046595a96458816da42a2d72/README.md#caveats--limitations)、[LMDB 线程和生命周期](https://github.com/LMDB/lmdb/blob/ba47717cc87753f86f24135c17bfaaa82d5daf53/libraries/liblmdb/lmdb.h#L98-L112)、[Badger watermark](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/txn.go#L78-L124)、[Badger Txn 并发约定](https://github.com/dgraph-io/badger/blob/78b99b8b0f014b539455186404697a0ff58c55f2/txn.go#L737-L751)、[RocksDB FAQ](https://github.com/meta/rocksdb/wiki/RocksDB-FAQ)、[RocksDB Snapshot](https://github.com/meta/rocksdb/wiki/Snapshot)、[LevelDB concurrency/snapshots](https://github.com/google/leveldb/blob/29465588d3dfdc80fba5e198037582b8fdb5dd60/doc/index.md#concurrency)、[Pebble snapshot 生命周期](https://github.com/cockroachdb/pebble/blob/dc2b384cab52e5d25542e21918be8da7f8827b02/db.go#L1752-L1777)、[redb ReadTransaction](https://docs.rs/redb/5.0.0/redb/struct.ReadTransaction.html)、[redb WriteTransaction](https://docs.rs/redb/5.0.0/redb/struct.WriteTransaction.html)。

## 对 sokv 的具体建议

1. **保留一种默认快照模型，把保证写成操作规则。** Begin 固定快照；Get/Scan 读自己的增删改；同 key 写冲突不覆盖快照之后的提交；普通跨 key 读依赖不验证。测试覆盖这些规则，比仅声明某个 SQL 隔离级别更清楚。
2. **优先提供显式点读依赖保护。** `GetForUpdate(k)` 应取得与写入使用同一锁管理器的排他 key 锁，持有到结束，并拒绝 k 在本事务 Begin 之后已经提交的修改；k 不存在也必须受保护。成功后读取“Begin 快照 + 自己的写”，不能悄悄改成最新读，否则会混合两套读取语义。只需要乐观保护时可另设计 `Watch(k)`，但提交验证与提交决定必须同并发写入协调，不能查完版本后无保护地继续提交。两者不是当前已实现功能。
3. **范围约束单独设计。** 初期可由所有相关写事务更新一个共同的 guard key，用其版本冲突保护业务范围。仅锁一个永远不更新的 guard key 不够：等待者仍可能携带过旧快照扫描。之后再评估区间读集验证 / 范围锁，覆盖空区间、边界、插入、删除及 key 移动。B-link 页面 latch 只保护物理结构，不能替代逻辑范围保护。
4. **明确失败后能否继续以及怎样重试。** 区分 wait-die、快照过旧、context 取消、I/O/持久化失败；记录锁等待时长、冲突次数和重试次数。建议普通冲突重试整个事务，使 Begin 快照和条件读取都刷新，使用退避、次数上限和 deadline，并确保失败尝试回滚释放锁。若提供自动重试闭包，必须说明回调可能多次执行，以及外部副作用应该如何处理。已有 `ErrCommitUnknown` 表示持久化屏障失败后提交结果未定，应先重开恢复或按业务幂等标识确认，不能把它当作普通冲突自动重放。[提交错误定义与处理](../transactions.go)
5. **把长事务保留成本变成可观测指标。** 暴露 oldest snapshot、最老读/写事务年龄、MVCC 待回收量、WAL 被谁钉住、锁持有者/等待者。历史保留和 WAL 回收不是同一个机制；ARIES 保证恢复，不替代事务并发控制。
6. **分别描述逻辑并发与物理争用。** 不同 key 可以并发事务，但相同叶页短 latch、分裂结构锁、日志提交顺序和 I/O 队列仍可能串行。8 KiB 页、B-link、O_DIRECT 和 NVMe 优化不能单独证明“无锁读”或“完全并发写”；需要以事务冲突率、latch 等待、提交延迟和实际吞吐分别验证。

建议首先补齐的语义测试：GetForUpdate 不存在 key；等待锁后发生快照过旧；两点读写偏斜；空范围各插入不同 key；范围 guard 更新；读己之写含删除与 Scan；长读保留旧版本；结束事务后回收推进。它们比重复单线程 CRUD 更能锁定并发协议的边界。
