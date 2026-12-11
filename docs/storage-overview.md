# 存储设计概览

[返回首页](../README.md) · [事务与配置用法](kv-guide.md) · [完整设计不变量与资料](storage-design.md)

## 文件格式与兼容性

磁盘格式为 v07，数据库由 `name.data`、`name.wal`、`name.wal.alt`、`name.control` 四个文件组成。两个 WAL 文件交替复用，控制文件决定当前有效的一份。v02/v03/v04/v05/v06 和旧版 `.dat` / `.record` 均不兼容，不提供迁移；请使用新的数据库目录。v07 增加 Bucket 条目的类型和 WAL 树身份，防止旧实现把多树数据误当成单树。备份时必须在数据库静止状态下同时保存这四个文件。生产部署前仍需在目标设备上进行长时间故障测试和性能验证。

## 已实现的行为

- 多读多写；普通更新使用叶页短锁，结构修改单独串行化。所有树层级都有 exclusive high key 和右兄弟链接，支持叶页和内部页分裂、恢复时补全父节点更新。
- 统一的 MVCC 快照事务：读写事务在 Begin 时固定快照，后续读取始终基于该快照；写事务优先看到自己的未提交新增、更新和删除。
- 每个事务可选悲观或乐观策略，同一个 DB 可以混用。悲观模式在 `Put/Delete/GetForUpdate` 时加键锁；乐观模式先暂存私有写入，在 `Commit` 时锁定并验证写入和 `GetForUpdate` 声明的键。对 Begin 快照之后已被别人提交更新的键返回 `ErrConflict`。
- 普通 `Get/Scan` 不获取事务键锁或页写锁，也不登记读依赖，而是读取原子发布的完整页视图。不同键的写事务可并发，同页修改持有短页锁。`GetForUpdate` 显式保护点读依赖，包括不存在的键。
- 不提供 SQL 串行化保证；未保护的跨键读依赖仍可能发生 write skew。范围读取不会阻止其他事务插入，其结果仍保持 Begin 快照；`GetForUpdate` 不保护区间或谓词。
- ARIES 的 analysis / redo / undo、事务 prevLSN、pageLSN、dirty-page recLSN、CLR / undoNextLSN、逻辑撤销，以及不强制数据页落盘的 checkpoint。页从干净变脏时记录完整后镜像，随后叶子 key/head 更新和小版本槽追加使用增量 redo；结构动作仍使用完整镜像，只 redo、不 undo。
- STEAL / NO-FORCE Buffer Pool：同一个 `Instance` 下的所有文件 DB、事务及 SQL 连接/表共享页预算。`bufferPoolManager`（`buffer_pool_manager.go`）负责共享预算、替换候选索引和刷脏压力调度，各文件的 `bufferPool` 负责页目录、WAL 和刷脏执行；两者引用同一批 frame，不是两级页数据缓存。策略选择与 CLOCK 对照见[实现说明](buffer-policy-implementation.md)和[性能报告](../benchmarks/buffer-aging/README.md)。默认实例共用 16,384 页（128 MiB 原始页数据），通过 `InstanceConfig.BufferPoolPages` 配置总量；可用 `Config.BufferPoolPages` 限制单文件份额，页帧按需分配。缓存命中直接读取不可变视图，写入和缺页使用 pin/unpin，命中 pin 与通常的 unpin 使用原子计数。KV 默认 S3-FIFO，SQL 的 `NewInstance` 默认 CLOCK；仅支持这两项实例级策略，接入已有 DB 的 SQL Connector 沿用实例配置，均可跨文件淘汰清洁页，让热点文件利用闲置容量。脏页达到单文件上限或实例容量的 75%，或缺少清洁 victim 时，共享调度器唤醒各文件独立的刷脏器。写页前强制对应文件的 WAL 持久化；提交由 WAL 分组持久化完成，不要求全部数据页立即刷盘。
- `sokv.Open` 使用 `DefaultInstance()`；`NewInstance` 提供独立资源和生命周期。实例共用原生 I/O worker/队列，WAL、事务/锁、恢复及文件持久化屏障保持独立，不支持跨文件事务。关闭文件归还缓存容量，关闭实例会等待已有事务结束、关闭其下全部文件，再释放共享 I/O 资源；[配置与生命周期示例](kv-guide.md#实例与文件数据库)。
- 在线 MVCC vacuum：按最老快照冻结版本、清理旧链和墓碑；等待相关读事务退出后才复用页面，并先持久化回收记录。活跃写事务所需的版本与 ARIES 撤销链继续保留。
- WAL 回收：后台复制所需日志，写事务继续运行；最后在写屏障内追平至多 256 KiB 尾部、持久化控制记录并切换。活跃写事务钉住日志前缀时跳过重复复制。LSN 始终递增，双槽控制记录校验代次及必需 checkpoint。
- 小于等于 2 KiB 的 value 版本共用固定槽页，稳定槽号支持 MVCC 链和回滚；大值使用独立版本页与溢出页。槽复用同样等待读事务退出，`VacuumStats.ReclaimedSlots` 单独计数。
- 多条 WAL 逻辑记录共用 4 KiB 对齐块，普通块目标上限 64 KiB；共享版本页镜像使用快速游程编码，其余镜像使用 DEFLATE，均可还原完整页。提交、刷页或 8 MiB 日志缓冲背压才触发 WAL 持久化；已经持久化的块不再追加或重写。整块校验和记录校验共同保护恢复，回收向前取整至块边界。
- 固定 8 KiB 数据页，4 KiB 内存地址、偏移和长度对齐，CRC32C 校验，最大 1 KiB 键和 64 MiB 值，支持溢出页。
- 数据库文件独占打开；错误关闭、panic、锁等待取消、正常重开、进程崩溃和恢复中再次中断均有针对性测试。

## 原生 I/O

| 平台 | 打开与缓存策略 | 异步机制 | 要求 |
| --- | --- | --- | --- |
| Linux amd64 / arm64 | `O_DIRECT \| O_SYNC` | `io_uring` SQ/CQ | 内核支持 READ/WRITE 操作，文件系统支持 direct I/O，允许 io_uring 系统调用 |
| macOS amd64 / arm64 | `F_NOCACHE` | 原生 AIO syscall | 支持 `CGO_ENABLED=0`，后端不依赖 C 编译器 |
| Windows | `FILE_FLAG_NO_BUFFERING \| FILE_FLAG_WRITE_THROUGH` | Overlapped I/O + IOCP | 文件系统/设备接受 4 KiB 对齐 |

平台不能提供所需能力时，打开数据库会报错，不会回退到缓存文件 I/O。macOS 的 `F_NOCACHE` 是该平台的无缓存机制，其语义不能视为 Linux `O_DIRECT` 的逐项等价物。异步请求完成前，缓冲区和控制结构保持存活并固定地址。

Darwin AIO 通过 Go `syscall.Syscall` 调用 `aio_read`、`aio_write`、`aio_error`、`aio_suspend` 和 `aio_return`，无需 cgo。64 位 `aiocb` 和数据缓冲区使用 `runtime.Pinner` 固定，回收完成后才释放。`aio_suspend` 使用会通知 Go 调度器的 `Syscall`，保持阻塞等待完成事件。直接使用 XNU syscall ABI 的平台兼容性由本库维护；Go 的常规 Darwin 封装使用 libSystem 的背景及源码见[设计文档](storage-design.md)。

Linux 的数据文件、两个 WAL bank 和控制文件均以 `O_DIRECT | O_SYNC` 打开，写入成功完成即包含同步持久化，不再调用 `fsync/fdatasync`。Windows 使用 `NO_BUFFERING | WRITE_THROUGH`，不再调用 `FlushFileBuffers`。两者仍使用原生异步提交；同步持久化要求由写请求的完成状态承载。macOS 保留 `F_FULLFSYNC`，因为该平台普通 `O_SYNC` 不提供相同的设备缓存刷新保证，依据见[设计文档](storage-design.md)。WAL 仍先合并逻辑记录再写入，保留 group commit；数据页则每次写入都要求同步持久化，减少独立系统调用不代表吞吐必然提高。

请求完成后即可补充队列空位，不等待整批最慢的请求。内部 `File.Sync` 保留为文件级屏障：暂停该文件的新请求准入，等待共享 worker 已接收的该文件请求完成；其他文件继续 I/O。Linux/Windows 不追加刷盘调用，macOS 再执行 `F_FULLFSYNC`。每个 Future 的错误仍须单独检查。`Truncate` 使用同样的等待屏障，但不承诺单独截断操作已经持久化。WAL 轮换先持久化新 bank 和控制记录，再截断旧 bank 回收空间。

`InstanceConfig.IOWorkers` 默认使用 `runtime.NumCPU()`，`QueueDepth` 默认 256（每 worker）；也可手动配置。实例第一次打开数据库时初始化原生资源，数据文件、两个 WAL bank 和控制文件都使用这组 worker。Linux 创建 workers 个独立 io_uring，每个 ring 可服务多个文件，合计最多 workers × depth 个在途请求。Linux/Darwin 的每个 worker 是独立的提交/回收循环，由 Go 调度，不固定 OS 线程或 CPU；Darwin 每 worker 的原生 AIO 窗口仍上限 16。Windows 将多个文件句柄关联到实例的一个 IOCP，使用独立提交协程及配置数量的完成线程，总在途窗口为 workers × depth。

## 当前限制

- 回收仍需扫描树、构造键列表；还没有按固定工作预算增量调度。长事务保留历史版本；已经开始写入共享页面的事务还会保留撤销 WAL。乐观事务准备期间不保留撤销 WAL，但私有写集和显式读依赖驻留内存，暂未提供总大小限制或磁盘溢出。数据文件复用空闲页但不缩小；部分空闲槽页由 16 个分片的空间索引管理，索引及 WAL、事务、回收元数据驻留内存。Buffer Pool 容量不代表总内存上限；共享槽页更新仍会复制内存中的整页，并可能产生分片竞争；首次脏写、结构修改和 vacuum 等操作仍记录完整镜像。
- WAL 打包消除记录级对齐浪费，但每个强制持久化批次仍至少占一个 4 KiB 块。增量 WAL 保留脏页的完整基底，并验证前驱 pageLSN 和重建后的整页 CRC；checkpoint、回收和并发写回都必须保留基底直到数据页持久化。尚无固定注册缓冲区或 NVMe passthrough。
- 共享 I/O 调度将常规请求与批量刷脏分开限额，按文件轮转；已提交到内核的请求不会被高优先级请求抢占。Linux/Darwin 在窗口尚有空位时，使用有时限的完成等待重新检查新请求；这不是即时唤醒或硬实时延迟保证。同文件 Sync 期间的缺页读仍需要等待，共享队列基础设施故障可能影响多个文件。
- 结构修改使用一个结构锁；同一叶页修改会短暂串行；没有叶页合并。尚未证明吞吐和延迟满足特定 NVMe 设备目标。
- 可选 AES-256-GCM 页/WAL 加密，通过 `Config.EncryptionKey` 配置 32 字节原始密钥。明文 v07 不变；加密使用独立 envelope，当前不提供原地转换或在线换钥，具体边界见[页加密](page-cipher.md)。
- 不提供旧格式迁移、旧版 Cursor 接口。旧 B-tree、mmap 存储、页缓存和配套测试已从当前实现移除，可通过 Git 历史查看。
- 当前开发机实际执行了 macOS 原生 I/O 测试；CI 中已定义 Linux/Windows 原生测试，本轮在本机只验证了交叉编译。交叉编译不等于运行时验证。
- 恢复测试模拟进程崩溃、日志尾部撕裂和部分结构更新；不替代真实掉电、设备缓存故障及文件系统故障测试。依赖设备和文件系统正确实现持久化屏障。
