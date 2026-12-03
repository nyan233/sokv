# sokv

sokv 是一个 Go 嵌入式有序 KV 存储引擎。本分支重写了原来的实验实现：使用并发 B-link Tree、MVCC、ARIES 恢复协议、有限容量 Buffer Pool，以及平台原生的无缓存异步 I/O。

磁盘格式为 v05，数据库由 `name.data`、`name.wal`、`name.wal.alt`、`name.control` 四个文件组成。两个 WAL 文件交替复用，控制文件决定当前有效的一份。v02/v03/v04 和旧版 `.dat` / `.record` 均不兼容，不提供迁移；请使用新的数据库目录。备份时必须在数据库静止状态下同时保存这四个文件。生产部署前仍需在目标设备上进行长时间故障测试和性能验证。

## 已实现的行为

- 多读多写；普通更新使用叶页短锁，结构修改单独串行化。所有树层级都有 exclusive high key 和右兄弟链接，支持叶页和内部页分裂、恢复时补全父节点更新。
- 统一的 MVCC 快照事务：读写事务在 Begin 时固定快照，后续读取始终基于该快照；写事务优先看到自己的未提交新增、更新和删除。
- 每个事务可选悲观或乐观策略，同一个 DB 可以混用。悲观模式在 `Put/Delete/GetForUpdate` 时加键锁；乐观模式先暂存私有写入，在 `Commit` 时锁定并验证写入和 `GetForUpdate` 声明的键。对 Begin 快照之后已被别人提交更新的键返回 `ErrConflict`。
- 普通 `Get/Scan` 不获取事务键锁或页写锁，也不登记读依赖，而是读取原子发布的完整页视图。不同键的写事务可并发，同页修改持有短页锁。`GetForUpdate` 显式保护点读依赖，包括不存在的键。
- 不提供 SQL 串行化保证；未保护的跨键读依赖仍可能发生 write skew。范围读取不会阻止其他事务插入，其结果仍保持 Begin 快照；`GetForUpdate` 不保护区间或谓词。
- ARIES 的 analysis / redo / undo、事务 prevLSN、pageLSN、dirty-page recLSN、CLR / undoNextLSN、逻辑撤销，以及不强制数据页落盘的 checkpoint。日志使用可压缩的完整页后镜像实现 redo，树结构动作只 redo、不 undo。
- STEAL / NO-FORCE Buffer Pool：固定容量，缓存命中直接读取不可变视图，写入和缺页使用 pin/unpin。CLOCK 优先淘汰清洁页；脏页达到容量的 75% 或缺少清洁 victim 时，唤醒共享刷脏器批量提交写入，并等待整批持久化完成。写页前强制对应 WAL 持久化；提交由 WAL 分组持久化完成，不要求全部数据页立即刷盘。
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

Darwin AIO 通过 Go `syscall.Syscall` 调用 `aio_read`、`aio_write`、`aio_error`、`aio_suspend` 和 `aio_return`，无需 cgo。64 位 `aiocb` 和数据缓冲区使用 `runtime.Pinner` 固定，回收完成后才释放。`aio_suspend` 使用会通知 Go 调度器的 `Syscall`，保持阻塞等待完成事件。直接使用 XNU syscall ABI 的平台兼容性由本库维护；Go 的常规 Darwin 封装使用 libSystem 的背景及源码见[设计文档](docs/storage-design.md)。

Linux 的数据文件、两个 WAL bank 和控制文件均以 `O_DIRECT | O_SYNC` 打开，写入成功完成即包含同步持久化，不再调用 `fsync/fdatasync`。Windows 使用 `NO_BUFFERING | WRITE_THROUGH`，不再调用 `FlushFileBuffers`。两者仍使用原生异步提交；同步持久化要求由写请求的完成状态承载。macOS 保留 `F_FULLFSYNC`，因为该平台普通 `O_SYNC` 不提供相同的设备缓存刷新保证，依据见[设计文档](docs/storage-design.md)。WAL 仍先合并逻辑记录再写入，保留 group commit；数据页则每次写入都要求同步持久化，减少独立系统调用不代表吞吐必然提高。

请求完成后即可补充队列空位，不等待整批最慢的请求。内部 `File.Sync` 保留为跨队列屏障：暂停新请求准入、等待所有 worker 已接收的请求完成；Linux/Windows 不追加刷盘调用，macOS 再执行 `F_FULLFSYNC`。每个 Future 的错误仍须单独检查。`Truncate` 使用同样的等待屏障，但不承诺单独截断操作已经持久化。WAL 轮换先持久化新 bank 和控制记录，再截断旧 bank 回收空间。

数据文件默认 `IOWorkers=4`、`QueueDepth=256`（每 worker），Linux 创建 4 个独立 io_uring，合计最多 1024 个在途请求。Linux/Darwin 的每个 worker 是独立的提交/回收循环，由 Go 调度，不固定 OS 线程或 CPU；Darwin 每 worker 的原生 AIO 窗口仍上限 16。Windows 使用一个文件句柄/IOCP、独立提交协程及配置数量的完成线程，总在途窗口为 workers × depth。两个 WAL bank 和控制文件各保留单 worker，同样使用配置的 QueueDepth。

## 使用

需要 SQL 时可使用独立的 [`sokv/sql`](sql/README.md) 包：通过 `database/sql.OpenDB(sokvsql.NewConnector(kv))` 接入标准连接池、预编译语句和事务，支持基础 CREATE/DROP TABLE、INSERT/SELECT/UPDATE/DELETE。PingCAP parser 生成 AST，本包编译为 opcode 并通过 VM 操作 sokv。表结构、默认值和行使用二进制 SQL v2 编码，不兼容旧 JSON 表；对比压测见 [SQL 存储结果](docs/sql-storage-results.md)。SQL 初版采用表级写保护和 Begin 快照；范围查询目前全表扫描并在内存中物化结果，具体语法、标识符规则与并发边界见包文档。

```go
package main

import (
    "context"
    "log"

    "github.com/nyan233/sokv"
)

func main() {
    db, err := sokv.Open(sokv.Config{
        RootDir: "dbset",
        Name: "example",
        BufferPoolPages: 4096, // 32 MiB 原始页数据，解码视图和 WAL/事务元数据另计
        IOWorkers: 4,       // 数据文件的原生 I/O worker 数，默认 4
        QueueDepth: 256,    // 每 worker 的请求深度，默认 256；macOS 原生窗口上限 16
    })
    if err != nil { log.Fatal(err) }
    defer db.Close()

    tx, err := db.Begin(context.Background(), false) // false 表示可写事务
    if err != nil { log.Fatal(err) }
    defer tx.Close() // 未提交时回滚；提交后为 no-op
    if _, err = tx.Put([]byte("hello"), []byte("world")); err != nil {
        log.Fatal(err)
    }
    if err = tx.Commit(); err != nil { log.Fatal(err) }
}
```

`Get` 返回 `(value, found, error)`，`Delete` 返回删除前的值。`Scan(start, end)` 返回 `[start, end)` 的 Begin 快照加自身修改，`nil` 的 end 表示无上限。键按编码后的字节序排列，不支持自定义比较器。扫描目前会把结果收集到内存。

泛型入口 `NewBTreeDisk[K,V](config, keyCodec, valueCodec)` 和 `BeginWriteTx` / `BeginOnlyReadTx` 在 `api.go` 中封装当前 B-link/MVCC 引擎。`DB.Begin(ctx, readOnly)` 和泛型 `CreateTx` / `BeginTx` 统一使用 Begin 快照，不再提供 `Isolation` 选项。`Uint64Codec` 的大端编码保持数值顺序；JSON 编码不保证任意类型的语义排序。

### 选择并发策略

`Begin(ctx, false)` 默认使用 `Pessimistic`。需要乐观策略时使用 `BeginWithOptions`：

```go
tx, err := db.BeginWithOptions(ctx, sokv.TransactionOptions{
    Concurrency: sokv.Optimistic, // 改为 Pessimistic 即提前加锁
})
if err != nil { return err }
defer tx.Close()

// 只有业务判断依赖的点读需要显式保护；不存在的 key 也会被保护。
value, found, err := tx.GetForUpdate([]byte("guard"))
if err != nil { return err }
if found {
    if _, err = tx.Put([]byte("result"), value); err != nil { return err }
}
return tx.Commit()
```

| 操作 | `Pessimistic`（默认） | `Optimistic` |
| --- | --- | --- |
| `Get/Scan` | Begin 快照 + 自身写入，不登记依赖 | 同左 |
| `GetForUpdate` | 立即获取独占键锁，并检查快照是否过旧 | 登记点读依赖，在 Commit 时验证 |
| `Put/Delete` | 立即获取键锁、检查版本并写入未提交版本 | 私有暂存，Commit 时验证写入的键再应用 |
| 冲突时机 | 加锁或检查版本时可能提前失败 | 主要在 Commit 获取锁或验证版本时失败 |
| 锁释放 | 提交生效或回滚完成后 | 同左；提交阶段才开始获取事务键锁 |

所有写入的键都会检查版本，包括没有先调用 `Get` 的盲写，以及对不存在键的删除意图。检查的是自 Begin 后是否有更新提交，不是值是否相等；先改后改回、先插入再删除也不能绕过检查。只有 `GetForUpdate`、没有写入的可写事务仍会验证依赖。只读事务不能调用 `GetForUpdate`。

两种策略共用键锁管理器：旧事务可以等待年轻事务释放锁，年轻事务遇到旧持有者返回 `ErrConflict`，避免多键死锁。Context 可以取消等待。悲观模式也不保证总能成功：快照过旧或锁冲突仍需结束当前事务。

`Commit` 返回冲突时已回滚并关闭事务；在 `Put/Delete/GetForUpdate` 提前返回冲突后，应调用 `Close/Rollback` 释放已持有的资源，也可调用 `Commit` 完成失败清理。是否开始新事务由调用者决定，库不会自动重试业务回调，也无法撤销用户代码的外部副作用。泛型入口使用 `TxOption{IsWriteTx: true, Concurrency: sokv.Optimistic}`，并提供同名 `GetForUpdate` 方法。

乐观模式复制并暂存每个键的最终写入，重复修改会合并，准备期间不追加事务 WAL。提交时先锁定并验证全部依赖，再接入原有 ARIES 写入路径；应用期间仍可 checkpoint，失败后由 ARIES 撤销已经应用的部分。事务键锁会覆盖应用写入与持久化的整个阶段，大事务提交仍可能长时间持锁。验证和加锁工作随受保护键与写入键数量增长，不能把一次 `Commit` 调用视作常数开销。

- 同一事务内的方法会串行执行，不同事务可以并发。事务回调抛出 panic 时会回滚并继续传播 panic。
- `Commit` 的持久化屏障失败会返回 `ErrCommitUnknown`；数据库进入故障状态，需重开恢复后核对结果，不能盲目重试具有外部副作用的业务。
- `DB.Close` 阻止新事务并等待已有事务结束。调用方必须提交或关闭全部事务。
- `DB.Checkpoint()` 记录事务表、脏页表和当前空闲页，不强制数据页落盘。
- `DB.Vacuum()` / 泛型入口的 `Vacuum()` 执行版本与 WAL 回收，并返回 `VacuumStats`。它逐键尝试回收，不等待事务键锁，也不会等待旧读事务关闭；旧读者仍需要的页面延迟复用。checkpoint 捕获和最终 WAL 切换仍有短写屏障，已有读事务不获取这个屏障。
- 自动回收默认每分钟执行，当前 WAL 达到 64 MiB 时也会触发检查。`Config.VacuumInterval` 可调整周期，设为负数禁用自动回收；`Config.MaxWALBytes` 可调整阈值。阈值是触发条件，活跃写事务可能使 WAL 超过它。
- `DB.Stats()` 包含 `FreePages`、`WALBytes`、`WALGeneration`、`FirstLSN` 和 `LastLSN`；`LogRecords` 是当前保留的日志条数；`DirtyPages`、`DemandFlushes`、`DirtyEvictionWaits` 可观察清洁页储备和刷脏压力。后两项分别计刷脏唤醒执行次数、缺页等待事件，均不是物理 Sync 次数。

`IOWorkers` 可设为 1～64，`QueueDepth` 可设为 1～1024；设为 0 使用默认值。这些值控制应用侧 worker 和队列窗口，不配置内核后台线程数，也不保证映射到相同数量的 NVMe 硬件队列。队列满时提交会等待。

缓存容量统一使用 `BufferPoolPages`，默认 1024 页（8 MiB 原始页数据），最少 16 页。旧配置项 `MaxPageCacheSize`、`MaxFreeListPageCacheSize` 已移除。

## 当前限制

- 回收仍需扫描树、构造键列表；还没有按固定工作预算增量调度。长事务保留历史版本；已经开始写入共享页面的事务还会保留撤销 WAL。乐观事务准备期间不保留撤销 WAL，但私有写集和显式读依赖驻留内存，暂未提供总大小限制或磁盘溢出。数据文件复用空闲页但不缩小；部分空闲槽页由 16 个分片的空间索引管理，索引及 WAL、事务、回收元数据驻留内存。Buffer Pool 容量不代表总内存上限；共享槽页更新仍会复制、记录完整页镜像，并可能产生分片竞争。
- WAL 打包消除记录级对齐浪费，但每个强制持久化批次仍至少占一个 4 KiB 块。共享版本页反复记录完整镜像仍有写放大；尚无增量 WAL、固定注册缓冲区或 NVMe passthrough。
- Linux/Darwin 目前仍由完成事件触发忙碌 worker 补位；若全部 worker 都在等待已有 I/O，新到达的请求不能直接唤醒其原生等待。共用准入队列没有读优先调度，Sync 期间的缺页读也需要等待。
- 结构修改使用一个结构锁；同一叶页修改会短暂串行；没有叶页合并。尚未证明吞吐和延迟满足特定 NVMe 设备目标。
- 不提供旧格式迁移、加密、旧版 Cursor 接口。旧 B-tree、mmap 存储、页缓存和配套测试已从本分支移除，可通过 Git 历史查看。
- 当前开发机实际执行了 macOS 原生 I/O 测试；CI 中已定义 Linux/Windows 原生测试，本轮在本机只验证了交叉编译。交叉编译不等于运行时验证。
- 恢复测试模拟进程崩溃、日志尾部撕裂和部分结构更新；不替代真实掉电、设备缓存故障及文件系统故障测试。依赖设备和文件系统正确实现持久化屏障。

## 验证

```sh
go test -race -count=1 -timeout 5m ./...
go vet ./...
go test -run '^$' -bench '^BenchmarkBLink' -benchtime=100x
# macOS 原生 AIO，无 cgo；race 工具本身仍要求开启 cgo。
CGO_ENABLED=0 go test -tags research -count=1 -timeout 5m ./...
```

测试只创建新的临时数据库，并将路径记录到测试输出。遵照仓库所有者的规则，测试不删除文件，也不清理旧的 `testdata`；需要自行批准并清理临时产物。`.github/workflows/storage.yml` 定义三平台运行测试及 Linux arm64 编译检查。

go-ycsb 的 sokv / bbolt / Badger / Pebble 独立测试模块见 [benchmarks/ycsb](benchmarks/ycsb/README.md)，实测结果见 [docs/ycsb-kv-results.md](docs/ycsb-kv-results.md)。

多 worker 的配置、跨队列屏障与新旧版本对照见 [docs/io-workers-results.md](docs/io-workers-results.md)。

首轮布局/缓存优化实测与复现命令见 [docs/nvme-optimization-results.md](docs/nvme-optimization-results.md)；macOS 本地数字不代表 Linux NVMe 性能。

设计不变量和源资料见 [docs/storage-design.md](docs/storage-design.md)。MIT License。
