# sokv

sokv 是一个 Go 嵌入式有序 KV 存储引擎。本分支重写了原来的实验实现：使用并发 B-link Tree、MVCC、ARIES 恢复协议、有限容量 Buffer Pool，以及平台原生的无缓存异步 I/O。

磁盘格式为 v03，数据库由 `name.data`、`name.wal`、`name.wal.alt`、`name.control` 四个文件组成。两个 WAL 文件交替复用，控制文件决定当前有效的一份。v02 和旧版 `.dat` / `.record` 均不兼容，不提供迁移；请使用新的数据库目录。备份时必须在数据库静止状态下同时保存这四个文件。生产部署前仍需在目标设备上进行长时间故障测试和性能验证。

## 已实现的行为

- 多读多写；普通更新使用叶页短锁，结构修改单独串行化。所有树层级都有 exclusive high key 和右兄弟链接，支持叶页和内部页分裂、恢复时补全父节点更新。
- MVCC 版本链；`ReadCommitted` 每条语句捕获一次提交时间戳，支持读取自己的未提交修改。
- `Serializable` 使用严格两阶段键锁及保守的全索引谓词锁。范围查询会阻止其他事务修改整个索引，包括查询区间以外的键。Wait-die 防止死锁，年轻事务遇到冲突返回 `ErrConflict`，调用方需回滚并重试整个事务。
- ARIES 的 analysis / redo / undo、事务 prevLSN、pageLSN、dirty-page recLSN、CLR / undoNextLSN、逻辑撤销，以及不强制数据页落盘的 checkpoint。日志使用完整页后镜像实现 redo，树结构动作只 redo、不 undo。
- STEAL / NO-FORCE Buffer Pool：固定容量、pin/unpin、CLOCK 淘汰、并发缺页加载、后台批量刷脏。写页前强制对应 WAL 持久化；提交由 WAL 分组持久化完成，不要求全部数据页立即刷盘。
- MVCC vacuum：冻结已提交版本、移除旧链和已提交墓碑、回收未引用版本/溢出页和已终止事务状态；空闲页持久化后供新写入复用。活跃写事务所需的版本与 ARIES 撤销日志继续保留。
- WAL 回收：强制数据页和 checkpoint 落盘，复制仍需保留的日志，持久化控制记录后截断旧 WAL。LSN 始终递增。控制记录使用双槽和 CRC，并校验对应 WAL 的代次及必需的 checkpoint。
- 固定 16 KiB 数据页，4 KiB 内存地址、偏移和长度对齐，CRC32C 校验，最大 1 KiB 键和 64 MiB 值，支持溢出页。
- 数据库文件独占打开；错误关闭、panic、锁等待取消、正常重开、进程崩溃和恢复中再次中断均有针对性测试。

## 原生 I/O

| 平台 | 数据缓存策略 | 异步机制 | 要求 |
| --- | --- | --- | --- |
| Linux amd64 / arm64 | `O_DIRECT` | `io_uring` SQ/CQ | 内核支持 READ/WRITE 操作，文件系统支持 direct I/O，允许 io_uring 系统调用 |
| macOS amd64 / arm64 | `F_NOCACHE` | POSIX `aio_read` / `aio_write` | 开启 cgo，安装 Xcode Command Line Tools |
| Windows | `FILE_FLAG_NO_BUFFERING` | Overlapped I/O + IOCP | 文件系统/设备接受 4 KiB 对齐 |

平台不能提供所需能力时，打开数据库会报错，不会回退到缓存文件 I/O。macOS 的 `F_NOCACHE` 是该平台的无缓存机制，其语义不能视为 Linux `O_DIRECT` 的逐项等价物。异步请求完成前，缓冲区和控制结构保持存活并固定地址。Linux 使用 `fdatasync`，macOS 使用 `F_FULLFSYNC`，Windows 使用 `FlushFileBuffers` 完成持久化屏障。

## 使用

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
        BufferPoolPages: 4096, // 64 MiB 原始页数据，解码视图和 WAL/事务元数据另计
        QueueDepth: 64,
    })
    if err != nil { log.Fatal(err) }
    defer db.Close()

    tx, err := db.Begin(context.Background(), sokv.Serializable, false)
    if err != nil { log.Fatal(err) }
    defer tx.Close() // 未提交时回滚；提交后为 no-op
    if _, err = tx.Put([]byte("hello"), []byte("world")); err != nil {
        log.Fatal(err)
    }
    if err = tx.Commit(); err != nil { log.Fatal(err) }
}
```

`Get` 返回 `(value, found, error)`，`Delete` 返回删除前的值。`Scan(start, end)` 返回 `[start, end)` 的语句快照，`nil` 的 end 表示无上限。键按编码后的字节序排列，不支持自定义比较器。扫描目前会把结果收集到内存。

原有泛型入口 `NewBTreeDisk[K,V](config, keyCodec, valueCodec)` 和 `BeginWriteTx` / `BeginOnlyReadTx` 保留在 `api.go`。默认隔离级别为读已提交，可通过 `BeginTx` / `CreateTx` 的 `TxOption.Isolation` 选择串行化。`Uint64Codec` 的大端编码保持数值顺序；JSON 编码不保证任意类型的语义排序。

- 同一事务内的方法会串行执行，不同事务可以并发。事务回调抛出 panic 时会回滚并继续传播 panic。
- `Commit` 的持久化屏障失败会返回 `ErrCommitUnknown`；数据库进入故障状态，需重开恢复后核对结果，不能盲目重试具有外部副作用的业务。
- `DB.Close` 阻止新事务并等待已有事务结束。调用方必须提交或关闭全部事务。
- `DB.Checkpoint()` 记录事务表、脏页表和当前空闲页，不强制数据页落盘。
- `DB.Vacuum()` / 泛型入口的 `Vacuum()` 执行版本与 WAL 回收，并返回 `VacuumStats`。它等待当前执行中的语句结束，随后在整个回收期间暂停新语句；不要求空闲事务退出，也不等待键锁。
- 自动回收默认每分钟执行，当前 WAL 达到 64 MiB 时也会触发检查。`Config.VacuumInterval` 可调整周期，设为负数禁用自动回收；`Config.MaxWALBytes` 可调整阈值。阈值是触发条件，活跃写事务可能使 WAL 超过它。
- `DB.Stats()` 包含 `FreePages`、`WALBytes`、`WALGeneration`、`FirstLSN` 和 `LastLSN`；`LogRecords` 是当前保留的日志条数。

## 当前限制

- 回收会遍历存活树和版本链，强制刷脏、复制所需 WAL，期间暂停语句；还不是增量在线 GC。数据文件只复用空闲页，不缩小文件；树页没有合并。长事务会保留历史版本和从其 Begin LSN 开始的 WAL 后缀。WAL 索引、事务表、空闲页列表和回收标记驻留内存，Buffer Pool 容量不代表总内存上限。
- 完整页 WAL 使恢复和 torn-page 重放简单，但写放大较高。没有实现增量 WAL、压缩、固定注册缓冲区或 NVMe passthrough。
- 结构修改使用一个短期结构锁；范围谓词锁较粗；没有叶页合并。尚未证明吞吐和延迟满足特定 NVMe 设备目标。
- 不提供旧格式迁移、加密、旧版 Cursor 接口。旧源文件以 `//go:build ignore` 留存，避免未经批准删除文件。
- 当前开发机实际执行了 macOS 原生 I/O 测试；Linux/Windows 的运行测试由 CI 在对应平台执行。交叉编译不等于运行时验证。
- 恢复测试模拟进程崩溃、日志尾部撕裂和部分结构更新；不替代真实掉电、设备缓存故障及文件系统故障测试。依赖设备和文件系统正确实现持久化屏障。

## 验证

```sh
go test -race -count=1 -timeout 5m ./...
go vet ./...
go test -run '^$' -bench '^BenchmarkBLink' -benchtime=100x
```

测试只创建新的临时数据库，并将路径记录到测试输出。遵照仓库所有者的规则，测试不删除文件，也不清理旧的 `testdata`；需要自行批准并清理临时产物。`.github/workflows/storage.yml` 定义三平台运行测试及 Linux arm64 编译检查。

设计不变量和源资料见 [docs/storage-design.md](docs/storage-design.md)。MIT License。
