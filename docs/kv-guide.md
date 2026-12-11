# KV 使用指南

[快速上手](../README.md#快速上手) · [存储设计](storage-overview.md)

## 打开数据库

```go
package main

import (
    "context"

    "github.com/nyan233/sokv"
)

func main() {
    db, err := sokv.Open(sokv.Config{
        RootDir: "dbset",
        Name: "example",
    })
    if err != nil { panic(err) }
    defer db.Close()

    tx, err := db.Begin(context.Background(), false) // false 表示可写事务
    if err != nil { panic(err) }
    defer tx.Close() // 未提交时回滚；提交后为 no-op
    if _, err = tx.Put([]byte("hello"), []byte("world")); err != nil {
        panic(err)
    }
    if err = tx.Commit(); err != nil { panic(err) }
}
```

`Get` 返回 `(value, found, error)`，`Delete` 返回删除前的值。`Scan(start, end)` 返回 `[start, end)` 的 Begin 快照加自身修改，`nil` 的 end 表示无上限。键和值统一为 `[]byte`，键按字节字典序排列，不支持自定义比较器。`Scan` 收集完整结果；`ScanPage` 和 `ScanPageReverse` 可以按批次正向或倒序读取，[用法和延续边界](buckets.md#分页扫描)。

回调入口 `NewBTreeDisk(config)` 和 `BeginWriteTx` / `BeginOnlyReadTx` 在 `api.go` 中封装当前 B-link/MVCC 引擎，使用非泛型 `*sokv.Tx`，可参考[回调事务示例](../example/quick_start.go)。`DB.Begin(ctx, readOnly)` 和回调入口的 `CreateTx` / `BeginTx` 统一使用 Begin 快照，不再提供 `Isolation` 选项。

## 字节 API 与调用方编码

```go
tree := sokv.NewBTreeDisk(sokv.Config{RootDir: "data", Name: "example"})
if err := tree.Init(); err != nil { panic(err) }
defer tree.Close()

err := tree.BeginWriteTx(func(tx *sokv.Tx) error {
    _, err := tx.Put([]byte("hello"), []byte("world"))
    return err
})
if err != nil { panic(err) }
```

`Get/GetForUpdate/Del` 返回 `([]byte, bool, error)`，`Put` 接收两个 `[]byte`，`Range` 接收 `func(key, value []byte) bool`，`MinKey/MaxKey` 返回 `[]byte`。空 value 可以存储；空 key 不合法。写入会复制调用方数据，读取结果由调用方持有，修改返回的字节不会修改数据库。

业务对象由调用方编码。需要无符号整数键保持数值顺序时，可使用标准库 `binary.BigEndian.AppendUint64(nil, id)`；字符串可用 `[]byte(text)`；复杂值可由应用选择 JSON、Protobuf 或其他格式。

**API 迁移：**`BTreeDisk`、`Tx` 不再有类型参数；构造函数移除 key/value codec 参数，根包的 `Codec`、`BytesCodec`、`Uint64Codec`、`JsonTypeCodec` 已移除。旧调用方需要显式传入字节。磁盘格式没有改变，已有键值也不会自动重编码：以前以大端整数键或 JSON value 写入的数据，仍应由应用按原有格式处理。

## 同文件多 Bucket

`tx.CreateBucketIfNotExists(name)` 创建或打开一棵独立 B-link 树，`tx.Bucket(name)` 打开已有树。Bucket 支持同名的 KV 方法和嵌套 Bucket 操作；默认 `tx.Get/Put` 继续操作默认树。一个事务可以原子修改多个 Bucket，各树共用文件 WAL 和页分配器，名称及内容都保持 Begin 快照与自身写入语义。普通 `Scan` 不列出子 Bucket，用 `BucketNames()` 枚举；[完整示例与生命周期说明](buckets.md)。

## 实例与文件数据库

`Instance` 管理共享资源，`DB` 表示一个文件数据库。`sokv.Open` 使用进程内的 `sokv.DefaultInstance()`；默认实例的所有文件数据库共用 **16,384 页，即 128 MiB 原始页数据**的缓存预算。页面按需分配，热点文件可以使用其他文件闲置的容量。

服务器可以创建自己的实例，独立控制总缓存预算和生命周期：

```go
instance, err := sokv.NewInstance(sokv.InstanceConfig{
    BufferPoolPages: 131072, // 整个实例共用 1 GiB 原始页容量
    IOWorkers: 0,           // 自动使用 runtime.NumCPU() 个 worker
    QueueDepth: 256,        // 每 worker 的请求深度；macOS 原生窗口上限 16
})
if err != nil { panic(err) }
defer instance.Close() // 关闭实例下的所有文件 DB，等待已有事务结束

users, err := instance.Open(sokv.Config{RootDir: "data", Name: "users"})
if err != nil { panic(err) }
defer users.Close()

events, err := instance.Open(sokv.Config{RootDir: "data", Name: "events"})
if err != nil { panic(err) }
defer events.Close()
// users 和 events 共用上述预算；各自通过 Begin 开启事务。
```

`Instance.Open` 在文件不存在时创建，存在时打开并恢复。同一实例不能重复打开同一路径，重复调用返回 `ErrAlreadyOpen`；关闭该文件 DB 后可以重开。不同实例的资源独立，文件独占锁仍阻止同时打开同一个数据库。

| 配置 | 含义 |
| --- | --- |
| `InstanceConfig.BufferPoolPages` | 实例总页数，0 为 16,384，最小 16；可以配置更大的服务器预算 |
| `InstanceConfig.BufferPoolPolicy` | 空值为 `BufferS3FIFO`；另支持 `BufferCLOCK`，[实现与选择依据](buffer-policy-implementation.md) |
| `Config.BufferPoolPages` | 可选的单文件使用上限，0 允许使用整个实例预算；非零必须在 16～实例总页数之间，不预留容量 |
| `InstanceConfig.IOWorkers` | 整个实例的原生 I/O worker 数；0 使用 `runtime.NumCPU()`，也可手动指定 |
| `InstanceConfig.QueueDepth` | 每 worker 的请求深度，0 为 256，显式范围 1～1024；macOS 原生窗口最多 16 |

**配置迁移：**原先通过 `Config.BufferPoolPages` 设置大于 16,384 的容量，现在需要先创建预算足够大的 `Instance`。不要把每个文件的上限相加当作实际分配量；所有文件的驻留页数之和受实例总预算约束。

`IOWorkers` 和 `QueueDepth` 已从文件 `Config` 移到 `InstanceConfig`，原有设置需要迁移到创建实例的位置。这些配置作用于实例下所有数据库的数据文件、两个 WAL bank 和控制文件，打开更多数据库不会另建一组 worker。WAL 编码和 group commit 协调器仍按数据库独立。

`Instance.Stats()` 返回总容量、`BufferPoolPolicy`、驻留页数、脏页数、已打开文件数、最终 `IOWorkers` / `QueueDepth` 配置，以及当前挂载文件的命中、缺页和淘汰统计。I/O 配置不表示实际设备队列深度；原生资源在首次打开文件时才初始化。`DB.Stats()` 继续观察单文件；其中 `BufferCapacity` 是该文件允许使用的上限。实例计数器汇总当前挂载文件，关闭文件后不保留其累计计数。

共享资源包括缓存总预算、跨文件刷脏压力调度、原生 I/O worker/队列和统计。所有文件和 Bucket 共用实例的 Buffer Pool Manager 管理锁与替换策略；KV 的 `NewInstance` 默认 S3-FIFO，SQL 的 `NewInstance` 默认 CLOCK。已有 DB 接入 SQL 时沿用所属实例策略。每个文件的句柄与持久化屏障保持独立；每个数据库的 WAL、事务/锁、恢复状态和刷脏执行器仍独立。事务只能操作其所属文件 DB。SQL 连接和表通过所用的文件 DB 参与实例缓存。回调入口可使用 `NewBTreeDiskWithInstance(instance, config)`，`NewBTreeDisk(config)` 使用默认实例。

`DB.Close()` 只关闭该文件并归还缓存容量；`Instance.Close()` 拒绝新文件和新事务，等待已有事务结束，再关闭全部文件。先关闭 SQL 连接池，并提交或关闭全部事务。`DefaultInstance().Close()` 永久关闭进程默认实例，独立生命周期应使用 `NewInstance`。

原生 I/O 初始化失败会由 `Open` 返回，清理局部资源后允许再次尝试；运行期间 ring、完成等待或 IOCP 的基础设施故障会使共享引擎停止接受 I/O。这种情况下应关闭受影响的实例，再用新实例打开文件恢复；库不自动重放事务或替换故障引擎。单次读写错误仍通过对应请求返回。

页容量不是进程 RSS 上限：解码视图、每个文件的 WAL 缓冲、事务状态及 I/O 请求等另外占用内存。在多个文件同时占满缓存、分配新页且没有可回收页时，操作可能返回 `ErrBufferFull`；调用方应结束当前事务，再决定是否重试。

## 选择并发策略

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

`Commit` 返回冲突时已回滚并关闭事务；在 `Put/Delete/GetForUpdate` 提前返回冲突后，应调用 `Close/Rollback` 释放已持有的资源，也可调用 `Commit` 完成失败清理。是否开始新事务由调用者决定，库不会自动重试业务回调，也无法撤销用户代码的外部副作用。回调入口使用 `TxOption{IsWriteTx: true, Concurrency: sokv.Optimistic}`，并提供同名 `GetForUpdate` 方法。

乐观模式复制并暂存每个键的最终写入，重复修改会合并，普通 KV 准备期间不追加事务 WAL；创建 Bucket 可以提前写入只 redo 的树结构页，目录条目仍在提交阶段发布。提交时先锁定并验证全部依赖，再接入原有 ARIES 写入路径；应用期间仍可 checkpoint，失败后由 ARIES 撤销已经应用的部分。事务键锁会覆盖应用写入与持久化的整个阶段，大事务提交仍可能长时间持锁。验证和加锁工作随受保护键与写入键数量增长，不能把一次 `Commit` 调用视作常数开销。

- 同一事务内的方法会串行执行，不同事务可以并发。事务回调抛出 panic 时会回滚并继续传播 panic。
- `Commit` 的持久化屏障失败会返回 `ErrCommitUnknown`；数据库进入故障状态，需重开恢复后核对结果，不能盲目重试具有外部副作用的业务。
- `DB.Close` 阻止新事务并等待已有事务结束。调用方必须提交或关闭全部事务。
- `DB.Checkpoint()` 记录事务表、脏页表和当前空闲页，不强制数据页落盘。
- `DB.Vacuum()` / 回调入口的 `Vacuum()` 执行版本与 WAL 回收，并返回 `VacuumStats`。它逐键尝试回收，不等待事务键锁，也不会等待旧读事务关闭；旧读者仍需要的页面延迟复用。checkpoint 捕获和最终 WAL 切换仍有短写屏障，已有读事务不获取这个屏障。
- 自动回收默认每分钟执行，当前 WAL 达到 64 MiB 时也会触发检查。`Config.VacuumInterval` 可调整周期，设为负数禁用自动回收；`Config.MaxWALBytes` 可调整阈值。阈值是触发条件，活跃写事务可能使 WAL 超过它。
- `DB.Stats()` 包含 `FreePages`、`WALBytes`、`WALGeneration`、`FirstLSN` 和 `LastLSN`；`LogRecords` 是当前保留的日志条数；`DirtyPages`、`DemandFlushes`、`DirtyEvictionWaits` 可观察清洁页储备和刷脏压力。后两项分别计刷脏唤醒执行次数、缺页等待事件，均不是物理 Sync 次数。

`InstanceConfig.IOWorkers` 的显式范围为 1～`max(64, runtime.NumCPU())`，0 自动选择逻辑 CPU 数，不受 `GOMAXPROCS` 配置影响；不是动态 CPU 配额控制器。`QueueDepth` 的显式范围为 1～1024，0 为 256。这些值控制应用侧 worker 和队列窗口，不配置内核后台线程数，也不保证映射到相同数量的 NVMe 硬件队列。默认值不保证适合所有设备，可通过独立实例手动调整。

Linux/Windows 的实例原生在途预算为 workers × depth，macOS 为 workers × min(depth, 16)，软件排队的请求另计。共享调度区分常规请求和批量刷脏，在类内轮转服务文件。队列满时提交等待；一个文件的 Sync/Truncate/Close 只约束该文件已接收的请求，其他文件可继续 I/O。共享设备带宽与原生队列仍可能使文件间相互影响。

缓存总量由 `InstanceConfig.BufferPoolPages` 控制，具体配置见[实例与文件数据库](#实例与文件数据库)。旧配置项 `MaxPageCacheSize`、`MaxFreeListPageCacheSize` 已移除。

## 验证与压测


```sh
go test -race -count=1 -timeout 5m ./...
go vet ./...
go test -run '^$' -bench '^BenchmarkBLink' -benchtime=100x
# macOS 原生 AIO，无 cgo；race 工具本身仍要求开启 cgo。
CGO_ENABLED=0 go test -tags research -count=1 -timeout 5m ./...
```

测试只创建新的临时数据库，并将路径记录到测试输出。遵照仓库所有者的规则，测试不删除文件，也不清理旧的 `testdata`；需要自行批准并清理临时产物。`.github/workflows/storage.yml` 定义三平台运行测试及 Linux arm64 编译检查。

go-ycsb 的 sokv / bbolt / Badger / Pebble 独立测试模块见 [benchmarks/ycsb](../benchmarks/ycsb/README.md)，实测结果见 [docs/ycsb-kv-results.md](ycsb-kv-results.md)。

实例共享 I/O、CPU 自动配置、跨文件屏障和性能限制见[共享 I/O 验证与性能](shared-io-results.md)。早期按文件配置多 worker 的实验保留在[历史 I/O 对照](io-workers-results.md)。

实例共享缓存的容量利用、单文件读写和四文件并发写对比见[共享缓存验证与性能](instance-results.md)。

首轮布局/缓存优化实测与复现命令见 [docs/nvme-optimization-results.md](nvme-optimization-results.md)；macOS 本地数字不代表 Linux NVMe 性能。

设计不变量和源资料见 [存储设计](storage-design.md)。

## 页加密

`Open` / `Instance.Open` 的 `Config.EncryptionKey` 可设置 32 字节随机原始密钥；每次重开提供同一密钥。数据页、WAL 和恢复锚点都加密，缓存命中读保持原路径。不给密钥时使用原明文格式，已有明文库不会自动转换。[示例、密钥使用上限、错误类型与恢复限制](page-cipher.md)。
