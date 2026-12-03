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
        BufferPoolPages: 4096, // 32 MiB 原始页数据，解码视图和 WAL/事务元数据另计
        IOWorkers: 4,       // 数据文件的原生 I/O worker 数，默认 4
        QueueDepth: 256,    // 每 worker 的请求深度，默认 256；macOS 原生窗口上限 16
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

`Get` 返回 `(value, found, error)`，`Delete` 返回删除前的值。`Scan(start, end)` 返回 `[start, end)` 的 Begin 快照加自身修改，`nil` 的 end 表示无上限。键按编码后的字节序排列，不支持自定义比较器。扫描目前会把结果收集到内存。

泛型入口 `NewBTreeDisk[K,V](config, keyCodec, valueCodec)` 和 `BeginWriteTx` / `BeginOnlyReadTx` 在 `api.go` 中封装当前 B-link/MVCC 引擎，可参考[泛型示例](../example/quick_start.go)。`DB.Begin(ctx, readOnly)` 和泛型 `CreateTx` / `BeginTx` 统一使用 Begin 快照，不再提供 `Isolation` 选项。`Uint64Codec` 的大端编码保持数值顺序；JSON 编码不保证任意类型的语义排序。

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

多 worker 的配置、跨队列屏障与新旧版本对照见 [docs/io-workers-results.md](io-workers-results.md)。

首轮布局/缓存优化实测与复现命令见 [docs/nvme-optimization-results.md](nvme-optimization-results.md)；macOS 本地数字不代表 Linux NVMe 性能。

设计不变量和源资料见 [存储设计](storage-design.md)。
