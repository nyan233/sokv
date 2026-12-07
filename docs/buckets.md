# Bucket：同一文件中的多棵树

一个 `DB` 可以包含默认 KV 树以及多个命名 Bucket。每个 Bucket 有自己的 B-link 树根，支持嵌套；它们共用该文件的页分配器、WAL 和事务。所属 `Instance` 继续管理共享 Buffer Pool 和 I/O worker。

## 创建、读写与提交

```go
tx, err := db.Begin(ctx, false)
if err != nil { return err }
defer tx.Close()

users, err := tx.CreateBucketIfNotExists([]byte("users"))
if err != nil { return err }
orders, err := tx.CreateBucketIfNotExists([]byte("orders"))
if err != nil { return err }

if _, err = users.Put([]byte("42"), []byte("Alice")); err != nil {
    return err
}
if _, err = orders.Put([]byte("1001"), []byte("user:42")); err != nil {
    return err
}
value, found, err := users.Get([]byte("42")) // 提交前可见自己的修改
if err != nil { return err }
_ = value
_ = found
return tx.Commit() // 两个 Bucket 的修改一起提交
```

Bucket 句柄属于取得它的事务，不能保存到事务之外或移交另一个事务。读事务也通过 `tx.Bucket(name)` 取得句柄；不存在时返回 `(nil, nil)`。新事务需要重新打开句柄。

## 接口

`Transaction` 与 `Bucket` 都提供以下方法；在 `Bucket` 上调用时操作它的直接子 Bucket。

| 方法 | 含义 |
| --- | --- |
| `Bucket(name)` | 打开快照可见的 Bucket，缺失返回 `nil, nil` |
| `CreateBucket(name)` | 创建一个空 Bucket，重名报错 |
| `CreateBucketIfNotExists(name)` | 创建或打开已有 Bucket |
| `DeleteBucket(name)` | 事务性删除 Bucket 及其嵌套内容 |
| `BucketNames()` | 按字节序返回可见的直接子 Bucket 名称 |

`Bucket` 的 `Get`、`GetForUpdate`、`Put`、`Delete`、`Scan` 与默认树上的同名事务方法有相同返回值。`Scan(start, end)` 只返回普通 KV，区间为 `[start, end)`，`nil` 的 end 表示无上限；子 Bucket 用 `BucketNames()` 枚举。Scan 收集完整结果；大量数据可用下面的分页接口。

名称与普通键一样是非空字节串，最多 `MaxKeySize` 字节。名称可以包含 NUL；不会按路径分隔符拆分。父树中的普通值与 Bucket 共用名称空间：对 Bucket 调用普通 `Get/Put/Delete/GetForUpdate`，或对普通值调用 Bucket 操作，会返回 `ErrIncompatibleValue`。不要用特殊 value 内容模拟 Bucket。

嵌套示例：

```go
tenant, err := tx.CreateBucketIfNotExists([]byte("tenant-1"))
if err != nil { return err }
events, err := tenant.CreateBucketIfNotExists([]byte("events"))
if err != nil { return err }
_, err = events.Put([]byte("event-1"), []byte("started"))
return err // 由外层决定 Commit / Rollback
```

## 分页扫描

`Transaction` 和 `Bucket` 均支持 `ScanPage(start,end,limit)` 与 `ScanPageReverse(start,end,limit)`，每批最多 limit 条普通记录（1～65536）。同一事务内保留快照和自身写入语义。倒序读取示例：

```go
var end []byte
for {
    rows, next, err := bucket.ScanPageReverse(nil, end, 128)
    if err != nil { return err }
    for _, row := range rows {
        // 使用 row.Key 和 row.Value，当前批次按键降序。
        _ = row
    }
    if next == nil { break }
    end = next
}
```

正向分页把 next 作为下次 start；倒序分页把 next 作为下次 end。只有 next 为 nil 才结束，空 rows 仍可能有后续批次。分页不获取范围锁，也不会改变事务冲突规则。[实现和复杂度](sql-ordered-scans.md#kv-分页)

## 并发与生命周期

- 一个文件的事务可以同时操作默认树和任意可见 Bucket，使用同一个 Begin 快照；所有修改一起提交或回滚。
- 创建、删除和重建名称也服从 MVCC。删除后同名重建得到一棵新的空树；旧读事务继续访问旧快照的树。
- 不同 Bucket 的相同 key 是不同锁对象；同一 Bucket 的不同 key 仍可并发写。Bucket 不会把普通写入变成整棵树的排他事务。
- 写入需要保护 Bucket 及祖先的生命周期；删除必须与这些写入协调。生命周期冲突立即返回 `ErrConflict`；普通键锁的等待受事务 Context 控制。快照读取不持有写入生命周期锁。
- 悲观、乐观两种策略继续适用。`GetForUpdate` 只保护点读依赖，不保护范围；库不会自动重试用户逻辑。
- 删除是事务性的逻辑删除，旧快照结束前相关页面不能复用。文件长度不会因删除 Bucket 而自动缩小。

普通版本剪枝继续在线执行；整棵已删除树的扫描回收需要一个没有活跃事务的 Vacuum 窗口，或在重启恢复时进行。有活跃事务时 Vacuum 跳过这一步，不等待长读事务结束。持续不断的事务可能让已删除树占用的空间延后回收。

这是一组与 bbolt 用途相近的接口，不是 bbolt 的源码兼容接口；并发模型仍是 sokv 的多读多写。

## SQL 表和索引

`database/sql` 连接的文件 DB 就是 SQL 数据库；表数据和各二级索引使用独立 Bucket。DDL、行修改和索引修改参与同一文件事务，失败时按 SQL 层已有约定回滚整个事务。SQL 管理的 Bucket/目录属于其存储格式，请通过 SQL 修改，避免绕过索引维护。

索引语法、查询计划和限制见 [SQL 使用指南](../sql/README.md) 与 [SQL 设计](sql-design.md)，实测见 [Bucket/索引性能报告](bucket-index-results.md)。Bucket 本身只提供有序 KV：用原生 KV 接口自行维护索引时，应把数据和索引放进同一事务。

## 保护范围写入

`bucket.Protect()` 共享保护 Bucket 和祖先，允许其他普通写事务并行；`bucket.ProtectExclusive()` 独占保护整个子树的写权限，可用于构建依赖完整快照的辅助索引。两者持续到事务结束，不阻塞普通快照读。普通 Put/Delete/GetForUpdate 已自动持有共享保护。

独占保护拒绝其他活动写事务，以及 Begin 后在子树中提交的写入；共享保护拒绝 Begin 后的独占变更。冲突返回 `ErrConflict` 并使当前事务失效，升级保护不会等待。即使事务使用 Optimistic，这些范围保护也在调用时获取。保护不自动登记普通 Get/Scan 的读集，不能据此宣称所有事务都可串行化。

## 格式

Bucket 使用 v07 磁盘格式：版本记录区分普通值与子树描述符，WAL 的逻辑撤销记录携带树身份。v06 及更早格式不能直接打开，也没有自动迁移。旧格式说明和性能报告作为历史记录保留；不要用旧版程序打开 v07 文件。
