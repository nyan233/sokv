# sokv/sql

在 sokv 上使用标准 `database/sql`：支持基础建表、插入、查询、更新和删除，无需启动 SQL 服务。

## 快速上手

先按 [KV 示例](../README.md#快速上手) 打开 `*sokv.DB`，再将它交给 SQL 连接池：

```go
import (
    "database/sql"
    "fmt"

    "github.com/nyan233/sokv"
    sokvsql "github.com/nyan233/sokv/sql"
)

func example(kv *sokv.DB) error {
    db := sql.OpenDB(sokvsql.NewConnector(kv))
    defer db.Close() // 只关闭连接池，kv 由调用方关闭

    if _, err := db.Exec(`CREATE TABLE users (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL
    )`); err != nil {
        return err
    }
    if _, err := db.Exec(`INSERT INTO users VALUES (?, ?)`, 1, "Alice"); err != nil {
        return err
    }
    var name string
    if err := db.QueryRow(`SELECT name FROM users WHERE id = ?`, 1).Scan(&name); err != nil {
        return err
    }
    fmt.Println(name) // Alice
    return nil
}
```

在新数据库上运行此例。参数使用 `?`；事务通过 `db.BeginTx`、`tx.Commit` 和 `tx.Rollback` 管理，也支持预编译语句和 Context 接口。先关闭 SQL 连接池，再关闭底层 KV。

底层 KV 可以由 `sokv.Open` 或自建的 `Instance.Open` 打开。同一实例下的文件 DB、SQL 连接和表共享缓存预算；SQL Connector 借用文件 DB，不拥有实例。先关闭 SQL 连接池，再关闭文件 DB 或整个实例，见[实例与文件数据库](../docs/kv-guide.md#实例与文件数据库)。

## 支持范围

- `CREATE/DROP TABLE`、`INSERT/SELECT/UPDATE/DELETE`、`WHERE`、`ORDER BY`、`LIMIT`、`COUNT(*)`。
- `INTEGER`、`REAL`、`TEXT`、`BOOLEAN`、`BLOB`；单列主键、`NOT NULL` 和常量默认值。
- Begin 快照及事务内读到自己的写入；不同表可并发写，同表写事务串行。

目前查询仍扫描整表，没有 JOIN 或二级索引；不保证 SQL Serializable，也不会自动重试业务逻辑。执行错误可能使整个显式事务回滚，具体边界见[事务与错误处理](../docs/sql-design.md#事务与并发)。当前 SQL 格式不兼容旧 JSON 表，见[兼容性说明](../docs/sql-design.md#存储与边界)。

## Benchmark

二进制格式与旧 JSON 实现的五轮中位数，Apple M1 Pro / macOS：

| 操作 | JSON | 二进制 |
| --- | ---: | ---: |
| 含 1 KiB BLOB 的行解码 | 11.91 μs | 0.344 μs |
| 完整扫描 512 行 | 6.545 ms | 0.588 ms |
| 扫描并更新一行 | 10.85 ms | 7.32 ms |

扫描使用热缓存。持久插入没有稳定提速；8192 行批量插入样本的数据文件缩小 32.2%，保留的 WAL 增大 8.7%。[完整报告与原始数据](../docs/sql-storage-results.md) · [复现方法](../benchmarks/sql-storage/README.md)。

## 更多文档

[完整语法与类型](../docs/sql-design.md#sql-子集) · [事务语义](../docs/sql-design.md#事务与并发) · [编译与执行](../docs/sql-design.md#ast-编译与指令执行) · [存储格式](../docs/sql-design.md#存储与边界) · [返回项目首页](../README.md)
