# sokv/sql

在 sokv 上使用标准 `database/sql`，无需启动 SQL 服务。一个文件数据库可以包含多个表，每个表和二级索引各使用一棵独立的 Bucket B-tree。

SQL 是独立的 Go module `github.com/nyan233/sokv/sql`，TiDB parser 及其依赖由这个 module 管理。仅使用 KV 时，导入 `github.com/nyan233/sokv` 即可。

在使用 SQL 的应用中安装：

```sh
go get github.com/nyan233/sokv/sql
```

应用会选用拆分后的 KV 版本。在本仓库中，SQL 子模块通过本地 `replace` 使用同一 checkout 的 KV 代码，可从仓库根目录运行 `go -C sql test ./...`。

## 快速上手

创建默认使用 CLOCK 的实例，打开文件 DB，再交给 SQL 连接池：

```go
import (
    "database/sql"
    "fmt"

    "github.com/nyan233/sokv"
    sokvsql "github.com/nyan233/sokv/sql"
)

func example() error {
    instance, err := sokvsql.NewInstance(sokv.InstanceConfig{})
    if err != nil { return err }
    defer instance.Close()
    kv, err := instance.Open(sokv.Config{RootDir: "data", Name: "example"})
    if err != nil { return err }
    defer kv.Close()
    db := sql.OpenDB(sokvsql.NewConnector(kv))
    defer db.Close() // 只关闭连接池，kv 由调用方关闭

    if _, err := db.Exec(`CREATE TABLE users (
        id INTEGER PRIMARY KEY AUTO_INCREMENT,
        name TEXT NOT NULL,
        INDEX users_name (name)
    )`); err != nil {
        return err
    }
    result, err := db.Exec(`INSERT INTO users(name) VALUES (?)`, "Alice")
    if err != nil {
        return err
    }
    id, err := result.LastInsertId()
    if err != nil {
        return err
    }
    var name string
    if err := db.QueryRow(`SELECT name FROM users WHERE id = ?`, id).Scan(&name); err != nil {
        return err
    }
    fmt.Println(name) // Alice
    return nil
}
```

在新数据库上运行此例。参数使用 `?`；事务通过 `db.BeginTx`、`tx.Commit` 和 `tx.Rollback` 管理，也支持预编译语句和 Context 接口。先关闭 SQL 连接池，再关闭底层 KV。

`AUTO_INCREMENT` 用于整数主键：INSERT 省略该列，或传 `NULL`、`DEFAULT`、`0` 时生成 ID；显式大值推进上限，小值不降低上限。删除行及重启不会重用已提交的计数值，事务回滚则同时回滚计数器。普通多行 INSERT 的 `LastInsertId()` 返回第一个生成 ID，没有生成 ID 返回 `(0, nil)`。[完整语义](../docs/sql-design.md#自增主键)

底层 KV 可以由 `sokv.Open` 或自建的 `Instance.Open` 打开。同一实例下的文件 DB、SQL 连接和表共享缓存总预算；替换策略在 Instance 创建时确定。`sokvsql.NewInstance` 默认 CLOCK，`sokv.NewInstance` 默认 S3-FIFO，均尊重显式配置；SQL Connector 借用文件 DB，沿用实例策略，不拥有或修改实例。先关闭 SQL 连接池，再关闭文件 DB 或整个实例，见[实例与文件数据库](../docs/kv-guide.md#实例与文件数据库)。

使用加密库时，在 `instance.Open` 的 `sokv.Config` 中设置 `EncryptionKey: key`（32 字节随机原始密钥），然后照常创建 Connector。表、索引、表结构和自增计数器随底层页/WAL 一起加密。[使用方法与限制](../docs/page-cipher.md)。

## GORM

适配包位于 `github.com/nyan233/sokv/sql/gorm`，可复用已有 SQL 连接池：

```go
import (
    sokvgorm "github.com/nyan233/sokv/sql/gorm"
    "gorm.io/gorm"
)

type User struct {
    gorm.Model
    Name string
}

// sqlDB 是前面通过 sql.OpenDB 创建的连接池。
orm, err := gorm.Open(sokvgorm.New(sqlDB), &gorm.Config{})
if err != nil { return err }
if err := orm.AutoMigrate(&User{}); err != nil { return err }
u := User{Name: "Alice"}
if err := orm.Create(&u).Error; err != nil { return err }
// u.ID 已回填；CreatedAt / UpdatedAt 和软删除可直接使用。
```

支持基本 CRUD、批量 ID 回填、时间字段、Preload、UPSERT 和常用迁移。关联迁移需显式设置 `DisableForeignKeyConstraintWhenMigrating: true`；没有数据库外键约束。不支持嵌套事务/保存点。[完整示例与支持范围](gorm/README.md)

## 表结构与时间

```sql
ALTER TABLE users ADD COLUMN joined_at TIMESTAMP;
ALTER TABLE users ADD COLUMN state TEXT NOT NULL DEFAULT 'active';
ALTER TABLE users RENAME COLUMN name TO display_name;
SHOW COLUMNS FROM users;
SHOW INDEX FROM users;
SELECT id FROM users WHERE id IN (1, 2, 3);
```

Go 中用 `time.Time` 写入/读取 TIMESTAMP、DATETIME 和 DATE；时间统一为 UTC。结构查询也可使用 `sokvsql.DescribeTable(ctx, sqlDB, "users")`。[迁移、旧行兼容与 UPSERT 语义](../docs/sql-gorm-design.md)

## 独立读池和单连接写池

`sokvsql.OpenReadWritePools(kv)` 返回一个只读连接池和一个单连接写池。普通查询交给读池，DDL、DML 和需要同时读写的事务交给写池。写请求等到拿到写连接后才开启事务，读池可以在此期间用独立连接读取 MVCC 快照。

```go
read, write := sokvsql.OpenReadWritePools(kv)
defer read.Close()
defer write.Close()
```

单写排队适用于通过这个写池提交的请求。应用需要并发写入时，可设置 `write.SetMaxOpenConns(n)`，或使用 `sql.OpenDB(sokvsql.NewConnector(kv))`；同表不同记录也能并发写。

自增表的 INSERT 和修改主键的 UPDATE 还会持有该表的计数器 key 锁，直到事务结束，同表操作可能等待或返回冲突。不同表的计数器独立，普通快照读不获取计数器锁。

## 支持范围

- `ALTER TABLE`、`SHOW/DESCRIBE`、`IN/NOT IN`、`INSERT IGNORE`、`ON DUPLICATE KEY UPDATE`。
- `CREATE/DROP TABLE`、`CREATE [UNIQUE] INDEX`、`DROP INDEX ... ON ...`、`INSERT/SELECT/UPDATE/DELETE`、`WHERE`、`ORDER BY`、`LIMIT`、`COUNT(*)`。
- `INNER JOIN`、`LEFT JOIN`、`RIGHT JOIN`、`CROSS JOIN`、逗号分隔的多表 `FROM`，支持表别名和 `alias.column`、`alias.*`。
- `GROUP BY`，以及 `COUNT(*)`、`COUNT(expr)`、`SUM`、`AVG`、`MIN`、`MAX`。分组结果可按聚合表达式或投影别名排序。
- `INTEGER`、`REAL`、`TEXT`、`BOOLEAN`、`BLOB`、`TIMESTAMP/DATETIME`、`DATE`，支持单列主键、整数主键 `AUTO_INCREMENT`、二级索引、`UNIQUE`、`NOT NULL` 和常量默认值。
- Begin 快照及事务内读到自己的写入；同表不同记录可并发写，同一行/唯一索引键可能冲突。DDL 独占表的写权限，普通快照读继续。

主键等值查询直接查表 Bucket。二级索引支持最左等值前缀和下一列的范围查找，例如 `EXPLAIN SELECT id FROM users WHERE name = ?` 返回 `index range` 和 `users_name`。DML 在同一事务维护索引，建索引时回填现有行。复杂谓词和混合数值比较的回退条件见[查询计划](../docs/sql-design.md#查询计划)。

单表 `ORDER BY id DESC LIMIT 50` 可沿主键倒序读取并提前停止。复合索引也能提供顺序，例如索引 `(conversation_id, sent_at)` 对应 `WHERE conversation_id=? ORDER BY sent_at DESC,id DESC LIMIT 50`；不匹配索引的小 LIMIT 排序使用 Top-N。[用法、EXPLAIN 和边界](../docs/sql-ordered-scans.md)

例如，统计每个用户的订单数，保留没有订单的用户：

```sql
SELECT u.id, u.name, COUNT(o.id) AS order_count
FROM users AS u
LEFT JOIN orders AS o ON o.user_id = u.id
GROUP BY u.id, u.name
ORDER BY order_count DESC, u.id
```

执行错误可能使整个显式事务回滚。当前版本可读取 SQL catalog v3/v4/v5 表定义；更早格式的迁移要求见[格式兼容性](../docs/sql-design.md#存储与边界)。[事务与错误处理](../docs/sql-design.md#事务与并发)

## Benchmark

TPC-C 派生负载：提前锁定主记录再处理索引，修复了行已冲突时仍先等待索引的情况；1／4／8 客户端各三轮对照未见稳定吞吐提升。[行锁范围、验证与原始结果](../docs/sql-row-lock-results.md)。

后续延迟 BEGIN 和组提交调度优化：27 个样本对照，4／8 客户端吞吐中位数提高约 21%／22%，p99 降低约 44%／51%；8 客户端 p95 增加约 44%，重试次数增加。[完整结果与取舍](../docs/wal-lazy-begin-results.md)。

ORDER BY/LIMIT：同样 20,000 行、取 50 行，优化前后中位数：主键倒序 **74.152 ms → 39.833 μs**，复合索引倒序 **107.178 ms → 65.450 μs**；无索引 Top-N **77.194 ms → 63.700 ms**。M1 Pro / macOS，3 × 20 次；索引场景的收益包含减少工作集后的缓存命中改善。[完整条件与原始结果](../benchmarks/sql-order/README.md)

IN 多点查找：10,000 行表查询 8 个主键，M1 Pro / macOS，3 次中位数，`IN` 为 **9.902 μs**，等价 OR 扫描为 **11.403 ms**。这是访问路径对照，不是整体数据库提速。[条件和原始结果](../benchmarks/sql-gorm/README.md)

自增主键与显式主键的单写持久提交对照：M1 Pro / macOS，3 次中位数，单行语句 4.688 → 4.766 ms（+1.7%），64 行语句 5.655 → 5.680 ms（+0.4%）。这不代表同表多写吞吐；[条件、分配量与原始数据](../benchmarks/sql-autoincrement/README.md)。

旧版二进制格式与 JSON 实现的五轮中位数，Apple M1 Pro / macOS，测量早于 Bucket 和二级索引：

| 操作 | JSON | 二进制 |
| --- | ---: | ---: |
| 含 1 KiB BLOB 的行解码 | 11.91 μs | 0.344 μs |
| 完整扫描 512 行 | 6.545 ms | 0.588 ms |
| 扫描并更新一行 | 10.85 ms | 7.32 ms |

扫描使用热缓存。持久插入没有稳定提速；8192 行批量插入样本的数据文件缩小 32.2%，保留的 WAL 增大 8.7%。[完整报告与原始数据](../docs/sql-storage-results.md) · [复现方法](../benchmarks/sql-storage/README.md)。

当前版本的五轮对照：2,048 行热数据的等值查询，全扫描约 929 μs，二级索引约 4.9 μs；单行持久插入增加一个索引后分配量增加约 43%，耗时中位数约增加 1% 且范围重叠。[Bucket/索引报告及全部样本](../docs/bucket-index-results.md)。可从仓库根目录运行 `go -C sql test -run '^$' -bench 'BenchmarkSQLSecondaryIndex' -benchmem` 复现。

## 更多文档

[完整语法与类型](../docs/sql-design.md#sql-子集) · [事务语义](../docs/sql-design.md#事务与并发) · [编译与执行](../docs/sql-design.md#ast-编译与指令执行) · [存储格式](../docs/sql-design.md#存储与边界) · [返回项目首页](../README.md)
