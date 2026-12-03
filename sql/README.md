# sokv/sql

一个直接叠加在 sokv 上的嵌入式 SQL 小包，提供标准 `database/sql/driver` 接口。没有新增外部依赖，不启动 SQL 服务，也不改变 KV 引擎和 v05 磁盘格式。

## 接入

```go
import (
    "context"
    "database/sql"

    "github.com/nyan233/sokv"
    sokvsql "github.com/nyan233/sokv/sql"
)

func example(kv *sokv.DB) error {
    db := sql.OpenDB(sokvsql.NewConnector(kv))
    defer db.Close() // 只关闭 SQL 连接池；kv 仍由调用方管理
    db.SetMaxOpenConns(8)

    if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        active BOOLEAN DEFAULT TRUE
    )`); err != nil {
        return err
    }

    tx, err := db.BeginTx(context.Background(), &sql.TxOptions{
        Isolation: sql.LevelSnapshot,
    })
    if err != nil { return err }
    defer tx.Rollback()

    if _, err := tx.Exec(`INSERT INTO users (id, name) VALUES (?, ?)`, 1, "Alice"); err != nil {
        return err
    }
    var name string
    // 不用等 Commit，本事务已能读到 Alice。
    if err := tx.QueryRow(`SELECT name FROM users WHERE id = ?`, 1).Scan(&name); err != nil {
        return err
    }
    return tx.Commit()
}
```

入口是 `sql.OpenDB(NewConnector(kv))`，没有全局注册的驱动名或路径 DSN。一个 KV 可以共享给多个 SQL 连接池。先结束事务、关闭 SQL 连接池，再关闭 KV；连接池不会代替调用方关闭 KV。

支持 `Exec/Query/QueryRow` 及其 Context 版本、`Prepare`、`Tx.Stmt`、`BeginTx`、`Commit/Rollback`、`Ping` 和连接池。预编译语句缓存解析结果，执行时读取当前事务可见的 schema。参数使用 `?`，由 `database/sql` 完成标准参数转换和 `driver.Valuer` 调用；本层接收 `nil/int64/float64/bool/string/[]byte`。不接受命名参数或 `time.Time`；时间可由应用编码成 INTEGER/TEXT。参数不参与 SQL 字符串拼接。

`RowsAffected` 返回匹配并写入/删除的行数，DDL 返回 0。必须显式提供主键，不生成 ID；`LastInsertId` 返回 `ErrUnsupported`。`Rows.Columns` 支持列名/别名，暂不提供可选的列类型元信息接口。

## SQL 子集

| 操作 | 支持内容 |
| --- | --- |
| DDL | `CREATE TABLE [IF NOT EXISTS]`、`DROP TABLE [IF EXISTS]`，均可放进事务 |
| 表约束 | 一个单列 `PRIMARY KEY`，列级或表级声明；`NOT NULL`；常量/参数表达式 `DEFAULT` |
| 插入 | `INSERT INTO t [(columns)] VALUES (...), (...)` |
| 查询 | `SELECT *` 或列/标量表达式、`AS`、可选 `FROM`、`WHERE`、`ORDER BY column [ASC/DESC]`、`LIMIT n [OFFSET m]` |
| 聚合 | 单独的 `COUNT(*)`，可带 `AS` 和 `WHERE` |
| 更新 | `UPDATE t SET c = expression, ... [WHERE ...]`；右侧表达式均读取该行修改前的值 |
| 删除 | `DELETE FROM t [WHERE ...]` |
| 表达式 | 字面量、`?`、列、括号、`+ - * /`、比较、`AND OR NOT`、`IS [NOT] NULL` |

每次调用执行一条语句，允许末尾分号、`--` 和 `/* ... */` 注释。事务控制通过 Go 的 `BeginTx/Commit/Rollback`，不解析 SQL `BEGIN/COMMIT`。

未加引号的 ASCII 标识符转为小写；双引号标识符保留大小写且可包含中文。名字为 1～63 字节，最多 256 列。字符串使用单引号，内部单引号写成 `''`。SQL 文本上限 4 MiB、100,000 token，表达式限制嵌套深度；大值通过参数传入。

| 类型 | Go 值与规则 |
| --- | --- |
| `INTEGER`（`INT/BIGINT`） | 有符号 int64，保留完整精度，运算溢出报错 |
| `REAL`（`FLOAT/DOUBLE`） | 有限 float64，可从 INTEGER 转入（遵循浮点舍入）；拒绝 NaN/Inf |
| `TEXT` | UTF-8 string，按字节比较 |
| `BOOLEAN`（`BOOL`） | bool |
| `BLOB` | []byte，通过参数传入；空非 nil 切片是空 BLOB，nil 切片是 NULL |

主键仅允许 INTEGER/TEXT，隐含 NOT NULL。编码后的主键（含命名空间和表名）不能超过 KV 的 1 KiB 限制；JSON 编码后的整行不能超过 64 MiB。整行按列类型编解码，INTEGER 不经 float64 中转，BLOB 使用 JSON base64，因此实际可用原始 BLOB 容量小于 64 MiB。

不进行字符串到数值的隐式转换。整数除法向零截断，浮点/整数混合运算输出 REAL，除零报错。混合 INTEGER/REAL 比较保留整数精度。NULL 使用 SQL 三值逻辑：`NULL = NULL` 为 NULL，`WHERE NULL` 不匹配；请使用 `IS NULL`。布尔表达式不承诺短路求值。升序 NULL 在前、降序 NULL 在后；没有 ORDER BY 时不保证输出顺序。ORDER BY 使用源表列名，不解析投影别名或列序号。

暂不支持 JOIN、子查询、GROUP BY、DISTINCT、其他聚合/函数、ALTER TABLE、二级索引、UNIQUE/外键/CHECK、复合主键、自动增长、UPSERT、RETURNING 或保存点。未知语法返回错误。主键更新会检查新键是否已占用；约束即时检查，不提供多行主键交换的延迟唯一性验证。

## 事务与并发

- `LevelDefault` 和 `LevelSnapshot` 均映射到 sokv 的 Begin 快照，事务能读到自己的未提交写入。支持 `ReadOnly`。其他隔离级别返回 `ErrUnsupported`，不会静默降级。
- 普通 SELECT 使用 MVCC，不获取表写锁。已有读事务在其他事务提交、删表或删表重建后，继续读取 Begin 时的表结构与行版本。
- 第一版使用**表级悲观写保护**：所有 DDL/DML 在执行前锁定并重写该表的 catalog 键，锁持续到事务结束。不同表可并发写；同表不同主键目前也不能并发写。KV 原有的更细粒度并发接口保持可用。
- 重写 catalog 即使字节未变化也生成新 MVCC 版本。因此旧快照尝试写表会返回 `sokv.ErrConflict`，避免范围 UPDATE/DELETE/DROP 遗漏其快照之后提交的行。零行 DML 同样推进版本；读取不推进版本。
- 等待锁沿用 KV 的 wait-die 策略，锁等待支持 context 取消。悲观保护仍可能因锁竞争或快照过旧报冲突，调用方决定是否另开事务，库不会自动重放业务逻辑。
- 普通读取不登记跨表依赖，**不保证 SQL Serializable**；涉及跨表业务不变量时仍可能发生写倾斜。暂未提供 SQL `FOR UPDATE` 或可选乐观策略。

驱动开始执行一条语句后，解析/绑定、查询、约束、存储或 context 错误会回滚**整个显式事务**，包括此前成功的语句；后续操作返回 `ErrTxAborted`，直到调用方 Commit/Rollback 结束它。失败事务的 Commit 返回错误，Rollback 完成清理。自动提交的多行语句也具有整体原子性，不保留前半部分。尚未到达驱动的 `database/sql` 参数转换/参数数量错误、Prepare 错误，以及调用方 `Rows.Scan` 转换错误不触发这一策略。

`ErrSyntax/ErrConstraint/ErrTableNotFound/ErrTableExists/ErrColumnNotFound/ErrUnsupported/ErrTxAborted` 可用 `errors.Is` 判断；底层 `sokv.ErrConflict/ErrCommitUnknown` 等身份保留。`ErrCommitUnknown` 仍表示持久化结果不确定，应重开恢复并核对结果，不能把它视作确定回滚。SQL 不回滚应用的外部副作用。

语句的 context 超时会使所在事务失效；后续回滚需要完成底层撤销和持久化，取消不承诺立即完成所有清理。当前查询先把候选行、排序和结果收集到内存，再交给 `database/sql.Rows`。自动提交查询返回 Rows 前已经释放 KV 快照；显式事务的快照保留到事务结束。

## 存储与边界

保留键前缀 `\x00sokv.sql/v1/`。catalog 保存表定义和默认值，行键包含表名与主键。应用可在同一个 KV 中使用其他命名空间，**不要直接修改 SQL 前缀下的键**，否则会绕过 schema 和并发保护。

表结构、行、DROP 清理全部进入同一个底层事务，持久化、MVCC、撤销、恢复和回收均由现有引擎负责。没有独立 SQL WAL。正常重开和异常进程退出后的恢复均有标准接口测试。

这是功能优先的初版：查询/范围修改目前扫描整表，主键等值查询也未下推为点查；LIMIT 不会限制扫描内存。JSON 行编码、全量结果物化和表级写保护不适合直接代表底层 KV 的 NVMe 性能。没有宣称 SQL 性能提升或完整 SQL 标准兼容。

运行验证：

```sh
CGO_ENABLED=0 go test ./sql
go test -race ./...
go test ./sql -run='^$' -fuzz=FuzzParser -fuzztime=10s -parallel=2
```

测试保留磁盘数据目录并记录路径，不主动删除文件。
