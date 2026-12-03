# sokv/sql

一个直接叠加在 sokv 上的嵌入式 SQL 小包，提供标准 `database/sql/driver` 接口。语法解析使用 PingCAP 独立 parser 模块，编译成内部 opcode 后操作 sokv。表结构、默认值和行使用 SQL v2 二进制编码；不启动 SQL 服务，底层 KV 页/WAL 仍为 v05。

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

支持 `Exec/Query/QueryRow` 及其 Context 版本、`Prepare`、`Tx.Stmt`、`BeginTx`、`Commit/Rollback`、`Ping` 和连接池。预编译语句缓存不可变的 opcode 程序，执行时读取当前事务可见的 schema。参数使用 `?`，由 `database/sql` 完成标准参数转换和 `driver.Valuer` 调用；本层接收 `nil/int64/float64/bool/string/[]byte`。不接受命名参数或 `time.Time`；时间可由应用编码成 INTEGER/TEXT。参数不参与 SQL 字符串拼接。

`RowsAffected` 返回匹配并写入/删除的行数，DDL 返回 0。必须显式提供主键，不生成 ID；`LastInsertId` 返回 `ErrUnsupported`。`Rows.Columns` 支持列名/别名，暂不提供可选的列类型元信息接口。

## AST 编译与指令执行

依赖固定为 `github.com/pingcap/tidb/pkg/parser v0.0.0-20251126154744-e4e814fdc0af`，对应 [TiDB v8.5.4](https://github.com/pingcap/tidb/tree/v8.5.4/pkg/parser)。该模块要求 Go 1.22，兼容仓库的 Go 1.23 目标。只使用独立 parser 和其 `test_driver` 提供的简单字面量 AST 实现；字面量随后转换成 sokv 的标量类型，不依赖 TiDB 的执行层或完整类型系统。[上游接入说明](https://github.com/pingcap/tidb/blob/v8.5.4/pkg/parser/docs/quickstart.md)介绍了 parser driver 的用途。

```text
SQL → PingCAP lexer/yacc → AST → 子集检查与编译 → opcode 程序 → VM → sokv.Transaction
```

- `parser.go`：使用上游 parser，检查 AST 中的语句、选项、约束和表达式，只编译支持的语义。未知语法报 `ErrSyntax`，已解析但不支持的功能报 `ErrUnsupported`；parser warning 也不静默忽略。没有自写 lexer、Pratt parser 或语法降级路径。
- `opcode.go`：定义不可变的关系指令和标量栈指令。程序内没有 PingCAP AST 节点；参数按 SQL 文本偏移排序编号，不依赖 AST 的遍历顺序。
- `execute.go`：按指令打开/锁定表、绑定列、扫描、过滤、排序、截取、投影及增删改。每次执行创建独立 VM，预编译复用不会共享行、结果或旧 schema。
- `expression.go`：执行 PushLiteral/PushParameter/PushColumn 和算术、比较、NULL、布尔栈指令，不再递归遍历表达式树。

上游轻量字面量 driver 对超出容量的十进制数可能 panic；只有第三方解析调用被隔离为 SQL 输入错误，编译器和 VM 不捕获自身 panic。超出 int64 的整数字面量也会被拒绝，不会悄悄转换成丢失精度的 REAL。大 REAL 建议使用科学计数法（如 `1e200`）或参数，超出 parser 字面量容量时返回错误。

例如 `SELECT n + ? FROM t WHERE id > ? ORDER BY n LIMIT ?, ?` 编译为 `OpenRead → Bind → Scan → Filter → Sort → Slice → Project`；投影表达式为 `PushColumn(n) → PushParameter(0) → Add`。`COUNT(*)` 在 Slice 前执行 Count，以保证 LIMIT 限制聚合结果行，而非输入行。Insert/Update/Delete 指令仍进入既有事务和表写保护协议。

## 与手写 parser 版本的差异

语法以所固定的 PingCAP 版本为准，执行语义仍是本包文档中的 sokv SQL 子集，**不宣称 MySQL 行为兼容**。启用 `ANSI_QUOTES` 和 `NO_BACKSLASH_ESCAPES`：双引号继续表示标识符，反斜线在字符串中保持字面值。额外接受反引号、`#` 注释、隐式投影别名、`LIMIT offset, count` 以及 `COUNT(1)`；`SELECT ALL` 和解析器的 SQL_CACHE/SQL_NO_CACHE 标记不改变执行结果，本层没有查询缓存。

表名/列名现在使用 AST 中保留的原始写法，均区分大小写，**不再自动把未加引号的名称转成小写**；SQL 关键字仍不区分大小写。手写 parser 版本创建的未加引号名称已存成小写，导出旧表时请使用该实际名称；当前二进制格式与旧 JSON 表不兼容，见下方存储说明。关键字作为标识符时须加引号。`DEFAULT` 支持 parser 接受的常量，不能使用参数占位符；`--` 注释遵循 MySQL 规则，两个短横后需要空白。

## SQL 子集

| 操作 | 支持内容 |
| --- | --- |
| DDL | `CREATE TABLE [IF NOT EXISTS]`、`DROP TABLE [IF EXISTS]`，均可放进事务 |
| 表约束 | 一个单列 `PRIMARY KEY`，列级或表级声明；`NOT NULL`；常量 `DEFAULT` |
| 插入 | `INSERT INTO t [(columns)] VALUES (...), (...)` |
| 查询 | `SELECT *` 或列/标量表达式、`AS`、可选 `FROM`、`WHERE`、`ORDER BY column [ASC/DESC]`、`LIMIT n [OFFSET m]` |
| 聚合 | 单独的 `COUNT(*)` 或 `COUNT(1)`，可带 `AS` 和 `WHERE` |
| 更新 | `UPDATE t SET c = expression, ... [WHERE ...]`；右侧表达式均读取该行修改前的值 |
| 删除 | `DELETE FROM t [WHERE ...]` |
| 表达式 | 字面量、`?`、列、括号、`+ - * /`、比较、`AND OR NOT`、`IS [NOT] NULL` |

每次调用执行一条语句，允许末尾分号和 PingCAP 支持的注释。事务控制通过 Go 的 `BeginTx/Commit/Rollback`，SQL `BEGIN/COMMIT` 即使可以解析，也会被编译器拒绝。

标识符保留大小写，可用双引号或反引号包围，也可包含中文。名字为 1～63 字节，最多 256 列。字符串使用单引号，内部单引号写成 `''`。SQL 文本上限 4 MiB，编译器限制 AST 为 100,000 节点、64 层嵌套；大值通过参数传入。

| 类型 | Go 值与规则 |
| --- | --- |
| `INTEGER`（`INT/BIGINT`） | 有符号 int64，保留完整精度，运算溢出报错 |
| `REAL`（`FLOAT/DOUBLE`） | 有限 float64，可从 INTEGER 转入（遵循浮点舍入）；拒绝 NaN/Inf |
| `TEXT` | UTF-8 string，按字节比较 |
| `BOOLEAN`（`BOOL`，以及被 parser 归为相同类型的 `TINYINT(1)`） | bool |
| `BLOB` | []byte，通过参数传入；空非 nil 切片是空 BLOB，nil 切片是 NULL |

主键仅允许 INTEGER/TEXT，隐含 NOT NULL。编码后的主键（含命名空间和表名）不能超过 KV 的 1 KiB 限制；二进制编码后的整行不能超过 64 MiB，包含行头、NULL 位图及字段长度。INTEGER/REAL 使用原始 64 位表示，TEXT/BLOB 保存原始字节，不转 JSON 或 base64。例如仅含 INTEGER 主键和 BLOB 的两列表，BLOB 最大为 `64 MiB - 19` 字节。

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

`ErrSyntax/ErrConstraint/ErrTableNotFound/ErrTableExists/ErrColumnNotFound/ErrUnsupported/ErrStorageFormat/ErrTxAborted` 可用 `errors.Is` 判断；底层 `sokv.ErrConflict/ErrCommitUnknown` 等身份保留。`ErrCommitUnknown` 仍表示持久化结果不确定，应重开恢复并核对结果，不能把它视作确定回滚。SQL 不回滚应用的外部副作用。

语句的 context 超时会使所在事务失效；后续回滚需要完成底层撤销和持久化，取消不承诺立即完成所有清理。当前查询先把候选行、排序和结果收集到内存，再交给 `database/sql.Rows`。自动提交查询返回 Rows 前已经释放 KV 快照；显式事务的快照保留到事务结束。

## 存储与边界

保留键前缀 `\x00sokv.sql/v1/`。catalog 保存表定义和默认值，行键包含表名与主键。应用可在同一个 KV 中使用其他命名空间，**不要直接修改 SQL 前缀下的键**，否则会绕过 schema 和并发保护。

SQL v2 **不兼容旧 JSON 表**。访问旧 catalog/row 会返回 `ErrStorageFormat`，`CREATE TABLE IF NOT EXISTS` 也不会把旧格式视为可用的新表。键前缀保持不变是为了能明确识别旧表，而不是让它们悄悄消失。请使用新的数据库目录；要保留旧表时，先用 `3dc6e39` 或对应旧版本导出再导入。本次没有自动迁移或 JSON 回退路径。

所有多字节整数均为 little-endian；主键在 KV 键中的排序编码保持原样。

| 记录 | 二进制布局 |
| --- | --- |
| 行 | `SKR` + 版本 byte `2` + 列数 uint16 + `ceil(列数/8)` 字节 NULL 位图 + 按 schema 顺序排列的非 NULL 值 |
| catalog | `SKS` + 版本 byte `2` + 列数 uint16 + 主键列序号 uint16 + 各列描述 |
| 列描述 | 名字字节数 uint8 + UTF-8 名字 + 类型 byte + 标志 byte + 可选非 NULL 默认值 |
| INTEGER / REAL | 8 字节二补码 / IEEE-754 位模式；保留 int64 极值和浮点负零 |
| BOOLEAN | 1 字节，只有 0/1 合法 |
| TEXT / BLOB | uint32 字节长度 + 原始字节；TEXT 必须是有效 UTF-8 |

类型编号依次为 INTEGER=1、REAL=2、TEXT=3、BOOLEAN=4、BLOB=5。列标志 bit 0 表示 NOT NULL，bit 1 表示存在 DEFAULT，bit 2 表示 DEFAULT NULL；其余位必须为 0。NULL 位图中第 i 列对应 bit `i % 8`，1 表示 NULL，最后一个字节的未使用位必须为 0。没有默认值、DEFAULT NULL、空字符串和空 BLOB 分别表示。

编码先验证并计算总长度，一次分配行缓冲区。解码在分配变长字段前检查长度，并拒绝截断、尾随字节、无效类型/标志、NOT NULL 违例、非法 UTF-8 和非有限浮点值。解码后的 TEXT/BLOB 不借用输入缓冲区，避免上层持有或修改数据时产生别名问题。数据完整性继续依赖 KV 页/WAL 的校验。

表结构、行、DROP 清理全部进入同一个底层事务，持久化、MVCC、撤销、恢复和回收均由现有引擎负责。没有独立 SQL WAL。正常重开和异常进程退出后的恢复均有标准接口测试。

查询/范围修改目前仍扫描整表，主键等值查询也未下推为点查；LIMIT 不会限制扫描内存。全量结果物化和表级写保护仍限制整体吞吐，SQL 压测不代表底层 KV 的 NVMe 极限。二进制格式与真实 JSON 基线的对比方法见[压测说明](../benchmarks/sql-storage/README.md)，测量结果见[性能报告](../docs/sql-storage-results.md)。

运行验证：

```sh
CGO_ENABLED=0 go test ./sql
go test -race ./...
go test ./sql -run='^$' -fuzz=FuzzParser -fuzztime=10s -parallel=2
```

测试保留磁盘数据目录并记录路径，不主动删除文件。
