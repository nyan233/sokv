# SQL 设计与接口语义

[接入示例](../sql/README.md) · [存储引擎设计](storage-design.md) · [Bucket/索引性能报告](bucket-index-results.md)

## 驱动接口

入口是 `sql.OpenDB(NewConnector(kv))`，没有全局注册的驱动名或路径 DSN。一个 KV 可以共享给多个 SQL 连接池。先结束事务、关闭 SQL 连接池，再关闭 KV；连接池不会代替调用方关闭 KV。

支持 `Exec/Query/QueryRow` 及其 Context 版本、`Prepare`、`Tx.Stmt`、`BeginTx`、`Commit/Rollback`、`Ping` 和连接池。预编译语句缓存不可变的 opcode 程序，执行时读取当前事务可见的 schema。参数使用 `?`，由 `database/sql` 完成标准参数转换和 `driver.Valuer` 调用；本层接收 `nil/int64/float64/bool/string/[]byte/time.Time`。不接受命名参数。时间归一化为 UTC，保留纳秒精度。参数不参与 SQL 字符串拼接。

`RowsAffected` 返回匹配并写入/删除的行数，DDL 返回 0。整数主键可声明 `AUTO_INCREMENT`；`LastInsertId` 返回本次 INSERT 的第一个生成 ID，未生成 ID 的语句返回 `(0, nil)`；自增表 UPSERT 更新返回首个被更新记录的实际 ID。结果保存在该次执行返回的 Result 中，不受后续语句或其他连接影响。`Rows.Columns` 支持列名/别名，暂不提供可选的列类型元信息接口。

## AST 编译与指令执行

依赖固定为 `github.com/pingcap/tidb/pkg/parser v0.0.0-20251126154744-e4e814fdc0af`，对应 [TiDB v8.5.4](https://github.com/pingcap/tidb/tree/v8.5.4/pkg/parser)。该模块要求 Go 1.22，兼容仓库的 Go 1.23 目标。只使用独立 parser 和其 `test_driver` 提供的简单字面量 AST 实现；字面量随后转换成 sokv 的标量类型，不依赖 TiDB 的执行层或完整类型系统。[上游接入说明](https://github.com/pingcap/tidb/blob/v8.5.4/pkg/parser/docs/quickstart.md)介绍了 parser driver 的用途。

```text
SQL → PingCAP lexer/yacc → AST → 子集检查与编译 → opcode 程序 → VM → sokv.Transaction
```

- `parser.go`：使用上游 parser，检查 AST 中的语句、选项、约束和表达式，只编译支持的语义。未知语法报 `ErrSyntax`，已解析但不支持的功能报 `ErrUnsupported`；parser warning 也不静默忽略。没有自写 lexer、Pratt parser 或语法降级路径。
- `opcode.go`：定义不可变的关系指令和标量栈指令。程序内没有 PingCAP AST 节点；参数按 SQL 文本偏移排序编号，不依赖 AST 的遍历顺序。
- `execute.go`：按指令打开/锁定表、绑定列、扫描、连接、过滤、分组、排序、截取、投影及增删改。每次执行创建独立 VM，预编译复用不会共享行、结果或旧 schema。
- `expression.go`：执行 PushLiteral/PushParameter/PushColumn 和算术、比较、NULL、布尔栈指令，不再递归遍历表达式树。

上游轻量字面量 driver 对超出容量的十进制数可能 panic；只有第三方解析调用被隔离为 SQL 输入错误，编译器和 VM 不捕获自身 panic。超出 int64 的整数字面量也会被拒绝，不会悄悄转换成丢失精度的 REAL。大 REAL 建议使用科学计数法（如 `1e200`）或参数，超出 parser 字面量容量时返回错误。

例如 `SELECT n + ? FROM t WHERE id > ? ORDER BY n LIMIT ?, ?` 编译为 `OpenRead → Bind → Scan → Filter → Sort → Slice → Project`；投影表达式为 `PushColumn(n) → PushParameter(0) → Add`。聚合查询在 Sort 和 Slice 前执行 Group，LIMIT 作用于聚合结果行。Insert/Update/Delete 指令仍进入既有事务和表写保护协议。

## 与手写 parser 版本的差异

语法以所固定的 PingCAP 版本为准，执行语义仍是本包文档中的 sokv SQL 子集，**不宣称 MySQL 行为兼容**。启用 `ANSI_QUOTES` 和 `NO_BACKSLASH_ESCAPES`：双引号继续表示标识符，反斜线在字符串中保持字面值。额外接受反引号、`#` 注释、隐式投影别名、`LIMIT offset, count` 以及 `COUNT(1)`；`SELECT ALL` 和解析器的 SQL_CACHE/SQL_NO_CACHE 标记不改变执行结果，本层没有查询缓存。

表名、列名和索引名使用 AST 中保留的原始写法，均区分大小写。SQL 关键字不区分大小写。手写 parser 版本创建的未加引号名称已存成小写，导出旧表时请使用该实际名称。关键字作为标识符时须加引号。`DEFAULT` 支持 parser 接受的常量，不能使用参数占位符。`--` 注释遵循 MySQL 规则，两个短横后需要空白。

## SQL 子集

| 操作 | 支持内容 |
| --- | --- |
| DDL | `ALTER TABLE`（增删改列、默认值、重命名、索引；见[结构演进](sql-gorm-design.md)）、`CREATE TABLE [IF NOT EXISTS]`、`DROP TABLE [IF EXISTS]`、`CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON t (columns)`、`DROP INDEX [IF EXISTS] name ON t`，均可放进事务 |
| 表约束 | 一个单列 `PRIMARY KEY`，列级或表级声明；整数主键 `AUTO_INCREMENT`；`NOT NULL`、`UNIQUE` 和常量 `DEFAULT`；表级 `[UNIQUE] {INDEX\|KEY} [name] (columns)` 及 `UNIQUE (columns)` |
| 插入 | `INSERT INTO t [(columns)] VALUES (...), (...)`，支持 `DEFAULT` 和空列 INSERT；`INSERT IGNORE` 只跳过重复键，`ON DUPLICATE KEY UPDATE` 原子更新冲突行 |
| 结构查询 | `SHOW TABLES`、`SHOW COLUMNS` / `DESCRIBE`、`SHOW INDEX`、`SHOW CREATE TABLE`；Go 接口 `TableNames` / `DescribeTable` |
| 查询 | `SELECT *` 或列/标量表达式、`AS`、可选 `FROM`、`WHERE`、`ORDER BY column [ASC/DESC]`、`LIMIT n [OFFSET m]` |
| 多表查询 | `INNER JOIN`、`LEFT [OUTER] JOIN`、`RIGHT [OUTER] JOIN`、`CROSS JOIN`、逗号分隔的 `FROM`。支持 `ON`、表别名、`table.column` 和 `table.*` |
| 查询计划 | `EXPLAIN SELECT ...` 返回访问路径及使用的索引名 |
| 聚合 | `GROUP BY` 标量表达式，投影支持 `COUNT(*)`、`COUNT(expr)`、`SUM(expr)`、`AVG(expr)`、`MIN(expr)`、`MAX(expr)` |
| 更新 | `UPDATE t SET c = expression, ... [WHERE ...]`；右侧表达式均读取该行修改前的值 |
| 删除 | `DELETE FROM t [WHERE ...]` |
| 表达式 | 字面量、`?`、列、括号、`+ - * /`、比较、`AND OR NOT`、`IS [NOT] NULL`、标量列表 `IN/NOT IN` |

每次调用执行一条语句，允许末尾分号和 PingCAP 支持的注释。事务控制通过 Go 的 `BeginTx/Commit/Rollback`，SQL `BEGIN/COMMIT` 即使可以解析，也会被编译器拒绝。

标识符保留大小写，可用双引号或反引号包围，也可包含中文。名字为 1～63 字节，最多 256 列。字符串使用单引号，内部单引号写成 `''`。SQL 文本上限 4 MiB，编译器限制 AST 为 100,000 节点、64 层嵌套；大值通过参数传入。

| 类型 | Go 值与规则 |
| --- | --- |
| `INTEGER`（`INT/BIGINT`） | 有符号 int64，保留完整精度，运算溢出报错 |
| `REAL`（`FLOAT/DOUBLE`） | 有限 float64，可从 INTEGER 转入（遵循浮点舍入）；拒绝 NaN/Inf |
| `TEXT` | UTF-8 string，按字节比较 |
| `BOOLEAN`（`BOOL`，以及被 parser 归为相同类型的 `TINYINT(1)`） | bool |
| `BLOB` | []byte 参数，或十六进制/位字面量；`X''` 和空非 nil 切片是空 BLOB，nil 切片是 NULL |
| `TIMESTAMP` / `DATETIME` | time.Time 或时间字符串，UTC、纳秒精度、年份 1～9999；可比较、排序、索引 |
| `DATE` | time.Time，取 UTC 日期的零点；输入亦可为日期字符串 |

主键仅允许 INTEGER/TEXT，隐含 NOT NULL。主键编码包含一个类型字节，编码后最多 1 KiB。二进制编码后的整行最多 64 MiB，包含行头、NULL 位图及字段长度。INTEGER/REAL 使用原始 64 位表示，TEXT/BLOB 保存原始字节。例如仅含 INTEGER 主键和 BLOB 的两列表，BLOB 最大为 `64 MiB - 19` 字节。

每表最多 256 个二级索引。未显式命名的索引使用其第一列的列名。同表索引名须唯一，`PRIMARY` 保留给主键。索引支持所有列类型和多列键，编码后的索引键（含非唯一条目的主键后缀）最多 1 KiB。UNIQUE 索引拒绝重复的非 NULL 键，复合键中任一列为 NULL 时可重复。唯一性逐行检查，多行交换时没有延迟验证。

不进行字符串到数值的隐式转换。整数除法向零截断，浮点/整数混合运算输出 REAL，除零报错。混合 INTEGER/REAL 比较保留整数精度。NULL 使用 SQL 三值逻辑，`NULL = NULL` 为 NULL，`WHERE NULL` 和 `ON NULL` 均不匹配。布尔表达式不承诺短路求值。升序 NULL 在前、降序 NULL 在后。ORDER BY 支持源表列名；聚合查询还支持投影别名或聚合表达式。

JOIN 的各表使用同一事务快照。未限定的列名须在当前范围内唯一。外连接用 NULL 补齐未匹配一侧，随后再应用 WHERE。分组时 NULL 属于同一组，非聚合投影须与分组表达式相同，或只引用作为分组键的列。`COUNT(*)` 计全部行，其余聚合忽略 NULL。空输入上的全局聚合返回一行，COUNT 为 0，其余为 NULL。有 GROUP BY 时空输入没有组。

暂不支持 `JOIN ... USING`、`NATURAL JOIN`、`FULL OUTER JOIN`、子查询、HAVING、ROLLUP、DISTINCT、聚合嵌套和其他函数，也不支持外键、CHECK、复合主键、表达式索引、前缀索引、降序索引、非主键/多列自增、RETURNING 或保存点。ALTER 的具体范围、时间语义和 GORM 限制见[结构演进与 GORM](sql-gorm-design.md)。

## 自增主键

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY AUTO_INCREMENT, name TEXT);
INSERT INTO users(name) VALUES ('Alice'), ('Bob'); -- 生成 1、2
INSERT INTO users VALUES (10000, 'explicit');
DELETE FROM users WHERE id = 10000;
INSERT INTO users(name) VALUES ('next');           -- 生成 10001
```

每张自增表有一个内部计数器，初值为 0，自动生成正整数，步长为 1，达到 int64 上限后自动生成返回 `ErrConstraint`。`INT/BIGINT` 同样映射为 int64。只允许整数主键声明 AUTO_INCREMENT，不能同时声明列 DEFAULT；普通整数主键仍要求显式提供值。

INSERT 中省略主键、`NULL`、裸 `DEFAULT` 或整数 `0` 都触发生成。显式非零整数按给定值插入；大值提高上限，小值（包括负数）不降低上限，重复值仍触发主键约束。UPDATE 修改主键时也推进上限，但不执行自动补号：`id = 0` 是显式更新，`id = NULL` 违反主键约束。DELETE 不修改计数器，因此删除最大行或清空表、checkpoint、Vacuum、正常重开及崩溃恢复都不通过存活行重新计算计数器。

计数器、行和索引使用同一业务事务。取号后可以在该事务中读到新行；回滚或导致事务中止的语句错误会撤销计数器更新，未提交号码允许重用。DROP TABLE 删除该表的计数器；DROP 后重新 CREATE 是新表，可以从 1 开始，DDL 回滚则恢复原计数器。`CREATE TABLE IF NOT EXISTS` 不重置已有计数器。

实现位于 `sql/sequence.go`：内部 Bucket `\x00sokv.sql/v1/sequences` 以表名为 key，保存 8 字节 little-endian 非负 int64 上限，独立于业务表的行。每条相关语句用 `GetForUpdate` 读取并锁定计数器，在内存中逐行分配/推进，结束时若上限变化就写回一次。大批量 VALUES 不为每行额外写一个计数器版本；没有另开内部事务、持久号段或重启扫描。计数器缺失或编码非法返回 `sokv.ErrCorrupt`，不会默认为 0。

锁由 KV DB 管理，因此不同 Connector/连接池也协调一致。自增表的 INSERT（包括显式小 ID）及实际更新主键的 UPDATE 取得计数器 key 锁并保持到事务结束。同表事务会等待或发生 `sokv.ErrConflict`，旧快照在上限已被其他事务提交后也可能冲突；库不自动重放用户事务。不同表的计数器 key 独立，普通 SELECT、DELETE 和不修改主键的 UPDATE 不获取计数器锁，仍服从各自的行/索引/DDL 保护。这是用普通事务维护持久计数器的并发取舍。

多行 VALUES 按行顺序分配，`LastInsertId()` 返回第一个自动生成值；显式值与自动值混用时，不能按 `firstID + 行序号` 推导所有主键。没有生成值的普通 INSERT、UPDATE、DELETE 和 DDL 返回 `(0, nil)`。自增表 UPSERT 更新可返回实际记录 ID，冲突跳过不返回虚构 ID。编号不保证无空洞，且不能用来推断跨表提交顺序。[其他数据库方案与取舍](autoincrement-design.md)

## 查询计划

`EXPLAIN SELECT ...` 返回一行，列名为 `access` 和 `index`。主键路径显示索引名 `PRIMARY`，整表扫描返回 NULL 索引名。SELECT、UPDATE 和 DELETE 共用条件范围选择；单表 SELECT 另外考虑索引顺序与 LIMIT。

- `primary lookup` 根据等值主键读取单行，`primary range` 根据比较界限扫描主键 Bucket。
- `primary multi lookup` / `index multi lookup` 为可索引的 IN 列表合并多个候选集合，去重后保留原 WHERE 过滤；NOT IN 通常扫描或使用其他范围条件。NULL 和不兼容的参数类型不被错误当作普通索引键。
- `index lookup` 使用完整的非 NULL 唯一键直接查询索引 Bucket，`index range` 使用二级索引最左列的等值、`IS NULL` 或范围界限。复合索引可使用连续等值列，并在下一列使用范围。例如索引 `(team, score)` 可处理 `team = ? AND score >= ?`。
- `table scan` 扫描表 Bucket。此路径处理存在潜在计算错误的 AND 子表达式、OR、列间比较以及只有混合 INTEGER/REAL 比较的查询。混合数值比较按精确值执行。
- `constant` 来自无 FROM 的 SELECT，`empty` 表示主键条件不可能匹配已存键。
- `primary/index ordered scan`、`primary/index reverse scan` 按主键或索引顺序读取并跳过排序；`+ limit` 表示可提前停止，`+ top-n` 表示用堆筛选 OFFSET+LIMIT 行。
- `hash join` 用于兼容列之间的简单等值连接，包括逗号连接中符合此条件的 WHERE。其余连接使用 `nested loop join`。两者均在内存中物化连接结果，EXPLAIN 显示最外层的连接策略。

候选行仍由原始 WHERE 表达式过滤。索引路径在每次执行时根据事务可见的表结构和参数决定，预编译语句可以跨索引变更使用。单表非聚合查询分批读取：匹配索引顺序时免排序，安全条件下 LIMIT 提前停止；否则有限结果用 Top-N。JOIN、聚合和 IN 多点合并暂保留物化执行。[具体条件、错误语义与复杂度](sql-ordered-scans.md)

## 事务与并发

- `LevelDefault` 和 `LevelSnapshot` 均映射到 sokv 的 Begin 快照，事务能读到自己的未提交写入。支持 `ReadOnly`。其他隔离级别返回 `ErrUnsupported`，不会静默降级。
- 普通 SELECT 通过 MVCC 读取 Begin 时的表结构、行和索引，其他事务可以同时修改或重建表及索引。
- **DML 共享表结构保护**：同一张表的不同记录可以并发写。普通 DML 不再锁定或重写 catalog，只对实际写入的行键、索引键使用底层悲观锁。SELECT 仍直接读取 MVCC 快照。
- **未修改事务快速结束**：底层在首次物化版本前建立 WAL 链。事务只读过或锁过记录、删除的键不存在，或首次修改前已冲突时，提交／回滚无需事务 WAL 同步；已有实际修改的事务继续遵循原有持久化与恢复协议。[实现与性能取舍](wal-lazy-begin-results.md)。
- **先锁行再修改索引**：INSERT 在检查主键时锁定该键（包含尚不存在的键）；UPDATE/DELETE 先按 Begin 快照筛选目标行，再锁定并验证该行，随后执行赋值及二级索引修改。修改主键还会锁定目标主键。行锁持续到事务提交或回滚；WHERE 未匹配的行不会额外获取排他行锁。这里仍然读取 Begin 快照，不能把加锁读取当作 MySQL 式的最新版本读取；如果目标行在 Begin 后被其他事务提交修改，仍返回 `sokv.ErrConflict`。
- **自增计数器**：自增表 INSERT 和修改主键的 UPDATE 另外锁定该表计数器 key，同表这些操作的并发受到限制；见[自增主键](#自增主键)。
- **DDL 独占保护**：DROP TABLE、CREATE/DROP INDEX 独占表 Bucket 及其子树的写权限，持续到事务结束；与已有写事务冲突时返回 `sokv.ErrConflict`，读事务继续。DDL 若发现 Begin 后该表有其他已提交写入，也返回冲突，防止索引回填漏行。旧快照的 DML 同样不能跨越已提交的 DDL。
- 行/索引键等待沿用 KV 的 wait-die 策略，支持 context 取消；Bucket 保护和共享转独占直接返回冲突。调用方决定是否另开事务，库不会自动重放业务逻辑。
- 范围 UPDATE/DELETE 操作 Begin 快照中的候选行，不包含 Begin 后插入的行；对实际改写的行检查写冲突。普通读取不登记读集或范围依赖，**不保证 SQL Serializable**，同表或跨表业务不变量都可能发生写倾斜。暂未提供 SQL `FOR UPDATE` 或可选乐观策略。

驱动开始执行一条语句后，解析/绑定、查询、约束、存储或 context 错误会回滚**整个显式事务**，包括此前成功的语句；后续操作返回 `ErrTxAborted`，直到调用方 Commit/Rollback 结束它。失败事务的 Commit 返回错误，Rollback 完成清理。自动提交的多行语句也具有整体原子性，不保留前半部分。尚未到达驱动的 `database/sql` 参数转换/参数数量错误、Prepare 错误，以及调用方 `Rows.Scan` 转换错误不触发这一策略。

`ErrSyntax/ErrConstraint/ErrTableNotFound/ErrTableExists/ErrIndexNotFound/ErrIndexExists/ErrColumnNotFound/ErrUnsupported/ErrStorageFormat/ErrTxAborted` 可用 `errors.Is` 判断。底层错误身份保留，例如 `sokv.ErrConflict` 和 `sokv.ErrCommitUnknown`。`ErrCommitUnknown` 表示持久化结果不确定，应重开恢复并核对结果。SQL 事务只管理数据库内的变化。

语句的 context 超时会使所在事务失效；后续回滚需要完成底层撤销和持久化，取消不承诺立即完成所有清理。单表有限结果查询可用有序分页或 Top-N 限制保留的候选行；最终结果仍先收集到内存，再交给 `database/sql.Rows`。无 LIMIT、JOIN、聚合等仍可能物化大量数据。自动提交查询返回 Rows 前已经释放 KV 快照；显式事务的快照保留到事务结束。

## 存储与边界

默认 Bucket 的 `\x00sokv.sql/v1/m/<表名>` 键保存表和索引定义。顶层 `\x00sokv.sql/v1/t/<物理表标识>` Bucket 以主键存放行；默认标识为建表名，重命名后由 catalog 保留原标识，新建同名表必要时分配独立标识。，每个二级索引使用一个表内子 Bucket。索引值保存主键，索引键由有序列编码组成，允许重复的键在末尾追加主键以区分行。索引列中的 NULL 排在非 NULL 值前，REAL 索引将正负零编码成同一个索引值。应用自有 KV 数据可使用其他名字，应把 `\x00sokv.sql/v1/` 前缀下的键和 Bucket 留给 SQL 层。

支持多棵树的 KV 格式在打开旧文件时返回格式错误。使用对应旧版本导出数据，再导入新文件。SQL catalog 新写入为 v5，可读取 v3/v4；旧表不会自动获得自增属性。旧程序拒绝 v5，避免忽略物理列布局或重命名后的 Bucket 标识。旧 JSON 和 v2 目录记录仍返回 `ErrStorageFormat`。行头版本仍为 v2，新增时间类型编码；KV 页/WAL 格式不变。v5 布局扩展见[结构演进](sql-gorm-design.md)。

记录值中的多字节整数采用 little-endian。INTEGER 键翻转符号位并按 big-endian 写入。REAL 键使用保持数值顺序的符号变换，TEXT/BLOB 索引键使用带终止符的零字节转义。

| 记录 | 二进制布局 |
| --- | --- |
| 行 | `SKR` + 版本 byte `2` + 列数 uint16 + `ceil(列数/8)` 字节 NULL 位图 + 按物理槽位顺序排列的非 NULL 值 |
| catalog | `SKS` + 版本 byte `5`（兼容读取 `3/4`） + 列数 uint16 + 主键列序号 uint16 + 各列描述 + v5 物理布局扩展 + 索引数 uint16 + 各索引描述 |
| 列描述 | 名字字节数 uint8 + UTF-8 名字 + 类型 byte + 标志 byte + 可选非 NULL 默认值 |
| 索引描述 | 名字字节数 uint8 + UTF-8 名字 + UNIQUE 标志 byte（0/1） + 索引列数 uint16 + 各列序号 uint16 |
| INTEGER / REAL | 8 字节二补码 / IEEE-754 位模式；保留 int64 极值和浮点负零 |
| BOOLEAN | 1 字节，只有 0/1 合法 |
| TIMESTAMP / DATE | int64 Unix 秒 + uint32 纳秒，共 12 字节；DATE 限 UTC 零点 |
| TEXT / BLOB | uint32 字节长度 + 原始字节；TEXT 必须是有效 UTF-8 |

类型编号为 INTEGER=1、REAL=2、TEXT=3、BOOLEAN=4、BLOB=5、TIMESTAMP=6、DATE=7。列标志 bit 0 表示 NOT NULL，bit 1 表示存在 DEFAULT，bit 2 表示 DEFAULT NULL，v4/v5 的 bit 3 表示 AUTO_INCREMENT；其余位必须为 0，v3 也拒绝 bit 3。NULL 位图中第 i 列对应 bit `i % 8`，1 表示 NULL，最后一个字节的未使用位必须为 0。没有默认值、DEFAULT NULL、空字符串和空 BLOB 分别表示。

编码先验证并计算总长度，一次分配行缓冲区。解码在分配变长字段前检查长度，并拒绝截断、尾随字节、无效类型/标志、NOT NULL 违例、非法 UTF-8 和非有限浮点值。解码后的 TEXT/BLOB 不借用输入缓冲区，避免上层持有或修改数据时产生别名问题。数据完整性继续依赖 KV 页/WAL 的校验。

表结构、行、索引和回填全部进入同一个底层事务。持久化、MVCC、撤销、恢复和回收均由 KV 引擎负责，使用同一份 WAL。正常重开和异常进程退出后的恢复均有标准接口测试。

全量结果物化、索引逐行回表和同一行/索引键的写冲突会影响 SQL 吞吐。当前索引查找和维护开销使用 `BenchmarkSQLSecondaryIndex` 测量。引入 Bucket 之前的二进制格式和 JSON 对比见[压测说明](../benchmarks/sql-storage/README.md)及[性能报告](sql-storage-results.md)。

## 表结构保护与提交发布

SQL 使用 `Bucket.Protect()` 共享保护、`Bucket.ProtectExclusive()` 独占保护；它们属于 KV DB 实例而不是某个 SQL Connector，因此多个连接池也遵守同一套规则。普通 Bucket 写入自动保护本 Bucket 和祖先，索引子 Bucket 的写入也会被表的独占保护覆盖。自增列仍使用 catalog 列标志 bit 3 描述，原生 KV 不应直接修改 SQL 的保留命名空间。

每棵树在内存中记录最后一次受保护提交、最后一次独占提交的时间戳。成功提交在 `stateMu` 内推进时钟、发布这两个时间戳和 MVCC 状态，然后释放保护。共享保护拒绝快照之后的独占变更；独占保护还拒绝快照之后的共享写入，以及任何其他尚未结束的写事务。失败、回滚和结果不确定的事务不发布成功时间戳。只读事务不获取这些保护。

时间戳无需额外 WAL 或磁盘格式：关闭/恢复之后没有跨越重开的活动快照，新的 Begin 已包含恢复完成的提交。树对象在整个打开期间唯一存在，只有无人能够引用被删除 Bucket 时才回收，避免淘汰页缓存丢失保护历史。DML 不再为无变化的 schema 生成 MVCC/WAL 版本。

[IM 并发优化与对照测试](im-sql-optimization.md) 记录性能与验证边界。单连接 `OpenReadWritePools` 写池仍是显式限流用法；需要并发写时可调用 `write.SetMaxOpenConns(n)`，或直接使用 `sql.OpenDB(NewConnector(kv))`。

运行验证：

```sh
CGO_ENABLED=0 go -C sql test ./...
go -C sql test -race ./...
go -C sql test -run='^$' -fuzz=FuzzParser -fuzztime=10s -parallel=2
```

测试保留磁盘数据目录并记录路径，不主动删除文件。
