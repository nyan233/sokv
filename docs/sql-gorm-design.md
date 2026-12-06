# SQL 结构演进、时间与 GORM

实现包：`sokv/sql` 与 `sokv/sql/gorm`。GORM 固定 v1.31.2；[接入前调研](gorm-compatibility.md)保留原始依据。KV 页和 WAL 协议不变，新增 KV `Bucket.ScanPage` 为迁移提供分批读取。

## IN / NOT IN 与时间

IN 接受标量表达式列表和参数，不支持子查询或复合行值。表达式编译为变长栈指令；未匹配但含 NULL 的列表返回 NULL，NOT IN 保留三值逻辑。可索引的常量/参数列表生成多个主键或二级索引访问路径，候选去重并按主键排序，再执行完整 WHERE；可能掩盖表达式错误的条件仍回退扫描。

TIMESTAMP 与 DATETIME 是同一种 UTC 时间类型：绑定接受 `time.Time` 或字符串，去除 monotonic 信息，保留纳秒；年份范围 1～9999，Go 零时间有效。字符串接受 RFC3339Nano、`YYYY-MM-DD HH:MM:SS[.fraction]` 和 `YYYY-MM-DD`；不带时区按 UTC。DATE 取 UTC 日期的零点，读取返回 `time.Time`。比较时间与字符串时将字符串解析为 UTC 时刻，非法字符串报错。类型声明暂不接受 `(precision)`、TIME duration 或时区类型修饰。

时间值保存为 little-endian int64 Unix 秒加 uint32 纳秒，共 12 字节；索引使用有序秒加 big-endian 纳秒。支持范围、IN、排序、分组、JOIN 和唯一索引。主键仍只接受 INTEGER/TEXT。

## 表结构查询

支持 `SHOW TABLES`、`SHOW COLUMNS FROM t`、`DESCRIBE t`、`SHOW INDEX FROM t`、`SHOW CREATE TABLE t`。SHOW 列名是 sokv 自己的契约，不宣称 information_schema/MySQL 元数据协议兼容；FULL、LIKE、WHERE 等 SHOW 修饰暂不支持。

- SHOW COLUMNS：Name、Type、Nullable、PrimaryKey、AutoIncrement、HasDefault、Default。布尔值是真正 BOOLEAN；HasDefault 区分没有默认值与 DEFAULT NULL。
- SHOW INDEX：Name、Unique、PrimaryKey、Ordinal、Column；每个索引按列顺序返回多行，PRIMARY 也在其中。
- Go 的 `TableNames(ctx, queryer)` 与 `DescribeTable(ctx, queryer, name)` 返回有类型的信息。Queryer 可为 `*sql.DB` 或 `*sql.Tx`；DescribeTable 对普通 DB 开短只读事务，对 Tx 使用现有快照，包含自己的 DDL。

GORM Migrator 消费这些接口，不解析私有二进制 catalog，也不模拟 information_schema。AutoMigrate 传播元数据读取错误，不将失败当作表不存在。

## ALTER 与旧行布局

支持 ADD/DROP COLUMN、RENAME COLUMN、MODIFY/CHANGE COLUMN、SET/DROP DEFAULT、FIRST/AFTER 调整逻辑列顺序、RENAME TABLE、ADD/DROP/RENAME INDEX。单条 ALTER 可包含多个动作，同一事务原子完成。多列 ADD 使用多个独立 ADD 动作。

首次修改列时，catalog 保存物理列类型、逻辑列到物理槽位的映射、最早行宽，以及每个新增槽位的不可变缺失值。新增列分配新槽位，默认值作为旧行的缺失值；后续修改 DEFAULT 只影响未来 INSERT。重命名、调整顺序和删除列修改逻辑映射；删除后再添加同名列分配新槽位，不恢复已删除列的数据。

这些元数据操作不重写旧行，旧快照仍持有旧 catalog 并读取旧行版本。当前最多 256 个逻辑列、65535 个累计物理槽位；删除的槽位不复用，新行中其值为 NULL。被索引引用的列须先删除相关索引；主键不能删除或改类型，AUTO_INCREMENT 属性不能通过 ALTER 改变。

类型变化会在当前事务转换并重写存量行，重新建立受影响索引。TEXT 与数值的显式转换支持可解析数值；REAL 转 INTEGER 拒绝截断及溢出。INTEGER 转 REAL 沿用浮点舍入规则。NULL 约束收紧会检查存量记录；非空表新增 NOT NULL 列须有非 NULL 默认值。任何转换、约束、唯一性、取消或存储错误均回滚事务。

类型转换和索引回填用 `Bucket.ScanPage`，每批最多 128 行；不一次物化整表。该限制是行数，单个大值和事务持有的锁/WAL/MVCC 仍有成本。大型类型变更和索引重建仍是全量维护工作，持续占用表独占写保护；读取继续使用快照。新增/删除/重命名列通常无需这种扫描，新增无默认 NOT NULL 列除外。

表重命名只移动 catalog，并迁移自增计数器 key；保留原物理 Bucket 标识。随后 CREATE 原表名必要时分配随机物理标识，避免别名冲突。索引重命名当前通过事务内建立新索引并移除旧索引实现，会扫描数据。

## 磁盘格式

catalog v5 读取 v3/v4，但总写 v5。列描述后、索引列表前新增：物理表标识长度与字节、物理槽位数 uint16；非零时继续保存最早行宽 uint16、每个逻辑列的槽号 uint16、各物理槽位类型和缺失值。槽位标记最高位表示存在非 NULL 缺失值。旧程序拒绝 v5。

行头仍为 SKR/v2，列数改为该行的物理槽位数；未做布局演进的表仍使用原编码。读旧行时按旧物理类型解码，缺少的尾部槽位补当时的缺失值，再映射到当前逻辑列。时间新增类型 tag 6/7。修改行和 catalog 同样由现有事务/WAL 协议保护。

## UPSERT 与自增回填

原生语法：

```sql
INSERT INTO users(id, name) VALUES (42, 'Alice')
ON DUPLICATE KEY UPDATE name = VALUES(name);

INSERT IGNORE INTO users(id, name) VALUES (42, 'ignored');
```

冲突范围是任意主键或唯一索引；nullable 唯一键沿用现有 NULL 不冲突规则。先锁定候选键并验证快照，再定位记录。若多个唯一键指向不同记录，更新报 ErrConstraint，不任意挑一行。VALUES(column) 指规范化后的待插入值，普通列引用读取已有行；所有更新表达式读取同一更新前记录。更新后的主键、唯一索引、非空和类型约束仍全部验证。

INSERT IGNORE 仅跳过重复键，不忽略类型、NULL、存储错误或事务冲突。暂不允许同时使用 IGNORE 与 ON DUPLICATE。受影响行数按插入/更新各 1、跳过 0 计，未变化但匹配的更新也为 1。语句和用户事务均不会自动重试。

普通 INSERT 的 LastInsertId 返回第一个生成 ID；没有生成 ID 时返回 `(0,nil)`，修复 GORM 显式主键创建的结果处理。自增表 UPSERT 更新返回实际记录 ID，跳过的行不返回未使用候选号。尝试插入时已取的号码可能形成空洞，回滚仍撤销计数器。

GORM 的纯自动/纯显式结构体批次可使用批量语句；混合 ID、map 批次和 UPSERT 在 Create 执行回调内按行执行，保留外围 hooks 与关联处理。每行从真实 Result 回填 ID；整个拆分批次共用事务，已有事务直接复用，无事务时创建一个，避免 SkipDefaultTransaction 导致部分提交。对象字段在事务失败后可能仍留有已回填值，不能把 Go 对象状态当成提交证明；数据库更改会回滚。

独立 Dialector 不启用 RETURNING，不需要新 parser。OnConflict 使用 MySQL 风格语义，Columns 不限制冲突目标；Where、TargetWhere、命名约束目标明确报不支持。GORM 嵌套 Transaction/SavePoint/RollbackTo 不支持，其他限制见[用法](../sql/gorm/README.md)。

## 验证

- `sql/evolution_test.go`：三值逻辑、多点计划、时间精度与重开、元数据操作不改行、旧快照、跨批次类型/索引变更与后段失败回滚、改名后重开、SHOW CREATE 默认值还原、UPSERT 与并发冲突。
- `sql/codec_test.go`：新旧行布局、时间和缺失默认值的编解码及截断拒绝；20 秒 fuzz 完成约 85 万次输入，未发现失败。
- `sql/gorm/gorm_test.go`：真实 GORM CRUD、gorm.Model、软删除、预编译、显式/自动/混合/map ID、UPSERT、Save、关联与 Preload、迁移和查询元数据、嵌套事务拒绝。
- `scan_page_test.go`：分页大小/延续、不可见版本、快照、悲观及乐观事务自己的写入。
- 所有测试保留临时目录，遵守仓库的文件删除审批约定。

本次在 macOS arm64 / Go 1.25.0 验证：根模块和 SQL 模块的全量 race、vet，以及 `CGO_ENABLED=0` 加 `research` 标签的测试均通过。Linux arm64 的两模块、Windows amd64 的 SQL 模块通过无 cgo 交叉编译；这部分没有代替对应平台的运行测试。IN 多点访问的测量条件与原始数据见[压测记录](../benchmarks/sql-gorm/README.md)。
