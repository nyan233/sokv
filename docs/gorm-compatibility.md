# GORM 兼容性：上游契约与 sokv 差距

调研日期：2026-12-06。GORM 官方 latest release 指向 **v1.31.2**，本文固定该标签核验；官方 MySQL、SQLite Dialector 参考源码分别固定 `v1.6.0`，不将它们称为最新版本。以下是文档和源码分析，尚不等于 sokv 通过 GORM 集成测试。[GORM 发布页](https://github.com/go-gorm/gorm/releases/tag/v1.31.2)

> 本文保留 `12e6261` 的接入前评估。后续已实现范围、语义和验证见 [SQL 结构演进与 GORM](sql-gorm-design.md)；以下“缺少”均指该评估基线。

## 最小适配边界

`database/sql` 驱动与 GORM Dialector 是两层。Dialector 必须提供 `Name`、`Initialize`、`Migrator`、`DataTypeOf`、`DefaultValueOf`、`BindVarTo`、`QuoteTo`、`Explain` 八个方法；`Initialize` 接入连接池、注册 CRUD callbacks 和所需 SQL clause builders。已有 `*sql.DB` 可以作为 `gorm.ConnPool`，不需要为 GORM 另写网络协议。[接口源码](https://github.com/go-gorm/gorm/blob/v1.31.2/interfaces.go)、[官方编写驱动指南](https://gorm.io/docs/write_driver.html)

建议单独实现 sokv Dialector。直接套 MySQL/SQLite 适配器还会遇到版本探测、类型名、默认值、空列 INSERT、冲突语法和迁移查询的差异：MySQL 初始化默认执行 `SELECT VERSION()`，SQLite 执行 `select sqlite_version()`；MySQL 的 `ON CONFLICT` builder 实际生成 `ON DUPLICATE KEY UPDATE`。仅换连接池不代表 SQL 方言兼容。[MySQL Dialector](https://github.com/go-gorm/mysql/blob/v1.6.0/mysql.go)、[SQLite Dialector](https://github.com/go-gorm/sqlite/blob/v1.6.0/sqlite.go)

`RETURNING` **不是基本 CRUD 的必要条件**。callbacks 默认创建子句没有它；未启用时走 `ExecContext` 和 `LastInsertId`。真正启用后，创建路径才用 `QueryContext` 扫描返回行，因此不能仅伪报支持来绕过结果语义。[默认 callbacks](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/callbacks.go)、[Create](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/create.go)

只含自动主键且本次没有显式列的模型也需要覆盖：默认 `clause.Values` 在列集合为空时生成 `DEFAULT VALUES`。若 sokv 只接受 `() VALUES ()`，需在 Dialector 注册 `VALUES` builder 或扩展 SQL 语法；多行空列批次还须保持输入行数，不能简单照抄只输出单个 `VALUES()` 的实现。[默认 VALUES](https://github.com/go-gorm/gorm/blob/v1.31.2/clause/values.go)、[MySQL builder 参考](https://github.com/go-gorm/mysql/blob/v1.6.0/mysql.go)

## LastInsertId 与批量回填必须核对

v1.31.2 非 RETURNING 路径顺序为：`ExecContext` → `RowsAffected`（为零则返回）→ 检查 schema 是否有可读且 `HasDefaultValue` 的优先主键 → `LastInsertId` → 检查模型实际主键是否零值并回填。**它不会先因为本次显式提供了 ID 就跳过 LastInsertId。** 若该调用报错，未启用 RETURNING 时错误会进入 `db.Error`。[准确调用顺序](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/create.go)

默认整数主键会被 schema 标为自增并具有默认值。因此，普通 `ID uint` 模型即使显式给 ID，仍受上述错误影响；若明确 `autoIncrement:false` 且没有其他默认值，则可能在 schema 检查处提前返回，不能概括为所有显式主键都失败。[主键默认属性](https://github.com/go-gorm/gorm/blob/v1.31.2/schema/schema.go)、[字段标签](https://github.com/go-gorm/gorm/blob/v1.31.2/schema/field.go)

对 struct slice，默认回填从首个生成值开始，只填零值主键并按步长递增；显式 ID 被跳过。若混合批次实际为 `[1,1000,1001]`，输入零值位置为 `[0,1000,0]`，仅靠首号推算可能回填成 `[1,1000,2]`。这是源码推论，需与 sokv 联测。应限定/拆分这种批次，或用自定义 callback/真实 RETURNING 获取逐行结果；不能笼统保证混合批次兼容。`LastInsertIDReversed` 控制从尾号倒推，需按驱动语义设置。[回填算法](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/create.go)

同一文件还显示：无生成值若返回 `(0,nil)`，callback 会跳过回填而不增加错误，可作为兼容方案评估；默认事务下，当前 `(0,ErrUnsupported)` 造成的 `db.Error` 会使创建事务回滚。若关闭默认事务，可能出现 SQL 已成功而 GORM 返回错误，必须一并测试。[事务收尾](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/transaction.go)

## 常用功能实际会触发什么

| GORM 用法 | 上游要求与可限定范围 |
|---|---|
| `gorm.Model`、默认时间字段 | `CreatedAt/UpdatedAt` 通常是 `time.Time`，GORM 在 Go 侧填当前时间后作为参数传入；驱动需支持绑定、保存和扫描。也可显式选择整数 Unix 时间模型，但不能据此宣称标准 `gorm.Model` 已兼容；其 `DeletedAt` 还带软删除语义。[模型约定](https://gorm.io/docs/models.html)、[时间字段处理](https://github.com/go-gorm/gorm/blob/v1.31.2/schema/field.go) |
| 普通 Create/Update/Delete | 默认包在事务内，需要正确 Begin/Commit/Rollback；设置 `SkipDefaultTransaction:true` 不能解决语义缺口。已有事务能力可复用，仍要验证错误回滚和返回结果。[事务文档](https://gorm.io/docs/transactions.html)、[callbacks](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/transaction.go) |
| 传统 API `Save` | 无主键创建；有主键先全字段更新，零影响行时回退到 `OnConflict{UpdateAll:true}` 的 Create；slice Save 直接走此冲突路径。普通 UPDATE 支持不等于 Save 支持。Generics API 已移除 Save。[finisher_api.go](https://github.com/go-gorm/gorm/blob/v1.31.2/finisher_api.go)、[Save 文档](https://gorm.io/docs/update.html) |
| 自动保存关联 | Create/Update 默认可保存关联，`saveAssociations` 使用 `OnConflict` 的 DoNothing 或 DoUpdates，多对多中间表也用 DoNothing。缺 UPSERT 时可先明确排除关联自动保存，调用方可 `Omit(clause.Associations)`。[关联文档](https://gorm.io/docs/associations.html)、[关联 callbacks](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/associations.go) |
| `Preload` | 通常分开查询关联，多记录路径构造 `clause.IN`；已有 JOIN 不替代它。需核验 IN/NOT IN、参数展开及复合键情况，不能只跑单对象示例。[预加载示例](https://gorm.io/docs/preload.html)、[preload.go](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/preload.go) |
| 嵌套事务与跨批次 Create | 嵌套 `Transaction` 默认通过 `SavePoint/RollbackTo` 实现局部回滚，额外接口是 `SavePointerDialectorInterface`。`CreateInBatches` 在长度大于 batchSize 且未跳过默认事务时也会调用 `Transaction`，放在已有用户事务内便会需要 savepoint；不只是显式手写嵌套才会触发。关闭嵌套保护不等于支持局部回滚。普通单批写事务不要求 savepoint；内部关联保存明确禁用嵌套事务，不应称所有关联都必需它。[接口](https://github.com/go-gorm/gorm/blob/v1.31.2/interfaces.go)、[分批与 Transaction](https://github.com/go-gorm/gorm/blob/v1.31.2/finisher_api.go)、[关联会话](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/associations.go) |

表名前缀是另一项基本语法要求：普通 `Delete(&User{ID:1})` 的主键条件经 `ToQueryValues(stmt.Table,...)` 构造，因而带表名；单个标量 IN 会优化为 `=`，所以即便没有 IN，也可能生成 `users.id = ?`。普通结构体 Update 的主键条件通常不带前缀，不能泛化为所有 Update 都失败。[Delete](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/delete.go)、[ToQueryValues](https://github.com/go-gorm/gorm/blob/v1.31.2/schema/utils.go)、[IN builder](https://github.com/go-gorm/gorm/blob/v1.31.2/clause/expression.go)、[Update](https://github.com/go-gorm/gorm/blob/v1.31.2/callbacks/update.go)

但 `gorm.DeletedAt` 会给普通更新附加 `当前表.deleted_at IS NULL`；软删除自身改写成 UPDATE，并生成带表名的主键及未删除条件。因此对 UPDATE/DELETE 拒绝限定列名，会阻断这些默认路径，即使 SELECT 已支持同样写法。[软删除 clauses](https://github.com/go-gorm/gorm/blob/v1.31.2/soft_delete.go)

## AutoMigrate 要单独承诺

`gorm.Migrator` 是完整的方法集合，覆盖表、列、索引、约束、视图和类型信息。可嵌入通用 `migrator.Migrator` 满足接口并覆盖必要方法，但通用实现带有 `information_schema`、`SELECT DATABASE()` 等查询，不能直接假定适用于 sokv。基本 CRUD 可以先运行在预建 schema 上，不必同时承诺完整迁移能力。[Migrator 接口](https://github.com/go-gorm/gorm/blob/v1.31.2/migrator.go)、[通用实现](https://github.com/go-gorm/gorm/blob/v1.31.2/migrator/migrator.go)

首次 `AutoMigrate` 需要可靠 `HasTable/CreateTable`；已有表路径会调用 `ColumnTypes`，逐列决定 `AddColumn/MigrateColumn`，并处理缺失约束和索引。通用 `ColumnTypes` 会查询一行并读取 `sql.Rows.ColumnTypes()`；专用 Migrator 也可直接从 sokv catalog 构造可靠元数据。没有 ALTER 时可先定义“只建缺失表/索引、遇到结构变更明确报错”的有限迁移范围；不可将失败检查误当作表不存在。外键迁移有独立关闭选项，不等于关联 DML 被关闭。[AutoMigrate 源码](https://github.com/go-gorm/gorm/blob/v1.31.2/migrator/migrator.go)、[迁移文档](https://gorm.io/docs/migration.html)

## sokv 本地验证与优先级

核验基线：`main` 的 `12e62613b6d483f1b2859de619341d91e7b71c0c`。本次只分析源码和记录设计，没有实现 Dialector、引入 GORM 依赖或运行 GORM 集成测试。结论是：现有 SQL 驱动可以复用，但接入普通模型仍有明确的语义缺口；完整迁移、关联和嵌套事务需要分别定义支持范围。

### 已有能力

- `sql.OpenDB(sokvsql.NewConnector(kv))` 已返回可供 GORM 使用的 `*database/sql.DB`；已有参数绑定、预编译、Context、连接池、Begin/Commit/Rollback 和 RowsAffected。不需要为 GORM 增加全局驱动注册、DSN 或网络服务。连接池借用 KV 实例，关闭顺序仍由调用方管理。[driver.go](../sql/driver.go)
- 基础 CREATE/DROP TABLE、CREATE/DROP INDEX、INSERT/SELECT/UPDATE/DELETE、唯一索引、默认值、自增主键已实现。每张表必须有一个 INTEGER/TEXT 单列主键。[parser.go](../sql/parser.go)、[storage.go](../sql/storage.go)
- 事务保留 Begin 快照、可读自己的未提交写入；GORM 普通写事务可沿用此协议。错误和冲突仍应交还调用方，不自动重放业务回调。[驱动事务](../sql/driver.go)、[事务约定](sql-design.md#事务与并发)

### 具体缺口与落点

| 优先级 | 缺口和用户可见影响 | 建议落点 |
| --- | --- | --- |
| 第一阶段 | 没有 GORM Dialector；不能直接调用专用 `gorm.Open` 入口 | 独立 `sokv/gorm` 包/模块，依赖 SQL 层，负责类型映射、引用、占位符、callbacks 和 clause builders；KV 使用者不必引入 GORM |
| 第一阶段 | 无生成值的 `LastInsertId` 返回 ErrUnsupported；混合显式/自动 ID 批次无法可靠按首号回填 | 调整 Result 契约或专用 Create callback；混合批次须按输入顺序安全执行或获取逐行结果。不能只吞掉错误，也不能伪报 RETURNING |
| 第一阶段 | UPDATE/DELETE 拒绝 `table.column`，阻断普通主键删除和软删除模型的更新 | SQL 编译及绑定允许目标表的限定列名，并检查表名匹配；不能全局丢弃前缀而破坏 JOIN/歧义校验 |
| 第一阶段 | 缺少 IN/NOT IN，影响多 ID 查询、批量删除、Preload | 扩展表达式编译/执行；覆盖空集合及 NULL 三值逻辑。针对主键/索引的 IN 应规划多点查找，避免大表 Preload 退化成全表扫描 |
| 第一阶段 | 不接受 `time.Time`，没有日期时间类型，标准 `gorm.Model` 不可用 | SQL 层实现时间绑定、类型、编码、比较、索引及读取转换；确定时区和精度。仅把 DataTypeOf 改成 TEXT/INTEGER 并不能完成标准时间字段的往返 |
| 第一阶段 | 默认空列 INSERT 方言不同，部分 GORM 类型声明超出当前 SQL 子集 | Dialector 将空列批次转为已有语法；基本字段映射到 INTEGER/REAL/TEXT/BOOLEAN/BLOB，不能直接继承 MySQL 的 varchar 长度、unsigned、精度或表选项 |
| 第二阶段 | 没有公开 schema 查询接口、可用的 Migrator 和 ALTER；无法完成普通 AutoMigrate | 在 SQL 层公开有类型的表/列/索引元数据，专用 Migrator 消费它；先支持首次创建和重复校验，再实现真实结构演进 |
| 第二阶段 | 没有 UPSERT、INSERT IGNORE、REPLACE，Save 的回退和关联自动写入会失败 | 定义并实现原子的冲突插入/更新语义，再适配 OnConflict；不要用不受保护的先 SELECT 后 INSERT 来模拟 |
| 独立阶段 | SQL/KV 均未提供保存点；执行错误会终止整个显式事务 | 真正支持 SavePoint/RollbackTo 需设计事务局部撤销与失败状态恢复，可能涉及 KV/WAL；不能只增加两条 SQL 或空实现 |

这些本地缺口的直接依据：`bind`、`result.LastInsertId`、连接执行与失败处理在 [driver.go](../sql/driver.go)；DDL/DML 的 AST 白名单、`columnType`、`qualifiedNames` 和表达式分支在 [parser.go](../sql/parser.go)；列类型、约束与私有 schema 在 [storage.go](../sql/storage.go)；目前只有整事务 Rollback，见 [transactions.go](../transactions.go)。自增的显式值、默认值和混合批次语义已有 [autoincrement_test.go](../sql/autoincrement_test.go) 覆盖，但这些 SQL 测试不能替代 GORM 的回填测试。

标准时间字段可以在 SQL 层增加类型，而无需改 B-link 页或 WAL 格式；但 SQL catalog/行编码的版本与兼容性仍需设计。应用自行使用整数时间、显式关闭时间管理是可选模型约束，不等于普通 `gorm.Model` 开箱可用。

迁移尤其不能只补 catalog：当前 [decodeRow](../sql/codec.go) 要求行内列数等于当前 schema 列数。直接在表定义追加列会导致旧行被判为损坏。大库 ADD COLUMN 需要旧 schema/行解码兼容和默认值补齐，或明确执行数据重写；考虑此前的大库使用场景，应先评估可避免整表重写的方案。

### 可以明确限定的功能

- 当前单列主键规则与普通 `ID` 模型一致，但无主键模型和默认复合主键多对多中间表不兼容。若保持单列主键规则，可让调用方定义带独立 ID、关系列复合唯一索引的中间模型；仍需验证 GORM 的关联插入及冲突目标。[GORM 中间表约定](https://gorm.io/docs/many_to_many.html)、[本地主键和索引约束](../sql/parser.go)
- 外键、CHECK、复合主键、完整无符号整数范围、SQL FOR UPDATE 都不是最小单表 CRUD 的前置条件，首版可明确不支持。GORM 默认 `uint` ID 的常用正数范围可转换到 int64，不能据此宣称完整 uint64 兼容。[本地类型与约束](../sql/storage.go)、[SQL 编译器](../sql/parser.go)
- 缺少可选 RowsColumnType 接口不妨碍普通查询扫描；专用 Migrator 可用 catalog 元数据实现 ColumnTypes。需要跨驱动通用的 `Rows.ColumnTypes()` 体验时，再同步提供可选接口。[本地 Rows](../sql/driver.go)、[通用 ColumnTypes](https://github.com/go-gorm/gorm/blob/v1.31.2/migrator/migrator.go)
- `TranslateError` 是可选能力。现有 ErrConstraint 同时表示重复键、NULL、类型等问题，不能全映射为 `gorm.ErrDuplicatedKey`；如支持，先给 SQL 约束错误增加可区分的类别。[本地错误](../sql/storage.go)、[GORM ErrorTranslator](https://github.com/go-gorm/gorm/blob/v1.31.2/interfaces.go)

### 接入后的验收清单

1. 对预建表验证普通模型的 Create/First/Find/Updates/Delete、参数及预编译、受影响行数，包含整数和文本主键。
2. 使用原样 `gorm.Model` 验证时间往返、自动时间更新、软删除、Unscoped；不能只测试自定义整数时间模型。
3. 覆盖显式 ID、纯自动批次、混合低/高 ID、仅 ID 列的多行创建，以及对象中的回填 ID 与实际记录完全一致。
4. 覆盖 IN/NOT IN、空集合和 NULL、多对象 Preload，以及支持范围内的关联和 OnConflict；检查大表主键 IN 的执行计划。
5. 验证默认事务和用户事务中的错误回滚、Context 取消、冲突传播；单独测试用户事务内跨批次 CreateInBatches 和嵌套事务的明确支持/报错边界。
6. 验证首次和重复 AutoMigrate、唯一/普通索引、元数据；结构变化在正式支持前必须清楚报错，不能静默忽略。新增列正式实现后需覆盖旧行、重启和大表行为。

建议先交付预建表上的可靠单表 CRUD 与标准模型，再推进有限 Migrator 和 UPSERT/关联；完整结构演进与保存点单独设计。前两部分以 SQL 和适配层为主，暂不需要为了接入 ORM 改动 KV 的页、Buffer Pool 或 I/O 架构。
