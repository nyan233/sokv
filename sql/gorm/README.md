# sokv/sql/gorm

将已有 sokv SQL 连接池交给 GORM：

```go
import (
    "database/sql"

    sokvsql "github.com/nyan233/sokv/sql"
    sokvgorm "github.com/nyan233/sokv/sql/gorm"
    "gorm.io/gorm"
    "gorm.io/gorm/clause"
)

type User struct {
    gorm.Model
    Email string `gorm:"uniqueIndex"`
    Name  string
}

// kv 是已经打开的 *sokv.DB。
sqlDB := sql.OpenDB(sokvsql.NewConnector(kv))
defer sqlDB.Close() // 先关闭连接池，再关闭 kv
db, err := gorm.Open(sokvgorm.New(sqlDB), &gorm.Config{})
if err != nil { return err }
if err := db.AutoMigrate(&User{}); err != nil { return err }

users := []User{{Email: "alice@example.com", Name: "Alice"}}
if err := db.Create(&users).Error; err != nil { return err }
// users[0].ID 是实际生成的主键。

u := User{Email: "alice@example.com", Name: "New name"}
err = db.Clauses(clause.OnConflict{
    DoUpdates: clause.AssignmentColumns([]string{"name"}),
}).Create(&u).Error
if err != nil { return err }
```

也可 `gorm.Open(sokvgorm.Open(kv), ...)` 直接创建借用 kv 的连接池；通过 `db.DB()` 取得并关闭它。

- 支持 `gorm.Model` 的时间字段、软删除、预编译、普通事务、基础 CRUD、批量插入、Preload、常用 AutoMigrate 和 Migrator 结构查询/变更。
- 纯自动 ID 批次保留批量 SQL；混合显式/自动 ID、UPSERT 和 map 批次按行执行并回填结果。拆分在同一个事务中，即使设置 SkipDefaultTransaction，也保证整个拆分批次原子性。
- UPSERT 使用 MySQL 风格的“任意主键/唯一键冲突”规则；`OnConflict.Columns` 不缩小冲突范围。`DoNothing` 只跳过重复键，更新两个不同冲突行会报错。暂不支持条件 UPSERT、命名约束目标或 RETURNING。
- `AutoMigrate` 添加缺失表、列和索引，支持类型/默认值/NULL 约束变化；不会自动删除多余列或猜测重命名。显式重命名、删除请用 Migrator。改变主键类型或 AUTO_INCREMENT 属性暂不支持。
- 不支持保存点、嵌套 `Transaction`。在已有事务内调用会再开启事务的 `CreateInBatches` 也可能报 `gorm.ErrUnsupportedDriver`；可改用单个 `Create` 批次，或明确选择 GORM 的 `DisableNestedTransaction`，接受整事务回滚语义。
- 关联读写可以使用；关联迁移需要 `gorm.Config{DisableForeignKeyConstraintWhenMigrating: true}`，外键完整性由应用保证。表必须有一个 INTEGER/TEXT 单列主键；默认复合主键的多对多中间表需改为独立 ID 加复合唯一索引的模型。
- SQL 的其他限制同样适用，例如暂不支持子查询、DISTINCT、LIKE、FOR UPDATE 和 CHECK。数据库冲突不会自动重试用户逻辑。`TranslateError` 尚未提供专用映射，SQL/存储错误保留原身份。

[SQL 用法](../README.md) · [迁移和存储设计](../../docs/sql-gorm-design.md) · [接入前评估](../../docs/gorm-compatibility.md)
