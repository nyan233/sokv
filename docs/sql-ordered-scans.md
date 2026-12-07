# ORDER BY、LIMIT 与倒序扫描

这一改动基于 `a7c3465`，不改变 KV 页、WAL 或 SQL catalog 格式。接口位于 `scan_page.go`，倒序定位在 `scan_reverse.go`，SQL 计划和执行在 `sql/ordered_scan.go`。

## KV 分页

`Transaction` 和 `Bucket` 都提供：

```go
rows, next, err := bucket.ScanPage(start, end, limit)
rows, next, err := bucket.ScanPageReverse(start, end, limit)
```

区间始终是 `[start,end)`，`nil end` 无上界，limit 为 1～65536。正向按键升序返回，将 next 作为下次 start；倒序按键降序返回，将 next 作为下次 end。next 为 nil 才表示结束，不能以空 rows 判断结束：一批物理键可能只有删除、不可见版本或子 Bucket。

扫描仍使用 Begin 快照并包含自身写入，悲观与乐观事务都适用。乐观事务将私有写集合并入当前扫描区间；返回的字节归调用者所有。分页不持有范围锁，也不提供可串行化的范围依赖检测。跨页保持同一个事务；若在分页之间修改自身键集合，已经越过的键不会重新访问。

现有 B-link 页只有右链。倒序定位从根出发，遇到与上界相等的分隔键时向左下降；沿右链修正时同样使用严格小于上界的判断。到达叶页后按槽位倒读；读完一页，用其路由下界再次从根定位前一页。路由下界来自父分隔键或经过的 high key，不依赖叶页是否还有存活键。它也适用于分裂已发布右链、父分隔键尚未安装的窗口。

因此通常每跨一个叶页做一次 O(树高) 的定位，不是对每条记录从根重查，也不先正向读取整棵树。每个分页调用会重新定位起点；父分隔键暂时缺失时可能额外沿右链访问页面。读者使用不可变页视图，不获取结构修改锁或写页 latch。没有新增持久化左链、页修复协议或恢复格式。

## 有序 SQL 路径

单表、非聚合 SELECT 可以合并扫描、过滤、排序和截取：

```sql
SELECT * FROM messages ORDER BY id DESC;
SELECT * FROM messages WHERE id < ? ORDER BY id DESC LIMIT 50;

-- 已有索引 (conversation_id, sent_at)
SELECT * FROM messages
WHERE conversation_id = ?
ORDER BY sent_at DESC, id DESC LIMIT 50;
```

主键可正向或倒序读取。二级索引按列顺序编码为升序；固定等值列可以跳过，其后 ORDER BY 必须匹配索引剩余前缀且具有一致方向。普通索引和含 NULL 的唯一索引使用主键作为末尾区分值，因此 `(conversation_id, sent_at)` 可以满足上面的 `sent_at DESC, id DESC`。升序 NULL 在前，倒序 NULL 在后。

符合排序时跳过内存排序。扫描按最多 128 行分页，小 LIMIT 会缩小批次；对实际通过 WHERE 的记录计数，先跳过 OFFSET，再保留 LIMIT 行。安全的过滤条件达到所需结果数即停止，可能已读取当前批次中的少量额外版本。它不是先截断候选集合再过滤，不会因为删除版本、NULL 或不匹配的记录而少返回行。

没有基数统计时采用保守选择：不为排序放弃一个约束程度更高的已有范围路径。比如已有 `(tenant, time)`，`WHERE tenant=? ORDER BY id DESC` 会保留 tenant 范围并排序，而不会改成全主键倒扫。若 ORDER BY 没有把相等值进一步区分，平局采用实际访问路径的顺序，不保证与旧全表排序一致；需要稳定分页时显式追加主键。

## Top-N 与错误语义

不能满足索引顺序的单表 LIMIT 查询，通过最大堆保留最优的 `OFFSET+LIMIT` 行，读取结束后仅排序这些行。扫描仍会访问所有候选记录；排序工作量从 O(M log M) 降为 O(M log K)，保留行数为 O(K+批次大小)，M 是候选规模，K 是 OFFSET+LIMIT。没有 LIMIT 时仍完整排序。字节数还取决于行大小；这不是固定内存上限。

提前停止仅用于已确认比较类型安全的简单 AND 比较、NULL 判断和标量 IN/NOT IN 条件，或者无 WHERE 的查询。包含可能失败的算术、OR、列间比较或不兼容参数时，仍完整执行过滤，避免 LIMIT 掩盖后段除零或类型错误；有序路径仍能省去排序和丢弃不需要保留的行。投影仍在截取之后执行，保持原有行为。LIMIT/OFFSET 加法检查溢出，LIMIT 0 不会掩盖不安全过滤中的错误。

JOIN、GROUP BY、聚合和 IN 多点合并路径目前保留原执行方式。二级索引仍逐行回表，尚未做覆盖索引。深 OFFSET 仍需访问并跳过前面的记录，宜用主键/排序键作为翻页边界。最终结果仍在返回 `database/sql.Rows` 前收集完成；无 LIMIT 的大结果集仍需要相应内存，尚未提供 SQL 流式游标。

## EXPLAIN 与验证

EXPLAIN 保持 `access,index` 两列：`primary ordered scan` / `primary reverse scan`、`index ordered scan` / `index reverse scan` 表示按树顺序读取；`+ limit` 表示允许提前停止；`+ top-n` 表示堆筛选。不满足提前停止条件时不会显示 `+ limit`。

- KV：分页边界、自己的写入、旧快照、删除版本、跨多层树、并发分裂，以及只见旧根与右链的结构窗口。
- SQL：用单行 CROSS JOIN 触发原物化排序路径，与新单表路径逐行对照；包含主键范围、复合索引、NULL、混合方向、时间、OFFSET、溢出参数与预编译复用。
- 事务与错误：未提交修改、旧读者、后段表达式失败和取消；现有 IM 并发/GORM 测试继续覆盖集成。
- [性能记录与原始输出](../benchmarks/sql-order/README.md)使用相同数据、相同查询，对照优化前 main。

本次 macOS arm64 验证通过根模块与 SQL 模块的全量 race、vet、`CGO_ENABLED=0` / `research` 测试；Linux arm64 两模块及 Windows amd64 SQL 模块通过无 cgo 交叉编译。交叉编译没有代替对应平台的运行测试。
