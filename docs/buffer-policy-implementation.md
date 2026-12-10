# Instance 共享 Buffer Pool：S3-FIFO 与 CLOCK

当前保留两个替换策略：KV 默认 S3-FIFO，SQL 的 `NewInstance` 默认 CLOCK。策略属于 Instance，创建后不变；其下所有文件和 Bucket 共用一个 Buffer Pool Manager，不再按 Bucket 拆管理锁或分配软份额。

## 配置

```go
instance, err := sokv.NewInstance(sokv.InstanceConfig{
    BufferPoolPages: 131072, // 实例共用 1 GiB 原始页容量
    BufferPoolPolicy: sokv.BufferS3FIFO, // KV 默认，可省略；另支持 BufferCLOCK
})
if err != nil { return err }
defer instance.Close()
db, err := instance.Open(sokv.Config{RootDir: "data", Name: "app"})
if err != nil { return err }
defer db.Close()
```

默认预算仍为 16,384 个 8 KiB 页（128 MiB），按需分配。服务器可配置 131,072 页（1 GiB）或更多。单文件 `Config.BufferPoolPages` 可再限制使用上限，但不预留容量。实例总页数包含正在加载的 frame；解码视图、WAL、事务状态及其他分配额外占用内存，因此页预算不是进程 RSS 上限。

SQL 可用 `sokvsql.NewInstance(config)` 创建默认 CLOCK 的实例，再 `instance.Open` 和 `sql.OpenDB(sokvsql.NewConnector(db))`。显式配置策略时优先采用调用方的选择。`NewConnector` 和 `OpenReadWritePools` 只借用已有 DB，沿用它所属实例的策略，不修改同实例下其他文件的缓存策略。需要 KV S3-FIFO 与 SQL CLOCK 同时运行时，使用两个 Instance；各自有独立预算和 I/O 资源。配置和关闭顺序见 [SQL 示例](../sql/README.md)。

`Instance.Stats().BufferPoolPolicy` 可查询当前策略。策略不持久化到数据库文件，重开时由实例配置决定。

## 资源和锁

| 层次 | 所有资源 | 同步方式 |
| --- | --- | --- |
| Instance / `bufferPoolManager` | 总容量、frame 数组、全局替换索引、容量通知、刷脏压力调度 | 缺页、候选队列更新和淘汰使用共享 manager mutex |
| 文件 / `bufferPool` | 页目录、文件局部候选索引、文件上限、WAL、cleaner | 页目录与全局索引引用同一 frame；独立文件刷脏 gate |
| Bucket / B-link tree | 树描述符、root、键及版本引用 | 使用所属文件的 pool，无独立缓存管理锁/配额 |
| frame | 原始页、不可变视图、pin/dirty 状态 | 页内容 latch 与原子 pin/发布协议 |

Resident 读直接使用不可变视图；驻留页 pin 命中使用原子计数，通常的最后一次 unpin 不取管理锁。缺页在共享管理锁下查目录、注册加载状态，保证同文件同物理页只有一个 frame，实际 I/O 在锁外执行。文件和实例容量索引引用同一批 frame，不是两级页数据缓存。

S3-FIFO 同时维护全局和文件局部候选队列。文件达到自身上限时从本文件选 victim，否则可以跨文件回收；闲置容量不被固定分区占住。CLOCK 从共享 frame 数组轮转，文件 cap 生效时限制候选 owner。

共享压力调度器唤醒各文件 cleaner，不等待 WAL 或 I/O。文件 cleaner 独立执行 WAL force、批量写页和持久化屏障；关闭文件在事务/cleaner 排空后归还全部 frame。WAL、事务、恢复和刷脏执行仍按文件隔离。

## 两种策略

S3-FIFO 保留上一轮实现的 small/main 两条 FIFO 与 ghost 身份环。新页进入 small；命中计数饱和于 3，小队列页达到重复命中条件后晋升 main；main 在淘汰压力下减分并重新排队。small 目标为容量的约 10%，ghost 上限为剩余的约 90%。ghost 键由文件 owner 和物理页号组成，物理页号复用不继承旧对象的历史。每轮最多处理 32 个候选后释放管理锁重试，持续热命中时保留进展兜底。论文依据与实验偏差见[论文调研](buffer-aging-scan-paper-review.md)和[历史实现记录](buffer-policy-experiments.md)。

CLOCK 使用参考位和循环指针，不维护 LRU 链。两种策略都保护 dirty/pinned 页，候选暂时离开队列时保留分类。淘汰先 CAS `pins: 0 → -1` 排除新 pin，再检查 dirty，关闭 writer 在检查后 pin→写脏→unpin 的 ABA 窗口。失败时保留原 frame，成功移除后永久退休；旧不可变视图不引用可复用的 raw buffer。

## 未采用的 Bucket 拆锁实验

1,000 Bucket、1–2 GiB Buffer Pool 的对照中，缓存管理锁等待下降约 99.5%，但四组配置仅 S3-FIFO / 1 GiB 的中位吞吐提高 5.8%，其他三组退化。按用户决定撤回 Bucket 拆池，保留 Instance 共享管理结构；不把锁等待下降作为整体性能提升。

[测量条件、全部结果与源码归档](../benchmarks/bucket-pools/README.md)和[被撤回的设计](bucket-buffer-pool-experiment.md)保留供后续分析。LFU、aged LFU、SR-S3-FIFO 的[历史实验](buffer-policy-experiments.md)也保留，但不作为当前可选策略。

## 回归验证

保留原子 pin/退休、多文件容量、并发淘汰、冷加载去重、快照和 ARIES 测试。多 Bucket 测试继续校验共享实例/文件预算、并发提交、重开、STEAL/checkpoint 后崩溃 redo/undo。SQL 测试校验默认 CLOCK、显式覆盖和借用 KV 实例时不改策略。完整 race/vet 结果记录在性能目录的回撤验证文件中；未对回撤后的实现重新宣称性能提升。
