> 历史实验：按 Bucket 拆分 Buffer Pool 已撤回，不属于当前实现。测试未显示一致的整体吞吐提升；[原始数据与归档源码](../benchmarks/bucket-pools/README.md)。

# Bucket Buffer Pool：S3-FIFO 与 CLOCK

KV 默认使用 S3-FIFO，SQL 的表、索引和自增计数器 Bucket 使用 CLOCK。当前仅支持这两项策略。上轮 LFU、aged LFU、SR-S3-FIFO 的论文依据、代码实验取舍和测量结论保留在[历史实现记录](buffer-policy-experiments.md)、[论文调研](buffer-aging-scan-paper-review.md)和[历史报告](../benchmarks/buffer-aging/README.md)。

## 配置与用法

```go
instance, err := sokv.NewInstance(sokv.InstanceConfig{
    BufferPoolPages: 16384, // 整个实例共用 128 MiB 原始页预算
    BufferPoolPolicy: sokv.BufferS3FIFO, // 默认，可省略；另支持 BufferCLOCK
})
if err != nil { return err }
defer instance.Close()
db, err := instance.Open(sokv.Config{
    RootDir: "data", Name: "example",
    BufferPoolPages: 8192, // 可选的单文件上限，不预留容量
})
if err != nil { return err }
defer db.Close()
```

每个 Bucket（包括嵌套 Bucket）独立管理自己的替换状态，按需占用上述总额度，不是为每个 Bucket 预留 16,384 页。`Bucket.SetBufferPoolPolicy(sokv.BufferCLOCK)` 可在有效事务句柄上切换单个 Bucket；`Bucket.BufferPoolPolicy()` 查询当前策略。此偏好只在本次打开期间有效，不随事务回滚，也不持久化；其他同 Bucket 句柄可见，其他 Bucket 不变。

SQL 自动对打开/创建的表、索引、计数器 Bucket 选择 CLOCK。默认树中的 SQL catalog 与普通 KV 仍共用默认树策略。同一 Bucket 已经载入的物理页可能由恢复入口或共享版本页的其他访问者先加载，保持原 owner 到淘汰；策略切换不复制或搬动这些 frame。

## 资源与锁边界

| 结构 | 职责 | 热路径 |
| --- | --- | --- |
| `bufferBudget` | 实例总页数、文件注册、容量等待、压力唤醒 | 空闲额度用 CAS；普通 hit 不取注册锁 |
| `bufferFile` | 文件页号 → 唯一 frame 的并发目录、单文件额度、错误发布 | 常驻页查找；缺页 placeholder 合并并发加载 |
| `bufferPoolManager` / `bufferPool` | 单 Bucket 的管理锁、驻留表、候选队列、策略、计数 | 缺页入队、淘汰、候选恢复只锁该 Bucket |
| 文件 cleaner / WAL | 汇总全部 Bucket 脏页、WAL-before-data、批量写页和同步 | 每文件一个 cleaner；不持缓存管理锁等待 I/O |

Bucket 被 vacuum 确认可回收后，其缓存池进入退休状态。清洁、未 pin 的 frame 按原退休协议释放；仍被其他 Bucket 使用的共享版本页在后续加载时归属新的活跃池，原 owner 不会被并发改写。最后一页释放后移除池和 ghost 元数据，累计统计转到文件计数器，避免反复建表、删表造成空池积累。

文件目录只记录驻留/加载中的页，淘汰时移除，不按磁盘文件总页数永久分配映射。它与各 Bucket 驻留表指向同一个 frame，不是另一个 page cache。恢复、vacuum、Bucket 普通访问都通过此目录，避免同一物理页出现两份脏数据。

点读、GetForUpdate、正/反向扫描和 UPDATE 的版本链读取都沿当前 Bucket 加载版本/overflow 页，不再统一走默认树的缓存入口。物理页所有权仍由首次加载入口决定。现有 MVCC 小版本页仍可能包含多个 Bucket 的版本，因此这些物理页仍共用一把内容 latch；WAL、版本分配器、物理页分配器也仍是文件级资源。这次优化没有宣称消除所有跨表竞争，也没有改变磁盘格式。

## 总额度、借用与等待

实例与文件各有原子页数计数，成功预留后才分配 raw buffer。正在加载的 frame 计入限额；两个上限都不能超出。页容量不包含对齐分配的额外空间、解码视图、WAL、事务状态、目录和 ghost 元数据，不能当作 RSS 上限。

满额时，以实例/文件容量除以当前池数得到一个软份额（至少 1 页）。当前 Bucket 达到该份额后优先回收本池干净、未 pin 页；尚未达到时优先向超过份额的池借一页，避免 1,000 Bucket 按顺序加载时，后打开的池永远只有一两页。软份额不是预留，也不是硬上限；缺少可用 victim 时允许第二轮低于份额回收以维持进展。每 32 次容量压力尝试，额外检查其他池：访问计数自上次探测未变化的池可以归还一页，让活跃 Bucket 逐渐借用空闲容量。当前池没有可用 victim 时再检查其他池；文件达到自身 cap 时只允许从本文件回收。池列表在注册/删除时发布不可变快照。缺页、跨池回收和 cleaner 读取该快照，不再为每次回收复制 1,000 个指针，也不取文件注册锁；跨池探测从轮转位置开始，避免总是扫描列表前部。注册锁不覆盖淘汰选择或 I/O。

这不是全局统一的淘汰顺序。很多 Bucket 配很小的缓存时，局部选择可能比原全局队列多缺页；是否值得要同时看锁等待和吞吐，[测量报告](../benchmarks/bucket-pools/README.md)包含这类情况。

等待者先注册通知，再做最后一次额度和 victim 检查。最后 unpin 先恢复候选成员关系再通知，避免“通知已发生、候选尚未入队”导致漏唤醒。无等待者时不需要每次 unpin 都更新实例全局原子序号。多个池同时分配且所有页被 pin 时，可返回 `ErrBufferFull`，防止 split 持页锁等待容量形成环。

## 策略与论文适配

S3-FIFO 依据 [SOSP 2023 §4、Algorithm 1](https://jasony.me/publication/sosp23-s3fifo.pdf)：新页入 small FIFO，hit 饱和加分至 3；small 页两次命中后晋升 main，main 在淘汰压力下减分并重新排队；ghost 命中可直接进入 main。每批最多处理 32 个候选后释放管理锁，持续热命中时保留进展兜底。

本实现按 Bucket 工作集调整 small 阈值（约驻留规模的 10%）。ghost 是惰性分配的有界身份环，仅记录 Bucket/pageID，不持有 page buffer；单池最多 256 项，初次分配以当时驻留规模为限。它是为多 Bucket 元数据成本选择的工程限制，不等同于论文中容量约为 main 队列大小的完整 ghost。物理页号复用不继承旧 ghost。

CLOCK 使用参考位和循环指针，不维护全局 LRU 链。两种策略都允许脏页、pin 页暂时离开 eligible 集合，类别仍保留。淘汰以 `pins: 0 → -1` 排除新 pin，再检查 dirty，关闭“检查后 writer pin→写脏→unpin”的 ABA 窗口。旧 immutable view 不引用会被复用的 raw buffer。

## 验证

- Bucket 管理锁隔离、24 调用者从不同入口同时冷加载同一物理页时只产生一个 frame/一次 miss、实例/文件总限额、空闲额度借用、并发策略切换。
- 8 Bucket 并发提交、关闭后额度归还、重开验证全部值。
- 两策略下，多 Bucket 的 STEAL + checkpoint + 非正常退出，验证 redo、未提交写 undo，再次重开。
- SQL 自动为表、索引和计数器选择 CLOCK，普通 KV Bucket 保持 S3-FIFO。
- 全模块 race 检查；单文件多 Bucket 固定工作量写入与独立 mutex profile 对照，命令和原始数据见[性能报告](../benchmarks/bucket-pools/README.md)。
