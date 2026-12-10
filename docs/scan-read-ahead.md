# B-link 扫描的有限并行预读（已撤回）

**当前状态：用户决定暂不采用此优化，运行时代码、配置和统计字段已撤回。本文保留实验时的设计和结果，下面的配置示例不适用于当前 API。实验源码以文本保存在 `benchmarks/read-ahead/archived-source/`，不会参与构建。**

实现与验证日期：2026-12-11，实验分支 `codex/sibling-read-ahead`。论文核验见 [研究笔记](sibling-prefetch-paper-review.md)，全部实测见 [A/B 报告](../benchmarks/read-ahead/README.md)。

## 实现选择

增加 `Config.ScanReadAhead`，允许 0–16，**默认 0，关闭**。值 4 表示一次扫描跨叶时，尝试并行加载后续最多四个叶页。它不是 I/O worker 数或设备队列深度。

```go
db, err := instance.Open(sokv.Config{
    RootDir: "./data",
    Name: "example",
    ScanReadAhead: 4, // 实验选项；适合先验证低并发冷范围扫描
})
```

SQL 使用这个 DB 的 Connector 时自然复用该配置，不另外改变 SQL 的默认配置。

传统 B-link 的 `high key` 是页范围上界，`right link` 是邻页地址；并行 I/O 需要后者。这里没有给每张磁盘页新增四份兄弟字段，而是从现有叶父节点的 `refs` 取得窗口，父节点 `keys` 用于范围裁剪。避免新增邻居字段的分裂维护和 WAL 协议，仍保持固定 8KiB 磁盘页。

实现主要在 [`scan_readahead.go`](../benchmarks/read-ahead/archived-source/scan_readahead.go.txt)：

1. `Get` / 单点查找不预取。正向扫描在需要下一片、且下一片不驻留时尝试预取；倒序扫描在确实需要前驱叶时尝试。
2. 只从已经驻留的父路由读取提示。若父页不在缓存，跳过预取，防止为了可选提示引入额外的同步 I/O 或刷脏等待。
3. 在同一个父页内取最多 N 个子页号，按显式查询边界截断；重复或已驻留的页跳过。父页末尾可以得到少于 N 页，不为了凑够窗口读取其他父页。
4. 每页通过原有 Buffer Pool loading 目录加载、解码和发布；不同页可同时进入 native AIO。每个文件的可选加载槽数为 `min(N*4, BufferPoolPages/2)`，内存仍计入实例共享 Buffer Pool，底层仍使用现有共享 I/O 引擎和队列预算。
5. 页面已在加载、没有可立即使用的 clean victim 或替换策略要求稍后重试时，跳过可选加载。不会因为预取要求调用 `pressureLocked` 强迫刷脏。
6. 每个 frame 完成后独立 unpin，本批所有 goroutine 返回后再继续扫描。没有越过事务生命周期的后台预取，也没有无限持有整批 frame。

这是**按批并行读取**：批次全部收割后继续消费，不是跨批持续补充的滚动流水线。还没有把当前页 CPU 处理与下一批 I/O 完全重叠。

## 正确性不依赖提示

实际扫描仍沿原有右链或 `seekBefore` 遍历，不使用预取数组决定下一片。父路由落后于并发分裂时，可以少预取或多读，但不能跳过新插入的叶片。既有去重、分页边界、MVCC 可见性与事务内私有写覆盖逻辑不变。

预取和 writer 使用同一个 frame 目录及 loading 协议；writer 必须等待同一页的加载完成后取得可写 frame，预取不能在其后用旧磁盘映像覆盖新内容。预取操作在调用者的事务 epoch 或维护屏障内全部结束，之后才允许事务释放保护、Close 或回收页号。

预取失败只统计，不让未必需要的远端页错误直接终止当前查询；如果扫描真正访问该页，仍通过正常需求读取报错。预取不产生 WAL，不更改页格式或恢复协议。

新增诊断统计：`ScanPrefetchBatches`、`ScanPrefetchPages`、`ScanPrefetchErrors`、`DataPageReads`、`PeakDataPageReads`。其中 `ScanPrefetchPages` 是获准尝试的加载数，含随后因缓存压力跳过的尝试；`DataPageReads` 才是实际发起的 8KiB 数据页读取调用数。`PeakDataPageReads` 包含排队入场的应用层读调用，不是 SSD 硬件 QD，也不含 WAL I/O。

## 为什么保持实验状态

190 个正式样本说明，四页窗口在低并发冷叶扫描中有价值，但不足以成为所有查询的默认策略：

- 纯叶遍历 +27.20%；完整 KV 正向扫描 +6.84%，SQL +1.46%。MVCC 版本页仍逐个读取，没有把纯索引收益等比例带到业务层。
- 更长的 8 路并发 SQL 扫描 −10.71%，应用层在途读峰值从 8 到约 20，并未带来更高吞吐。
- 没有显式范围上界的 `LIMIT 16`，KV / SQL 吞吐 −3.70% / −3.36%，实际读页增加 19.15% / 9.87%。当前实现按范围边界裁剪，没有利用尚未消费的 LIMIT 自适应缩小窗口。
- 点查不预取；热范围样本均为零实际读页，吞吐变化不足 1%。这不意味着冷短范围或多业务竞争场景也没有代价。

接下来的候选是按剩余 LIMIT、缓存压力、当前需求 I/O 并发自适应停止预取，以及利用扫描已经获得的 version references 做有界的版本页并行加载。这些尚未实现，不能计入本轮收益。未测写入吞吐、混合点查与扫描的干扰、Linux io_uring 或服务器 NVMe，不能据本机 macOS AIO 结果宣称普遍加速。

## 验证

[`scan_readahead_test.go`](../benchmarks/read-ahead/archived-source/scan_readahead_test.go.txt) 覆盖 0 / 4 / 16 窗口、小缓存、跨多叶的正反向分页、并发分裂与更新、旧快照、私有写、Vacuum 后重开、全 pinned pool 下跳过预取、重复页与加载失败处理，以及配置边界。最终完整主模块、SQL / GORM 的 race 测试和 vet 均通过。

性能程序检查 key / 行数量和顺序，完整 KV / SQL 场景还校验 value 长度与编码 ID。全部运行保持 `.data` 文件长度不变，无预取错误；源码、二进制校验和、stdout/stderr 与数据库文件保留，未删除文件，也未修改 main。
