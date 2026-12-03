# WAL 并行构建：实现与性能验证

日期：2026-12-03。基线为 `513323685ba75ebdf7d81397182e18bbbe214992`；实现分支为 `codex/parallel-wal-build`。本轮只落地 [论文调研](blink-write-paper-review.md) 的第一项：WAL 并行构建及配套的按需 group force。固定 8 KiB 页、v05 磁盘格式、MVCC、ARIES、用户 API 和 durable Commit 不变。

具体借鉴 *Aether: A Scalable Approach to Logging* 的“预留、并行填充、顺序释放”分离思路，原文与证据限制见调研文档 §1。sokv 预留逻辑 LSN 和内存预算，压缩后才决定物理偏移；没有移植 consolidation array 或 Early Lock Release。按需 force 的协调是本项目针对实测等待问题的配套实现，不能把下文整体收益当作 Aether 单项技术的复现结果。后续 v06 的增量 redo 另见 [增量 WAL 报告](wal-delta-results.md)，本报告保持 v05 实验口径。

## 实现及边界

- 在 WAL mutex 下分配逻辑 LSN 和记录预算，页编码、CRC、DEFLATE/游程编码在调用者 goroutine 中并行执行。没有新增编码线程池或改变原生 I/O worker 数。
- 编码结果进入有序队列，只有连续 ready 前缀才能进入物理日志块与位置索引。压缩长度确定后分配磁盘偏移；同页写入仍由页 latch 排序。
- `append` 在自身编码完成后即可返回；ready 字节可供逻辑 undo 查询，不必等待无关页的较早构建。数据页写回、提交和回滚的 durable force 仍等待连续前缀落盘。测试覆盖这段窗口中的自身写可见、旧快照与 CLR 撤销。
- 未发布记录按其未压缩长度及对齐上界记入 8 MiB 背压预算，连同已打包和 I/O 中的块一起限制入场。单个大 checkpoint 允许越过该压力阈值，后续追加等待。编码失败使 WAL 进入不可继续使用的错误状态，所有 force/入场等待者得到错误，不能跳过失败 LSN。Close 拒绝新入场并等待已接收的构建。
- 后台 writer 重新检查 force 需求，忽略已被之前 I/O 满足的旧唤醒。如果请求的 LSN 尚未进入可写前缀，先等其构建完成；缓冲区压力仍可提前排出较早前缀。这样不会反复执行无法满足当前提交请求的 force。Commit 成功返回仍要求真正落盘。

详细不变量见 [storage-design.md](storage-design.md)。这不是多 WAL、并行物理 WAL 写入或增量 redo；WAL 仍由一个协调器顺序写。恢复格式、完整页镜像与 torn-page 保护未改变。

## 测量方法

Apple M1 Pro（10 核、32 GiB），macOS 27.0.1 arm64，Go 1.25.0，`GOMAXPROCS=8`、`CGO_ENABLED=0`。使用本项目原生 AIO、`F_NOCACHE` 和 `F_FULLFSYNC`。配置数据 I/O 为 4 workers、requested QD 256 时，Darwin 实际原生窗口仍是最多 4 × 16；不是 Linux io_uring QD 256 的设备测量。

基线独立 worktree `/private/tmp/sokv-parallel-wal-baseline`，只加入相同的新基准文件；实现位于 `/private/tmp/sokv-parallel-wal-build`。两个二进制预先编译，测量时没有同时运行其他测试、构建或 profile。每个负载跑 5 轮配对样本，奇偶轮交换 baseline/candidate 顺序。以下为各自 5 个样本的中位数，全部 70 个最终样本见 [CSV](wal-parallel-samples.csv)。

负载定义：

- **单线程批量插入**：现有基准，8192 条递增 16 B key / 100 B 确定性伪随机 value，一个事务；2048 帧、group delay 1 µs。计时包含生成 key/value 与最终 durable Commit。
- **递增 4 KiB**：现有基准，32 writers、4096 个单条 durable 事务、不同但递增的 8 B key、4 KiB value、256 帧、group delay 200 µs。不同 key 仍可能争用最右叶页。
- **独立叶页**：新基准，预先插入 8192 条 16 B key / 100 B value，flush 后开始计时。启动 1/8/32 个 writer，实际检查它们选择的 leaf ID 不同，每个 writer 仅更新自己叶中的 1 或 32 个 key；没有事务冲突重试。4096 帧、group delay 200 µs、自动 Vacuum 关闭。每事务 1 次 Put 的并发用例各执行 4096 个事务，单 writer 用例为 1024 个事务；32 次 Put 的用例为 1024 个事务（32768 次 Put）。每次事务都等 durable Commit。初始化、最后 Close 和分位数计算不计时。

独立叶页基准保留每个事务的 Begin → Puts → durable Commit 延迟；表中 p99 是五次“单轮 p99”的中位数，非跨轮合并分位数。32-Put 用例每轮只有 1024 个事务，其尾部样本有限。固定短负载不能代表长时间 SSD GC、生产 p99 或任意业务 key 分布。

## 吞吐与延迟

| 负载 | 基线 | 并行 WAL | 吞吐变化 |
| --- | ---: | ---: | ---: |
| 单线程、8192 条小记录、一次事务 | 79.129 µs/Put | 79.529 µs/Put | -0.5% |
| 32 writers、递增 key、4 KiB value、单条事务 | 3,080.0 commit/s | 3,161.0 commit/s | +2.6% |
| 独立叶页，1 writer × 1 Put/事务 | 221.8 Put/s | 222.2 Put/s | +0.2% |
| 独立叶页，8 writers × 1 Put/事务 | 1,239.0 Put/s | 1,712.0 Put/s | +38.2% |
| 独立叶页，32 writers × 1 Put/事务 | 3,958.0 Put/s | 6,139.0 Put/s | +55.1% |
| 独立叶页，8 writers × 32 Puts/事务 | 15,066.0 Put/s | 27,308.0 Put/s | +81.3% |
| 独立叶页，32 writers × 32 Puts/事务 | 14,222.0 Put/s | 53,218.0 Put/s | +274.2% |

| 独立叶页负载 | 基线 p99 | 并行 WAL p99 | 基线 / 新版 force/事务 |
| --- | ---: | ---: | ---: |
| 独立叶页，1 writer × 1 Put/事务 | 7.109 ms | 7.236 ms | 1.00000 / 1.00000 |
| 独立叶页，8 writers × 1 Put/事务 | 13.048 ms | 10.004 ms | 0.17310 / 0.12820 |
| 独立叶页，32 writers × 1 Put/事务 | 12.375 ms | 9.758 ms | 0.05322 / 0.03198 |
| 独立叶页，8 writers × 32 Puts/事务 | 31.423 ms | 12.984 ms | 0.37990 / 0.25290 |
| 独立叶页，32 writers × 32 Puts/事务 | 169.265 ms | 27.907 ms | 0.35250 / 0.07422 |

并发且分散叶页时，吞吐提升为 38.2%–274.2%，其中 32 writers × 32 Puts/事务为 **3.74×**，该负载 p99 从 169.265 ms 降至 27.907 ms（约下降 83.5%）。结果来自并行编码、减少同步等待以及协调 force 的共同作用，不能全部归给单一一行改动。

单线程两项基本持平；小记录批量插入中位数慢 0.5%。递增 4 KiB 事务中位数提升 2.6%，范围仍有重叠，因此这里只报告小幅差异，不称其为稳定的大幅加速。热点页 latch 和设备持久化延迟仍然存在。

五轮最小值–最大值：

| 负载 | 基线范围 | 并行 WAL 范围 |
| --- | ---: | ---: |
| 单线程、8192 条小记录、一次事务 | 78.49–85.11 µs/Put | 78.51–82.65 µs/Put |
| 32 writers、递增 key、4 KiB value、单条事务 | 3,050.00–3,115.00 commit/s | 3,106.00–3,190.00 commit/s |
| 独立叶页，1 writer × 1 Put/事务 | 216.30–226.30 Put/s | 215.70–224.60 Put/s |
| 独立叶页，8 writers × 1 Put/事务 | 1,166.00–1,355.00 Put/s | 1,583.00–1,754.00 Put/s |
| 独立叶页，32 writers × 1 Put/事务 | 3,854.00–4,071.00 Put/s | 5,811.00–6,303.00 Put/s |
| 独立叶页，8 writers × 32 Puts/事务 | 14,366.00–15,207.00 Put/s | 26,751.00–27,580.00 Put/s |
| 独立叶页，32 writers × 32 Puts/事务 | 14,081.00–14,622.00 Put/s | 49,640.00–55,448.00 Put/s |

## 分配、日志量与诊断

32 writers × 32 Puts/事务的堆分配中位数从 2,959,223 B/事务降至 2,702,449 B/事务，但分配次数从 938 增至 993。单线程小记录插入从 26 增至 28 allocs/Put，每条更新的两条页面日志需要各自的 reservation 对象。这里没有声称普遍减少分配次数，也没有把 heap bytes/op 当成 RSS。

空间探针重新运行后，两版结果完全一致：1024 条 16 B key + 100 B value，新分配数据页 196,608 B，WAL 4,644,864 B，即每条 4,536 B、WAL/逻辑数据 **39.10×**。本轮没有解决完整页镜像导致的日志字节放大；下一项增量 WAL 仍需要独立恢复设计。

在吞吐测量结束后，单独对 32 writers × 32 Puts/事务、1024 个事务 × 2 轮采样。累计 mutex delay 从 130.43 秒降至 6.60 秒，其中 `wal.append` 调用路径从 74.02 秒降至 4.96 秒。它是跨 goroutine 的累计采样等待，**不是墙钟时间**；profile 还包含 setup/Close，且会扰动调度。它支持共享日志临界区成本显著下降的判断，不替代表中的无采样吞吐。编码工作仍存在，只是移出全局 mutex 并行执行。

开发中曾出现小事务回退：让每个已构建记录都等待有序发布，及对未就绪的请求前缀提前 force，都会影响提交分组。最终把等待保留在 durability 屏障，并在 writer 中重查前缀与 force 需求。中间版本的数据也保留在原始目录及其 `final/` 子目录；它们不是本报告的最终样本。最终结果只取 `accepted/`，没有从不同版本或轮次挑选最快值。

## 验证

以下检查在最终引擎代码上通过：

- `go test -race -count=1 -timeout=5m ./...`：完整 KV、SQL、原生 I/O 套件；包括 ARIES 重复恢复、撕裂日志、结构分裂、MVCC、在线 WAL 回收及崩溃边界。
- `CGO_ENABLED=0 go test -tags research -count=1 -timeout=5m ./...`、`go vet -tags research ./...`。
- Linux amd64/arm64、Windows amd64、Darwin amd64 的 research-tagged 全包测试交叉编译；这些是编译验证，不是对应平台原生运行。
- 新增六个 WAL 协议测试：构建并行、有洞前缀不得发布/force、失败唤醒与已持久前缀保留、Close 等待 reservation、准备阶段不得追加无关 force，以及有洞期间的自身写读取和逻辑撤销。最初的并行性测试在旧实现上失败；重复 force 回归测试也验证过能捕获开发中的错误实现。

未执行真实掉电测试；未在 Linux NVMe 机器上测性能。未修改 main、删除测试产物或调整系统配置。

## 复现

```sh
export CGO_ENABLED=0
export GOCACHE=/private/tmp/sokv-go-cache
export GOFLAGS='-mod=readonly -buildvcs=false'
go test -tags research -run '^$' -bench '^BenchmarkResearchSmallRecordWrites$' -benchtime=8192x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkIOScalingKVWrite$/^workers=4$/^qd=256$' -benchtime=4096x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkWALDisjointLeaves$/^writers=(8|32)$/^batch=1$' -benchtime=4096x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkWALDisjointLeaves$/^writers=1$/^batch=1$' -benchtime=1024x -count=5 -cpu=8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkWALDisjointLeaves$/^writers=(8|32)$/^batch=32$' -benchtime=1024x -count=5 -cpu=8 -benchmem
```

实际配对执行脚本为 `/private/tmp/sokv-parallel-wal-gvemw2ag/accepted/compare.py`，使用预编译二进制和 `-test.*` 参数。该目录保留全部命令/退出码、文本输出、二进制、CPU/mutex profiles、空间探针和引擎 patch；源文件指纹和环境见 [build metadata](wal-parallel-build.json)。数据库 fixture 路径在各测试输出中，全部保留。
