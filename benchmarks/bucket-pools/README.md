# 已撤回的实验：1,000 Bucket 与 1–2 GiB Buffer Pool

**状态：按 Bucket 拆分 Buffer Pool 的实现已撤回。** 当前恢复 Instance 共享管理器，仅保留 S3-FIFO/CLOCK 两策略。本报告的 before/after 数字描述当时的实验，不代表回撤后的代码；原始数据未改动。

这是当时的主要性能对照。早期小缓存、1/8/32 Bucket 的实验及其限制保留在[阶段报告](small-pool-report.md)，不作为数据库典型配置的结论。

实验版本的 KV 默认 S3-FIFO，SQL 的表/索引/计数器 Bucket 使用 CLOCK；策略仅保留这两项。每个 Bucket 的缓存管理锁及队列独立，总页数仍按实例和文件限制。被撤回的实现见[历史设计](../../docs/bucket-buffer-pool-experiment.md)，当前行为见[设计说明](../../docs/buffer-policy-implementation.md)。

## 结果：拆锁有效，但写入收益不统一

以下是三轮中位数，单位为成功写入行数/s（每次提交 64 行），原始范围另见 [large-summary.md](large-summary.md)：

| 策略 | 页缓存 | 旧 rows/s | 新 rows/s | 变化 | 旧 → 新事务 p99 ms | 旧 → 新缺页/写入 | 旧 → 新峰值 RSS GiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| clock | 1 GiB | 88,866 | 83,557 | -6.0% | 62.9 → 61.7 | 0.263 → 0.264 | 5.53 → 5.70 |
| clock | 2 GiB | 78,502 | 72,927 | -7.1% | 79.6 → 81.8 | 0.155 → 0.156 | 5.86 → 5.60 |
| s3-fifo | 1 GiB | 77,572 | 82,035 | +5.8% | 60.9 → 59.2 | 0.348 → 0.284 | 5.56 → 5.58 |
| s3-fifo | 2 GiB | 77,075 | 67,140 | -12.9% | 80.2 → 103.6 | 0.164 → 0.158 | 5.41 → 5.05 |


S3-FIFO / 1 GiB 的吞吐提高 **5.8%**，缺页/写入从约 0.348 降至 0.284；其他三组没有提高，S3-FIFO / 2 GiB 回退 **12.9%**。**这版实现满足按 Bucket 拆分和总预算控制，但不能称为整体写入全面提速。** 这里只测了三轮，尤其 CLOCK / 2 GiB 的新版本范围为 52,845–77,212 rows/s，波动较大；不要把单个百分比当作稳定常数。

峰值 RSS 表示整个进程，不等于页预算。对齐缓冲的底层分配、不可变解码视图、WAL、事务状态和 GC 暂存都另占内存；Go heap 的采样峰值也保留在每轮 JSON 中。各轮实际缓存页数均未突破 131,072 / 262,144 页。

### 锁等待

对 S3-FIFO / 1 GiB 另跑一次完整的独立 mutex profile（全部争用采样，以下是各调用者累计等待，不是墙钟耗时）：

| Pages | Build | Buffer metadata + directory ms | WAL ms | File/I/O ms | Total sampled delay ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 131072 | after | 4.82 | 24081.00 | 13.30 | 35370.96 |
| 131072 | before | 1049.82 | 20972.09 | 20.82 | 33075.62 |


缓存管理与目录锁等待从 **1,049.82 ms 降到 4.82 ms（约 -99.5%）**。WAL 等文件级竞争仍存在，不能将这一下降比例直接换算成整体吞吐提升。分类脚本按栈中最内层的锁持有者归类，避免把 `File.Sync` 经由 `bufferPool.flush` 调用的等待误算成缓存管理锁。分类明细见 [mutex-summary.json](large-final/mutex-summary.json) 和原始 `.pprof`。

## 工作负载与控制变量

- Apple M1 Pro，32 GiB 内存，macOS 27.0.1，Go 1.25.0，`GOMAXPROCS=8`；4 个共享 I/O worker，QD 256 请求值（Darwin 实际原生窗口上限 16/worker）。
- **一个文件，1,000 个 Bucket，1,536,000 条已提交记录，每个 value 1 KiB。** 相同种子数据文件 1,863,278,592 bytes，约 1.735 GiB。种子日志、文件大小和 SHA-256 见 [seed 日志](large-seed.log)、[seed manifest](large-seed-manifest.json)。
- 页缓存分别为 **131,072 页（1 GiB）和 262,144 页（2 GiB）**，包括加载中的 frame；页限额不是进程 RSS 限额。生产默认值仍为 16,384 页，服务器可显式配置更大预算。
- 每轮从已关闭、持久化的同一份种子做 APFS clone，独立进程打开；直接 I/O 语义不变。先完整扫描并校验所有种子行，暖缓存后才计时。
- **32 个并发事务调用者，8,192 次提交，每事务 64 行，共 524,288 次写入；50% 更新已有行、50% 插入新键。** 表按固定顺序轮转，同表调用者的键区间互不重叠。每个调用者的操作序列和工作量固定，新旧版本完全相同。
- 保留真实 WAL 持久化、同步屏障和压力刷脏，`GroupCommitDelay=1µs`、`FlushInterval=1h`、关闭自动 vacuum。不是异步不落盘模式；因此不直接代表包含定期 vacuum 的长期稳定态。
- setup、open、warm、验证、Close 均单独记录/排除出写入吞吐。每轮校验每张表的行数以及每个不同被修改键的最终值，不只检查请求返回成功。
- 每秒采样一次实际缓存页数、Go heap；`/usr/bin/time -l` 记录整个进程峰值 RSS（包含 warm/验证/关闭）。所有被采样页数及结束页数必须不超过配置。
- 三轮交替新旧顺序，串行运行；race、编译和其他性能测量不与它并行。mutex profile 另起进程，开启全部争用采样，profile 的吞吐不混入三轮结果。
- 同策略配对，S3-FIFO 对 S3-FIFO，CLOCK 对 CLOCK。这里用 KV Bucket 模拟多表，**不包含 SQL parser、二级索引和自增维护成本**；CLOCK 行是该策略的存储层结果，不是完整 SQL benchmark。

## 针对大规模新增的修正

最初仅“优先淘汰当前 Bucket”会使先加载的池占有较多缓存，后加载的池停留在一两页。1,000 Bucket / 1 GiB 的首轮试验中，新版本只有约 6.94 万写入/s，慢于旧版约 8.15 万/s，见 [large-pilot](large-pilot/manifest.json)。这项退化没有隐藏或纳入最终提升数字。

随后加入软份额：未达到合理份额的池优先从超出份额的池回收；它不是静态预留或硬分区，闲置容量仍可借用。池列表改成注册/删除时发布的不可变快照，跨池回收轮转起点，不再在每次回收时复制并从头扫描 1,000 个池。点读、更新和扫描的版本/overflow 页读取也沿当前 Bucket 加载，避免正常数据读入默认树池。

同一物理页仍只有一个 frame，恢复、维护及共享小版本页沿统一目录定位，原子 pin/退休和 WAL-before-data 协议不变。删除的 Bucket 在页安全退休后清理空池和 ghost 元数据。

## 基线与复现

基线是本轮修改前的工作区快照，已包含上一轮原子 pin/unpin 优化，不是更老的远端 main。基线源码和相同测试夹具在 [before-source.tar.gz](before-source.tar.gz)。被撤回的实验源码在 [rejected-source.tar.gz](rejected-source.tar.gz)，逐文件哈希见 [归档清单](rejected-source-manifest.json)。复现实验必须编译两份归档，不能把当前工作树当成 after。每次测量的二进制哈希、源码哈希、完整命令、测试目录、退出码和 RSS 都记录在 [large-final/manifest.json](large-final/manifest.json)。

```sh
baseline_dir=$(mktemp -d /tmp/sokv-bucket-before.XXXXXX)
after_dir=$(mktemp -d /tmp/sokv-bucket-after.XXXXXX)
seed_dir=$(mktemp -d /tmp/sokv-bucket-seed.XXXXXX)
tar -xzf benchmarks/bucket-pools/before-source.tar.gz -C "$baseline_dir"
go -C "$baseline_dir" test -c -tags research -o /tmp/sokv-bucket-before.test .
tar -xzf benchmarks/bucket-pools/rejected-source.tar.gz -C "$after_dir"
go -C "$after_dir" test -c -tags research -o /tmp/sokv-bucket-after.test .
GOMAXPROCS=8 SOKV_LARGE_SEED="$seed_dir" /tmp/sokv-bucket-after.test \
  -test.run=^TestPrepareLargeBucketSeed$ -test.v -test.timeout=30m
python3 benchmarks/bucket-pools/run_large.py \
  --seed "$seed_dir" \
  --before /tmp/sokv-bucket-before.test --after /tmp/sokv-bucket-after.test \
  --before-source "$baseline_dir" --after-source "$after_dir" \
  --out benchmarks/bucket-pools/my-large-run --rounds 3 \
  --pages 131072 262144 --policies s3-fifo clock --profiles
python3 benchmarks/bucket-pools/summarize_large.py benchmarks/bucket-pools/my-large-run
python3 benchmarks/bucket-pools/mutex_summary.py benchmarks/bucket-pools/my-large-run
```

运行脚本使用 macOS `cp -c` 克隆已关闭的种子文件；其他平台需要替换这一复制步骤。输出目录必须不存在，不覆盖已有报告；所有临时 DB 都保留，未自动删除。

## 当时实验版本的正确性验证

KV 和 SQL/GORM 全模块 race 检查、vet，以及 Linux/Windows amd64 根模块交叉编译通过。新增测试覆盖独立 Bucket 锁、24 路冷加载去重、点读/更新读/正反向扫描的版本页归属、双层容量、后加载 Bucket 的份额增长、空闲池借用、并发策略切换、反复创建/删除后的池清理，以及两策略下多 Bucket 的 STEAL/checkpoint/crash redo/undo 与重开。

## 回撤

已恢复实例共享队列和管理锁，删除 Bucket 策略切换接口及运行时按池借用/退休路径。这里的“删除”指代码修改，没有删除文件：`buffer_budget.go`、`buffer_bucket_lifecycle.go` 作为历史源码加上 `//go:build ignore`，不参与构建；完整实验也已归档。适用于共享结构的容量、冷加载、并发与恢复测试保留。SQL 通过 `NewInstance` 选择默认 CLOCK，借用已有 DB 时不修改共享策略。回撤验证另见 [rollback-verification.json](rollback-verification.json)。
