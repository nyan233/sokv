> 阶段性历史结果：1,000 Bucket 测试之后又修正了软份额、池列表快照和版本页读取归属。这里的 1/8/32 Bucket 数字不代表最新实现，保留供审阅。

# 单文件、多 Bucket 写入与锁竞争

当前只支持 S3-FIFO 与 CLOCK：KV 默认 S3-FIFO，SQL 为表、索引、计数器 Bucket 选择 CLOCK。每个 Bucket 独立管理驻留表、替换队列及管理锁，实例/文件页数仍有统一硬上限。实现与边界见 [设计说明](../../docs/buffer-policy-implementation.md)。

## 如何比较

- 机器：Apple M1 Pro，macOS 27.0.1，Go 1.25.0，8 个调用者，4 个共享 I/O worker，QD 256 请求值（Darwin 原生窗口上限 16/worker）。
- 单文件，1 / 8 / 32 个 Bucket 模拟表。每个调用者写入独立键，256 B value，每事务 1 或 64 行；每 case 固定 2,048 次提交，每个调用者分配相同工作量。64 行场景共 131,072 行。
- 缓存分别限制为 128 页（1 MiB）和 4,096 页（32 MiB）；这两种都是测试配置，产品默认仍为 16,384 页（128 MiB）。
- `GroupCommitDelay=1µs`、`FlushInterval=1h`、关闭自动 vacuum，保留压力刷脏、真实 WAL 持久化、直接 I/O、同步语义。不是异步不落盘模式。
- setup、最终逐表核对提交行数和 Close 均不计时。每个测量进程串行运行，前后版本交替，三轮取中位数；不与 race 测试并行。mutex profile 单独采集，其带仪器的计时不混入吞吐结果。
- 相同策略配对（S3-FIFO 对 S3-FIFO、CLOCK 对 CLOCK），不是把默认策略切换和锁改动混为一个提升。
- 基线是本轮修改前的完整工作区快照，已经包含上一轮原子 pin/unpin 优化；不是远端 main 的更老实现。可构建源码保存在 [before-source.tar.gz](before-source.tar.gz)，避免只靠本机分支名复现。

这是 KV Bucket 并发插入测试，用来模拟多表的存储写入；不包含 SQL parser、索引维护或自增冲突的成本，不代表完整 SQL OLTP。

## 数据版本与复现

[paired-summary.md](paired-summary.md) 是完整 1/8/32 Bucket、单条/批量、两策略的三轮矩阵。此后补了“删除 Bucket 后清理空池/ghost”和冷加载去重测试；最终源码重新测量 32 Bucket 的批量写入与 mutex profile，结果位于 `final-confirmation/`。该阶段测量源码的 SHA-256 保存在对应 manifest 中，清理行为另由反复建表/删表、race 与恢复测试覆盖。

`pilot/`、`isolated-pilot/`、`profiles-pilot/` 和 `final/` 保留早期试验及中断调整前的原始产物，不纳入最终结果。首个 pilot 与 race 验证重叠，不能用作性能结论；`final/` 只有调整测量次数前的一组较长测量。没有删除这些文件。

```sh
baseline_dir=$(mktemp -d /tmp/sokv-bucket-before.XXXXXX)
tar -xzf benchmarks/bucket-pools/before-source.tar.gz -C "$baseline_dir"
go -C "$baseline_dir" test -c -tags research -o /tmp/sokv-bucket-before.test .
go test -c -tags research -o /tmp/sokv-bucket-after.test .
python3 benchmarks/bucket-pools/run.py \
  --before /tmp/sokv-bucket-before.test --after /tmp/sokv-bucket-after.test \
  --before-source "$baseline_dir" --after-source . \
  --out benchmarks/bucket-pools/my-run
python3 benchmarks/bucket-pools/summarize.py benchmarks/bucket-pools/my-run
python3 benchmarks/bucket-pools/mutex_summary.py benchmarks/bucket-pools/my-run
```

加 `--buckets 32 --batches 64` 可复现最终聚焦矩阵。输出目录必须不存在，脚本不覆盖已有报告；每个 manifest 记录源码/二进制哈希、完整命令、环境、返回码。测试 DB 目录由日志记录并保留，未自动删除。

## 验证

根模块和 SQL/GORM 模块全量 `go test -race ./...` 与 `go vet ./...` 通过；根模块 Linux/Windows amd64 交叉编译通过。新增覆盖独立 Bucket 锁、共享物理页的 24 路冷加载去重、双层额度、空闲容量借用、并发策略切换、Bucket 退休后元数据清理、SQL 策略选择，以及两个策略下多 Bucket 的 STEAL/checkpoint/crash redo/undo 与两次重开。


## 当时的最终 32 Bucket 数字

| Policy | Pages | Buckets | Rows/tx | Before rows/s | After rows/s | Change | Misses/row before → after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| clock | 128 | 32 | 64 | 37,525 | 35,292 | -6.0% | 0.0743 → 0.1481 |
| clock | 4096 | 32 | 64 | 57,065 | 54,115 | -5.2% | 0.0435 → 0.0436 |
| s3-fifo | 128 | 32 | 64 | 37,058 | 34,961 | -5.7% | 0.0862 → 0.1489 |
| s3-fifo | 4096 | 32 | 64 | 57,817 | 57,238 | -1.0% | 0.0435 → 0.0437 |

| Pages | Build | Buffer metadata + directory ms | WAL ms | File/I/O ms | Total sampled delay ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 128 | after | 1.26 | 621.41 | 3949.95 | 4675.23 |
| 128 | before | 11.55 | 965.59 | 3910.57 | 5080.33 |
| 4096 | after | 0.00 | 974.25 | 0.75 | 1073.34 |
| 4096 | before | 0.80 | 884.31 | 0.93 | 978.80 |
