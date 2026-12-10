# Buffer Pool 老化、S3-FIFO 与扫描对照

> 历史实验报告：以下五策略及默认值是本轮测量时的状态。当前只保留 S3-FIFO（KV 默认）和 CLOCK（SQL Bucket 使用），见[当前实现](../../docs/buffer-policy-implementation.md)与[多 Bucket 对照](../bucket-pools/README.md)。

2026-12-10，分支 `codex/lfu-buffer-pool`。结论：**S3-FIFO 修复了原 LFU 两项扫描负载的大幅退化，但没有全面优于 CLOCK，尤其 SQL 热点＋范围扫描仍有回退。默认保持 CLOCK＋原子 pin，新策略通过实例配置显式选择。**

[实现与配置](../../docs/buffer-policy-implementation.md) · [论文依据](../../docs/buffer-aging-scan-paper-review.md) · [最初 LFU 实验](../buffer-lfu/README.md)

## 对照与环境

- Apple M1 Pro，10 逻辑 CPU、32 GiB；macOS 27.0.1 arm64，Go 1.25.0。实际异步 I/O 使用 Darwin 原生 AIO；不是 Linux io_uring 或通用 NVMe 峰值测试。
- 8 KiB 页；实例 4 个 I/O worker、请求 QD 256，Darwin 原生窗口实际最多 16/worker。各策略同样的页预算，元数据/RSS 不强制相等。
- `original`：`05d6ff9` 上仅更名 manager 的原 CLOCK，pin/unpin 仍取管理锁。`clock`：原 CLOCK 数组/指针选择方式＋原子 pin。`lfu`：首轮无老化策略，在当前共同框架里重测；`aged-lfu`：全驻留页批量衰减；`s3-fifo`：probation/protected/ghost；`sr-s3-fifo`：再加 warmup bypass 和 RecencyGuard。所有新框架策略共用原子 pin 与 dirty 二次检查，表中 LFU 不是沿用旧二进制或首轮数字。
- 8 调用者对比全部六组；单调用者复核 original、clock、s3-fifo。GOMAXPROCS 分别为 8、1，每组交替顺序跑三轮。使用固定工作量而非固定运行时长，下面均为吞吐中位数。
- 不删除数据库、WAL、原始输出或二进制。各次数据库路径在输出中，二进制目录在 manifest；没有修改 main。

`misses/op` 来自 `CacheMisses`，表示分配/载入 frame 的次数；写入中新建页面也会计数，不应直接当成设备读 IOPS。SQL 一次逻辑请求可能访问多个页，所以该值可以大于 1。

原始输出与所有样本：[8 调用者汇总](final-cpu8/summary.md)、[JSON/波动范围](final-cpu8/summary.json)、[源文件哈希/命令](final-cpu8/manifest.json)；[单调用者汇总](final-cpu1/summary.md)、[JSON](final-cpu1/summary.json)、[manifest](final-cpu1/manifest.json)。

## 两项重点扫描

8 调用者，128 页缓存、1,024 个数据页，每页 payload 7,000 字节；96 页热点预热 64 遍。每个调用者 90% 随机热点访问、10% 顺序扫描，扫描从相同位置开始。共 131,072 次访问，每个 worker 恰好 16,384 次；每 4,096 次设阶段屏障。`HotShift` 每阶段在 0～95 与 512～607 间切换热点；扫描区间维持 96～1,023，因而包含后一组热点。

| 吞吐 ops/s | 原 CLOCK | 原 LFU | Aged LFU | S3-FIFO | SR-S3-FIFO |
| --- | ---: | ---: | ---: | ---: | ---: |
| 稳定热点＋重叠扫描 | 1,292,684 | 675,513 | 1,213,850 | 1,289,947 | 1,246,844 |
| 热点切换＋重叠扫描 | 1,297,912 | 118,731 | 626,671 | 1,120,379 | 1,191,812 |

S3-FIFO 相对原 LFU 分别为 **1.91 倍、9.44 倍**；相对原 CLOCK 则为 **−0.2%、−13.7%**。所以结论是修复 LFU 回退，而非这两项都超过 CLOCK。前者各轮原 CLOCK 1.252～1.358 Mops/s，S3-FIFO 1.164～1.343 Mops/s，有明显样本范围重叠。

| 缺页/操作 | 原 CLOCK | 原 LFU | Aged LFU | S3-FIFO | SR-S3-FIFO |
| --- | ---: | ---: | ---: | ---: | ---: |
| 稳定热点＋重叠扫描 | 0.01274 | 0.08634 | 0.02145 | 0.01258 | 0.01234 |
| 热点切换＋重叠扫描 | 0.01382 | 0.50990 | 0.06214 | 0.01581 | 0.01606 |

S3-FIFO 两项采样 p99 分别为 75.3 µs、117.0 µs；原 CLOCK 为 73.8 µs、84.5 µs。吞吐和尾延迟并非总是一起改善。

把各 worker 扫描起点错开 113 页后，S3-FIFO 为 520,212 ops/s，原 CLOCK 309,896，提升 67.9%。把热点切换错开 `worker × 509` 次操作后，S3-FIFO 为 308,893，原 CLOCK 149,984，提升 106.0%；SR-S3-FIFO 为 348,625。重叠程度和切换同步方式确实会改变策略收益。

## KV 与 SQL 整体效果

KV 为 8,192 key、256 字节 value，256 页缓存；每次操作独立事务，Mixed 为 90% 随机读＋10% 持久提交，写 key 按 worker 划分。固定 16,384 次操作。

SQL 为一个文件、四张表，每表 4,096 行、512 字节正文，256 页缓存；8 个 SQL 连接/调用者，每两人访问同一表。Point 为随机主键查找，Mixed 为 90% 点查＋10% 独立持久 UPDATE。HotScan/HotShift 为 90% 热点点查＋10% `WHERE id>=? ORDER BY id LIMIT 64`；热点每表 512 行，HotShift 在 0～511、2,048～2,559 间每 worker 512 次操作切换，设阶段屏障。每组 8,192 次 SQL 操作，每个返回行都校验。

| 8 调用者，ops/s | 原 CLOCK | S3-FIFO | 相对变化 |
| --- | ---: | ---: | ---: |
| KV 随机读 | 130,009 | 144,126 | +10.9% |
| KV 90%读/10%写 | 10,547 | 10,609 | +0.6% |
| SQL 随机主键点查 | 30,113 | 39,883 | +32.4% |
| SQL 90%读/10%写 | 8,971 | 8,485 | −5.4% |
| SQL 稳定热点＋范围扫描 | 44,152 | 33,289 | −24.6% |
| SQL 切换热点＋范围扫描 | 44,277 | 34,548 | −22.0% |

SQL 两项扫描仍比原 LFU 的 20,772、17,810 ops/s 高，但明显低于 CLOCK。页级结果不能直接代表 SQL：一条 SQL 会访问路由、叶页、版本页、目录等多个物理页，并且同页会被重复访问。本轮没有加入扫描提示或 PG 式 buffer ring。

以上小幅差异不视为确定性收益；完整 min/max 和三个样本保存在 JSON。特别是持久写、点查的短测量容易受设备和调度波动影响。没有对不相关场景计算一个混合“总提速比”。

单调用者复核中，S3-FIFO 的 HotScan 为 169,157 ops/s，原 CLOCK 92,578（+82.7%）；HotShift 为 109,529 对 86,535（+26.6%）。纯 resident view 为 40.919 对 45.309 Mops/s（−9.7%），KV 随机读为 43,001 对 45,482（−5.5%）。因此即使在单调用者下也不能概括为全面提升。单调用者 SQL 只访问第 0 张表，而 8 调用者访问四张表；固定总操作数也使每个调用者经历的阶段数不同，只在同一并发度内比较策略，不能把跨并发度差异全部归因于线程数。

## 减锁收益与新增代价

原 CLOCK 的 resident pin 为 3.826 Mops/s，**仅换成原子 pin 的 CLOCK 已到 9.644 Mops/s**；S3-FIFO 为 9.591 Mops/s。原 CLOCK 的 pin 采样 p99 为 45.2 µs，原子 CLOCK 1.834 µs，S3-FIFO 1.833 µs。这项收益主要来自生命周期协议，不能记成 LFU/S3-FIFO 命中率收益。

普通 resident view 的 8 调用者吞吐：原 CLOCK 12.998 Mops/s，S3-FIFO 14.121；aged LFU 10.385，SR-S3-FIFO 10.361。后二者的额外访问计数、时间记录有实际成本，因此没有因其某项缺页率较好就选为默认。

本机静态结构测量为 frame 224 B、manager 1,296 B、文件 pool 1,288 B、ghost entry 24 B。16,384 frame 的结构本身约 3.5 MiB，另有注册表、候选桶、ghost map、解码视图及写回副本；ghost 环最多约 90% 页数。不把 128 MiB 原始页预算解释成总 RSS。见[结构尺寸与恢复验证输出](final-policy-recovery-validation.txt)。

## 固定 trace 与实验边界

[确定性重放输出](final-trace.txt)覆盖 96、128、256 页容量，四种扫描/切换布局、五种实际策略。每个 trace 固定 8 worker 种子和请求，按 worker 逐条轮转，记录 SHA-256、各阶段缺页、切换后前 512 次/worker 的热点缺页。它不运行 I/O，不代表并发吞吐。

128 页时，热点切换后的初期热点缺页率：原 LFU 80.8%，aged LFU 53.7%，S3-FIFO 6.16%，SR-S3-FIFO 6.64%，CLOCK 2.60%。S3-FIFO 大幅减少旧热点滞留，但 CLOCK 在这个严格交错序列上恢复仍更快。

稳定热点的严格轮转重放里，原 LFU 缺页率只有约 1.25%；真实并发却明显更高。离线重放使用同一请求公式，不包含真实建库的额外元数据页及 I/O 初始化，因此差异同时包含初始化与调度影响。不能将其单独归因于“没有老化”，也不能用严格轮转替代真实并发。真实 I/O 用例固定各 worker 的序列与工作量，但不强制 OS 按同一个物理顺序调度。

预热、建库、准备语句、预生成页请求不计入计时；常规周期 flush 设置为一小时、vacuum 禁用，压力 cleaner 与提交持久化仍开启。页读取与 KV 每隔 127 次、SQL 每隔 31 次采样延迟，并错开 worker 相位，避免与十次操作周期固定重合。采样 p99 不是 SLA。本轮不是大库、长时间稳态、全 RSS、Linux NVMe 或完整真实业务 trace 的验证。

## 复现

```sh
python3 benchmarks/buffer-aging/run.py \
  --baseline /path/to/sokv-buffer-pool-manager \
  --candidate /path/to/sokv-buffer-lfu \
  --output /path/to/new-results --cpu 8 --rounds 3
python3 benchmarks/buffer-aging/summarize.py /path/to/new-results
python3 benchmarks/buffer-aging/verify.py /path/to/new-results \
  --baseline /path/to/sokv-buffer-pool-manager \
  --candidate /path/to/sokv-buffer-lfu

# 单调用者对照（输出目录必须是新的，脚本不会清理旧结果）
python3 benchmarks/buffer-aging/run.py \
  --baseline /path/to/sokv-buffer-pool-manager \
  --candidate /path/to/sokv-buffer-lfu \
  --output /path/to/new-results-cpu1 --cpu 1 --rounds 3 \
  --policies original,clock,s3-fifo

go test -tags research -run TestBufferPolicyTrace -v -count=1 .
```

两个 worktree 的 `buffer_policy_fixed_benchmark_test.go` 和 `sql/buffer_policy_benchmark_test.go` 必须完全相同，脚本会检查。保留两侧的 Go 源文件哈希、完整命令、退出状态和原始输出。`pilot/` 和 `results-cpu*/` 保留初测与修复前结果，不混入最终中位数；最终复测在修复 pin-count ABA 的 dirty 再检查后进行。

最终共 135 次成功执行、351 个固定操作数测量样本（8 调用者 234 个，单调用者 117 个）；完整性、每组操作数、退出状态和所有已记录 Go 源文件哈希均通过 `verify.py` 核对。

正确性检查包括 KV 与 SQL/GORM 全量 race、五策略并发原始缓冲 pin/淘汰、共享/文件容量约束、ghost 身份/重用/关闭、pin-count ABA 后 dirty 二次检查，以及各策略脏页压力下异常退出后的 redo/undo 和二次重开。见[根模块输出](final-race-root.txt)、[SQL/GORM 输出](final-race-sql.txt)和[定向恢复/ABA 输出](final-policy-recovery-validation.txt)。`go vet ./...` 在根模块与 SQL 模块通过；Linux amd64、Windows amd64 的根模块测试二进制交叉编译通过，未在这两个平台运行本轮性能测试。
