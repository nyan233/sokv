# 四页扫描预取 A/B（历史实验）

**当前状态：预读优化已撤回，当前代码不提供 `ScanReadAhead`。本报告及原始样本保留；实验 Go 文件已移动为 [归档文本](archived-source/)，不参与构建。**

2026-12-11，分支 `codex/sibling-read-ahead`。对比同一二进制的 `ScanReadAhead=0` / `4`；使用已缓存父节点中的子页地址作为提示，仍沿正常 B-link 路由返回记录。[实现说明](../../docs/scan-read-ahead.md)和[论文核验](../../docs/sibling-prefetch-paper-review.md)。

**结论：低并发冷叶遍历有效，完整 KV / SQL 收益较小，短 LIMIT 和高并发存在退化，因此默认关闭。**

## 主矩阵：5 轮交替配对

表中是每轮吞吐的中位数及其比值；配对范围按同一轮的两个样本计算。单位是返回行 / 秒，点查中也等于查询 / 秒。叶遍历只检查 key/head，不读取 MVCC value，不能当作完整 KV 扫描。

| 场景 | 无预取 | 四页窗口 | 变化 | 配对变化范围 |
| --- | ---: | ---: | ---: | ---: |
| 纯叶页遍历，单线程 | 1,230,563 | 1,565,318 | **+27.20%** | +22.28% ～ +32.42% |
| KV 正向长范围 | 360,848 | 385,526 | **+6.84%** | +3.04% ～ +16.51% |
| KV 倒序长范围 | 347,215 | 344,149 | −0.88% | −4.53% ～ +2.94% |
| KV 有界短范围 | 48,408 | 48,043 | −0.75% | −2.77% ～ +0.01% |
| KV 点查 | 3,976 | 3,971 | −0.11% | −2.27% ～ +1.41% |
| KV 热范围 | 7,131,793 | 7,094,898 | −0.52% | −1.95% ～ +0.16% |
| KV 8 路扫描 | 1,334,010 | 1,274,204 | −4.48% | −10.26% ～ +42.13% |
| SQL 正向长范围 | 341,145 | 346,136 | **+1.46%** | +0.32% ～ +12.18% |
| SQL 倒序长范围 | 323,953 | 335,983 | +3.71% | −4.24% ～ +7.93% |
| SQL 有界短范围 | 45,768 | 45,852 | +0.18% | −1.66% ～ +1.20% |
| SQL 点查 | 3,789 | 3,809 | +0.52% | −1.26% ～ +2.11% |
| SQL 热范围 | 1,670,040 | 1,663,920 | −0.37% | −1.05% ～ +0.65% |
| SQL 8 路扫描 | 1,290,935 | 1,207,903 | −6.43% | −9.48% ～ −4.96% |

主矩阵 130 个样本。[CSV](results/samples.csv)、[完整原始 JSON](results/raw.json)、[汇总及延迟数据](results/summary.json)。没有去掉 KV 并发场景中基线偏慢的异常样本，而是另做更长复核。

## 并行读取确实发生，但业务还有其他 I/O

单线程纯叶遍历实际数据页读取均为 5,282 次，应用层在途读峰值从 1 到 4。KV 正向完整扫描约 7,942 → 7,937 次，SQL 两版均为 6,976 次。它主要重叠了叶页 I/O，没有通过明显少读数据获得收益。纯叶样本返回 524,288 个 key/head；完整范围样本返回 262,144 行，因此这几个读页总数不能直接相除推算 MVCC 比重。

热范围每个样本的实际数据页读取均为 0。其 `PeakDataPageReads` 是从 Open 累计的峰值，包含计时前预热，不能据此称热路径仍有四路读 I/O。点查与有界短范围两版读页数相同；点查没有触发预取。

## 独立窗口实验

同一纯叶负载，另做 5 轮 `0 / 1 / 4 / 8`，每轮反转执行顺序，共 20 个样本：

| 窗口 | rows/s 中位数 | 相对关闭 |
| --- | ---: | ---: |
| 0 | 1,246,710 | — |
| 1 | 1,197,642 | −3.94% |
| 4 | 1,546,758 | +24.07% |
| 8 | 1,643,334 | +31.81% |

各模式均读 5,282 页，在途调用峰值分别为 1 / 1 / 4 / 8。单页模式只有额外调度，没有多页重叠，反而变慢；四和八的区别也说明“四”不是论文给出的普适最优值。这里只测了纯叶窗口消融，没有据此把八设为业务默认。[CSV](windows/samples.csv)、[原始记录](windows/raw.json)、[汇总](windows/summary.json)。

## 加长并发复核与无上界 LIMIT

将 8 路扫描从每轮 64 个查询增加到 1,024 个查询，每个查询 4,096 行，共 4,194,304 行 / 样本，另做 5 组配对：

| 场景 | 无预取 rows/s | 四页 rows/s | 变化 |
| --- | ---: | ---: | ---: |
| KV 8 路长运行 | 1,397,901 | 1,381,886 | −1.15% |
| SQL 8 路长运行 | 1,423,200 | 1,270,774 | **−10.71%** |

KV 配对变化 −9.18% ～ +10.17%，方向不稳定；SQL 5 组全部下降，范围 −13.30% ～ −3.70%。两者在途调用峰值都从 8 到约 20。额外预取没有把并发业务吞吐继续抬高；可能涉及调度与 Buffer Pool 竞争，但没有 CPU / mutex profile 来确证各项原因。[CSV](concurrent-long/samples.csv)、[原始记录](concurrent-long/raw.json)、[汇总](concurrent-long/summary.json)。

主矩阵的短范围有 `id < start+16` 这一显式终点，可裁掉远端页。为检验常见 `LIMIT`，再测 `WHERE id>=? ORDER BY id LIMIT 16`，KV 对应 `ScanPage(start,nil,16)`：

| 场景 | 无预取 rows/s | 四页 rows/s | 吞吐变化 | 实际读页 / 样本 |
| --- | ---: | ---: | ---: | ---: |
| KV LIMIT 16 | 47,436 | 45,682 | −3.70% | 5,143 → 6,128（+19.15%） |
| SQL LIMIT 16 | 45,355 | 43,831 | −3.36% | 5,027 → 5,523（+9.87%） |

此项 5 组配对也全部下降：缺少键范围终点时，扫描跨叶后可能预取最终不需要的邻页。当前窗口没有按剩余 LIMIT 自适应缩小，不能声称短查询没有副作用。[CSV](limit/samples.csv)、[原始记录](limit/raw.json)、[汇总](limit/summary.json)。

## 环境、数据和计时

- Apple M1 Pro，10 核 CPU，32GiB RAM，Go 1.25.0，macOS arm64 / APFS / 原生 AIO；`GOMAXPROCS=8 GOGC=100`。不是 Linux io_uring 或服务器 NVMe 成绩。
- 每个数据集 524,288 条活跃记录，128B value。KV 为默认根树、32B key；SQL 为单表 `t(id INTEGER PRIMARY KEY,payload BLOB NOT NULL)`，不另建二级索引。比较的是各自开关前后，不是 KV / SQL 绝对速度对决。
- KV `.data` 132,431,872 字节（约 126.3MiB），SQL 117,833,728 字节（约 112.4MiB）；每轮缓存 512 × 8KiB = 4MiB。KV 用 S3-FIFO，SQL 用 CLOCK，全部模式保持相同预算。I/O workers=4，QD=256/worker。
- seed 每批 1,024 条持久提交，seed 缓存 8,192 页；seed 后正常 Close。每个测量进程独立复制同一 seed 的四个文件（APFS clone），没有可写文件共享，没有继承上一轮缓存或写入。设备内部缓存未清除。
- 关闭自动 Vacuum、周期 flush 设为一小时、WAL 阈值 1EiB，持久化保证保持原样。计时工作是只读，不是混合读写吞吐测试。
- 范围起点确定性分散；主矩阵单线程长范围 32 查询 × 8,192 行；叶遍历 64 × 8,192；短范围 2,048 × 16；点查 8,192 × 1；热范围在计时前预热相同 4,096 行，然后测 256 次；8 路扫描 64 × 4,096。
- SQL 通过 `database/sql` 预编译语句访问，内部沿现有有序分页路径执行；不经过 GORM。KV 每个查询一个只读事务，SQL 每个 statement 的读取事务沿现有 driver 路径处理。
- Open、Prepare、热场景预热、Go GC、Close 不计入吞吐；行读取、复制、返回顺序与内容校验计入。P50/P99 是每个查询的延迟，包含该查询全部返回行。
- 每轮相邻执行关闭 / 四页，下一轮反转模式与场景顺序；全部被测进程顺序运行。报告整轮中位数，未把一轮中的请求视作独立实验样本。部分主矩阵样本不足一秒，所以不把不足几个百分点的差异认定为稳定提升；并发有独立加长复核。

全部 190 个正式样本通过校验：纯叶样本检查 key 数量和顺序，完整 KV / SQL 样本还检查 value 长度及其中编码的 ID。没有预取错误，没有数据文件增长。指标校验见 [analyze.py](analyze.py)。这是正常读取实验，恢复 / 并发写正确性另见实现测试，未测本优化的写吞吐成本。

最终主模块与 SQL / GORM 的 `go test -race ./...` 全部通过，主模块 `go vet -tags research ./...`、SQL `go vet ./...` 和 `git diff --check` 通过。

## 复现与产物

[执行脚本](run.py)、[KV / SQL 程序](archived-source/readahead-bench-main.go.txt)、[叶遍历诊断](archived-source/scan_readahead_research_test.go.txt)。实际源代码与二进制清单见 [manifest.json](manifest.json)，追加 LIMIT 诊断的程序清单见 [limit-manifest.json](limit-manifest.json)，[种子校验和](seed-manifest.json)。主矩阵与 LIMIT 诊断使用不同 harness 二进制，但存储引擎源码相同；每组 A/B 内仍是同一二进制，仅配置变化。

[本次生产代码差异](implementation.patch) 以此前 freelist 压测冻结的当前实现为起点，单独列出本次预读改动，避免把工作树里已有的 Buffer Pool / freelist 改动混入评审。

本机完整数据库、源码快照、二进制与 stdout/stderr 保留在 `/Users/rainstorm/GitRepo/github.com/zbh255/sokv-readahead-impact-20261211-v2`；最初的 seed 与准备产物也保留在不带 `-v2` 的相邻目录。没有删除文件或改动 main。

复现须先在仓库外使用上述保存目录中的完整 `source/` 快照，并用 `limit-harness.go` 更新快照内的 `sql/cmd/readahead-bench/main.go`；当前生产源码已撤回预读，不能直接运行下面的构建命令。在该隔离源码目录复制执行脚本后，按以下步骤创建新结果目录（`ARTIFACT_ROOT` 为尚不存在的绝对路径；脚本的 `prepare` 从 `/tmp` 复制下面两个二进制）：

```sh
go test -c -tags research -o /tmp/sokv-readahead-leaf.test .
# 在 sql/ 下：
go build -o /tmp/sokv-readahead-bench ./cmd/readahead-bench
# 回到仓库根目录：
python3 benchmarks/read-ahead/run.py --root "$ARTIFACT_ROOT" --stage prepare
python3 benchmarks/read-ahead/run.py --root "$ARTIFACT_ROOT" --stage seed
python3 benchmarks/read-ahead/run.py --root "$ARTIFACT_ROOT" --stage run --rounds 5
python3 benchmarks/read-ahead/run.py --root "$ARTIFACT_ROOT" --stage run --rounds 5 --only leaf --widths 0,1,4,8 --label windows
python3 benchmarks/read-ahead/run.py --root "$ARTIFACT_ROOT" --stage run --rounds 5 --only kv-concurrent,sql-concurrent --queries 1024 --label long
python3 benchmarks/read-ahead/run.py --root "$ARTIFACT_ROOT" --stage run --rounds 5 --only kv-limit,sql-limit --label limit
python3 benchmarks/read-ahead/analyze.py --root "$ARTIFACT_ROOT" --out benchmarks/read-ahead/results
python3 benchmarks/read-ahead/analyze.py --root "$ARTIFACT_ROOT" --out benchmarks/read-ahead/windows --label windows
python3 benchmarks/read-ahead/analyze.py --root "$ARTIFACT_ROOT" --out benchmarks/read-ahead/concurrent-long --label long
python3 benchmarks/read-ahead/analyze.py --root "$ARTIFACT_ROOT" --out benchmarks/read-ahead/limit --label limit
```

归档的 harness 已包含 LIMIT 诊断，所以重新构建后可以统一使用 `bench`；原始测量为保留已有二进制证据，追加诊断时使用 `bench-limit`。脚本依赖 APFS `cp -c`，其他平台须替换为独立文件复制并重新测量。
