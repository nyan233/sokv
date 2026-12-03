# 实例共享 I/O：验证与性能 — 2026-12-03

所有文件数据库的数据文件、两个 WAL bank 和控制文件，现在共用所属 `Instance` 的原生 I/O 引擎。默认 worker 数为 `runtime.NumCPU()`，队列深度仍为每 worker 256，也可以显式配置。文件的持久化、截断和关闭屏障保持独立，磁盘格式仍为 v06。配置迁移与示例见 [KV 指南](kv-guide.md#实例与文件数据库)，所有权、调度和故障处理见 [存储设计](storage-design.md#aries-and-wal)。

确定的变化是资源数量：旧实现每个数据库默认有 7 个原生 worker（数据 4、两个 WAL bank 和 control 各 1）；现在每个实例使用配置数量的 worker，打开更多文件不再增长。本机 10 个逻辑 CPU，因此自动配置为 **10 个共享 worker**，四个数据库原来的 28 个 worker 变为 10 个。Linux 对应实例级 ring 数量；Windows 对应共享 IOCP 的完成线程数量。Linux/macOS 的 worker 执行循环不等于固定数量的 OS 线程，更不等于 NVMe 硬件队列。

## 方法与边界

- Apple M1 Pro、10 个逻辑 CPU、macOS 27.0.1 arm64、Go 1.25.0。默认自动配置按逻辑 CPU，独立于基准的 GOMAXPROCS。
- 历史实现基线为 `29419ca`；候选为本报告随附实现。提前编译无 cgo 的 research 二进制，计时期间没有并行测试、编译或分析器。
- 最终主矩阵固定 `GOMAXPROCS=8`，五轮，偶数轮反转配置/版本顺序；所有样本串行执行，表格使用中位数。[主矩阵 CSV](shared-io-samples.csv) 保留全部 90 个观测，包括明显慢的样本。字段布局调整前的 [90 个初测观测](shared-io-initial-samples.csv) 和专门的 [15 个布局对照观测](shared-io-layout-samples.csv) 独立保留，不混入最终表格。
- 追加 `GOMAXPROCS=10` 的三轮配对检查，独立记录在 [CPU10 CSV](shared-io-cpu10-samples.csv)，不混入主矩阵。
- 原生 I/O 使用 F_NOCACHE；Darwin native window 仍为每 worker 最多 16。因此 4 worker 的窗口为 64，自动 10 worker 的窗口为 160；软件排队另计，实际活跃请求还受调用并发限制。
- 未做系统缓存清理、SSD 稳态预处理、物理掉电或 Linux NVMe 实测。本机结果不能证明 `CPU 数 × QD256` 是其他设备的最优设置。

## 相同 worker 总数：共享与固定分配

`BenchmarkSharedMultiFileRead` 使用 4 个各 16 MiB 的文件，8 KiB 随机读。文件内容有确定性的 file/page 签名，每次读取检查签名。64 个客户端各保持一个在途请求；固定 32,768 次操作。初始化、打开和关闭不计时，数据内容与请求序列确定。每个子项使用同样的数据生成规则；同一次完整父基准运行可复用其四个文件。

`separate_4x1` 为四个引擎各 1 worker，`shared_4` 为一个引擎共用 4 worker；二者总 native 窗口相同。`shared_auto` 使用本机 10 worker，预算更大，不能当作同资源对照。均匀负载各文件概率相同；热点负载约 80% 请求落在文件 0。

| 负载 | 独立 4×1 IOPS | 共享 4 IOPS | 自动 10 IOPS | 独立 p99 μs | 共享 4 p99 μs | 自动 10 p99 μs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 均匀 | 100,523 | 108,685 | 20,922 | 1,114 | 855.6 | 8,024 |
| 80% 热点文件 | 89,947 | 89,734 | 71,459 | 2,337 | 2,307 | 5,111 |

共享 4 worker 的均匀读取中位数约高 8.1%，热点场景基本持平，但样本波动明显：均匀共享 4 的范围为 96,841～112,330 IOPS，独立引擎为 23,895～104,926 IOPS。热点共享 4 有两次约 24,000 IOPS 的慢样本。因此不宣称共享后必然或稳定地提速。

自动 10 worker 在这台机器上更慢，且尾延迟更差。均匀读取在初测和最终矩阵的中位数分别为 69,046 / 20,922 IOPS，两次使用相同直接 I/O 二进制，表明波动很大；不能挑选较好的一轮来宣称性能。CPU 数决定默认资源规模，不代表设备吞吐最优点。自动值按需求保留，用户仍可通过 `InstanceConfig{IOWorkers: 4}` 指定较小的池。

## 前台读取与批量写回混合

`BenchmarkSharedNativeIO` 在 1 或 4 个文件上进行约 1:7 的普通读与 `BulkWriteAt`，使用 128 个客户端、16,384 次操作。读区域不可变，写区域与读区域分离，每次读校验数据；操作大小 8 KiB。最终 F_FULLFSYNC 在计时之外，所以这是共享调度与异步执行的测量，**不是持久事务提交吞吐**，也不能将它与 O_SYNC 写完成逐项等价比较。

| 文件数 | 共享 4 ns/op | 自动 10 ns/op | 共享 4 前台读 p99 μs | 自动 10 前台读 p99 μs |
| --- | ---: | ---: | ---: | ---: |
| 1 | 5,245 | 5,891 | 1,120 | 2,123 |
| 4 | 4,608 | 5,558 | 1,179 | 1,963 |

额外将 Go 执行并行度改为 10 后，均匀多文件读的三轮中位数仍是共享 4 的 114,243 IOPS 对自动 10 的 88,792 IOPS，p99 分别为 965.6 / 2,639 μs。四文件混合负载为 4,477 / 5,577 ns/op，前台读 p99 为 1,203 / 2,314 μs。这组读客户端为 80、混合客户端为 160，不能与上表直接比较绝对值，但同一组内仍显示自动 10 比显式 4 慢，不能仅归因于主矩阵的 GOMAXPROCS=8。

这些结果未定位唯一根因。更多 worker 的调度成本、Darwin AIO 行为以及部分窗口的定时检查均是待分析因素，不能据此直接归因于某个系统调用或锁。没有修改系统 AIO 配额来美化结果。

## 历史版本回归对照

热读仍使用原 `BenchmarkResearchResidentGet`，8 个并发 worker、1,024 个键、100 B 值、全缓存命中，计时 1 秒。单文件批量写为一笔事务的 8,192 条 16 B 键/100 B 值；四文件写为每文件一笔事务，共 8,192 条 8 B 键/100 B 值。两项写入均包含持久提交。文件页容量保持既有基准设置；I/O 使用各版本的配置模型，因此端到端样本包含默认池从每库配置变为实例 CPU 自动配置的影响。

原始单文件读使用同一个预先生成的 256 MiB 文件，8 KiB 随机读、1,024 个客户端、32,768 次操作，两版本都显式使用 4 worker / QD256，隔离后端改造开销。

| 操作 | 基线 ns/op | 候选 ns/op | 耗时变化 |
| --- | ---: | ---: | ---: |
| 全命中 Get | 369.8 | 375.9 | +1.6% |
| 单文件批量写 | 16,228 | 15,963 | −1.6% |
| 四文件并发批量写 | 11,856 | 11,488 | −3.1% |
| 原始单文件读，固定 4 worker | 9,063 | 8,969 | −1.0% |

这些样本范围均有重叠，没有确立整体系统提速，也不把中位数接近解释成完全没有开销。最终 Get 的范围为基线 367.3～378.9、候选 367.4～377.9 ns/op。原始单文件读的候选范围为 101,087～113,917 IOPS；初测还有一次仅 22,843 IOPS 的样本，仍保留在初测 CSV。

## 热读回退与字段布局

初测全命中 Get 从 370.4 增至 392.2 ns/op（+5.9%），尽管每次读取仍为零缺页、112 B 和一次分配。移除文件级 I/O 配置字段后，`DB` 布局改变，热读指针与频繁更新的事务状态更接近。为检查布局影响，只把初始化后不变的 `tree` / `pool` 指针移到 `DB` 开头，没有改变读取算法、锁或缓存容量。

五轮交错执行基线、初版候选和重排候选，中位数分别为 366.3、396.4、374.1 ns/op。重排比初版候选少约 5.6%，支持保留这个布局调整；没有硬件计数器证据，不能把缓存行共享视为已证实的唯一原因。调整后重新编译、执行完整验证并跑最终主矩阵，得到上表的 +1.6% 差异。

## 验证与复现

最终完整 research 套件在 Darwin arm64 上通过无 cgo、race 和 vet；YCSB 子模块通过 race/vet。Linux amd64/arm64、Windows amd64、Darwin amd64 的全部根模块 research 测试交叉编译通过，Windows 后端另外完成 arm64 编译；Linux/Windows 未在本机运行。

新增测试覆盖双向准入保留、按文件/类别调度、跨文件屏障与关闭、未准入等待者关闭、故障时区分排队和内核在途请求、native 多文件同偏移隔离、关闭重开与 CPU 默认配置。Linux 管道测试编译覆盖首请求仍未完成时使用空槽；Darwin 检查已完成槽位的轮转；Windows 编译覆盖多个 HANDLE 故障排空，以及唯一完成消费者已退出、完成包尚未出队的情况。普通单次 I/O 失败与共享基础设施失效有不同作用域。

```sh
CGO_ENABLED=0 GOFLAGS='-mod=readonly -buildvcs=false' \
  go test -c -tags research -o /path/to/candidate.test
CGO_ENABLED=0 GOFLAGS='-mod=readonly -buildvcs=false' \
  go test -c -tags research -o /path/to/candidate-io.test ./internal/directio

/path/to/candidate-io.test -test.run='^$' \
  -test.bench='^BenchmarkSharedMultiFileRead$/^uniform$/^shared_4$' \
  -test.benchtime=32768x -test.cpu=8 -test.v
# 分别替换 hot_file、separate_4x1、shared_auto；交替先后顺序，五轮。

/path/to/candidate.test -test.run='^$' \
  -test.bench='^BenchmarkSharedNativeIO$/^files=4$/^workers=auto$' \
  -test.benchtime=16384x -test.cpu=8 -test.v

/path/to/candidate.test -test.run='^$' \
  -test.bench='^BenchmarkInstanceParallelFileWrites$' \
  -test.benchtime=8192x -test.cpu=8
```

原始输出、二进制、命令、CPU/Go 信息和数据库目录保留于 `/var/folders/9n/5rz6jf412tn2jszgr1cry7yr0000gn/T/sokv-shared-io-zzynfi7a`，包含 `run-benchmarks.py`、`run-final-benchmarks.py`、`benchmark-environment.json`、`raw-fixture.txt`。四份 CSV 共保留 207 个观测，来自最终 90、初测 90、CPU10 检查 12 和布局对照 15。没有删除测试产物或修改系统设置。
