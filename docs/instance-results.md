# 实例共享缓存验证与性能 — 2026-12-03

`Instance` 管理多个文件数据库的页预算、CLOCK 淘汰、刷脏压力调度和汇总统计；文件的 WAL、事务/锁、恢复、刷脏执行器及原生 I/O 队列保持独立。默认总预算由原先每文件 1,024 页改为默认实例共用 16,384 页（128 MiB 原始页数据）。这里的性能比较显式指定容量，避免把默认容量变大当成算法收益。接口和配置迁移见 [KV 指南](kv-guide.md#实例与文件数据库)，实现边界见 [存储设计](storage-design.md#modules-and-page-publication)。磁盘格式仍为 v06。

## 测量条件

- Apple M1 Pro，macOS 27.0.1 arm64，Go 1.25.0，模块语言版本 Go 1.23；原生 AIO/F_NOCACHE，保留 F_FULLFSYNC。
- 基线为 `8b7238b6ceecf046db7d80fa48d09b59d4e80ccf`；候选为本报告随附的实例实现。无 cgo 的 research 测试二进制预先编译，测试、编译和性能采样分开执行。
- 每项五轮，奇数轮先基线/分区，偶数轮先候选/共享；所有性能样本串行运行。表格为中位数，[CSV](instance-samples.csv) 保留全部 50 个观测。
- 没有清系统缓存、SSD 稳态预处理、Linux NVMe 实测或物理掉电测试。以下是本机特定工作负载的延迟测量，不能外推设备吞吐上限。

## 同样内存预算下的容量利用

`BenchmarkInstanceHotFileBudget` 比较候选实现的两种配置：两个独立实例各 64 页，或两个文件共用一个 128 页实例。总预算都为 128 页。热点文件有 96 个键，每个值 4 KiB，分别使用独立版本页；冷文件只有一个键。初始化和刷盘不计时，在同一个只读快照内用固定步长遍历热点键 32,768 次，逐次检查值，`GOMAXPROCS=1`。

| 配置 | ns/Get 中位数 | 五轮范围 ns/Get | 缺页/Get | 分配/Get |
| --- | ---: | ---: | ---: | ---: |
| 独立 64 + 64 页 | 53,439 | 46,022～69,471 | 0.9999 | 16 |
| 共享 128 页 | 697.5 | 692.2～753.9 | 0 | 1 |

共享后热点集合可以全部驻留，避免固定分区下反复读取版本页；本例耗时约为原来的 1/76.6。这个例子刻意展示冷热容量不均的收益，**不能解读成整个库普遍快 76 倍**。如果各文件都很热、总工作集仍超过实例预算，共享本身不能消除缺页。

## 原有路径与多文件写入

热读使用原有 `BenchmarkResearchResidentGet`：1,024 个键、100 B 值、2,048 页容量，单次读取后验证值，每轮 1 秒，分别运行 1/8 个并发 worker。两个版本缺页均为 0，每 Get 均为 112 B、1 次分配。

单文件批量写使用原有 `BenchmarkResearchSmallRecordWrites`：一笔事务写入 8,192 条记录，16 B 键、100 B 伪随机值、2,048 页容量，包含最终持久提交；`GOMAXPROCS=8`。

四文件写使用 `BenchmarkInstanceParallelFileWrites`：每文件一个 goroutine/事务，各写入 2,048 条记录，共 8,192 条，8 B 键、100 B 伪随机值，包含四笔持久提交；`GOMAXPROCS=8`。每文件上限固定 512 页，所以两版本的有效总上限均为 2,048 页。该夹具仅使用旧版本已有的接口，将同一测试文件复制到基线后编译。它检验共享锁在四文件并发写下的成本，没有制造缓存压力。

| 操作 | 基线 ns/op | 候选 ns/op | 耗时变化 |
| --- | ---: | ---: | ---: |
| 热读，1 worker | 256.3 | 265.0 | +3.4% |
| 热读，8 workers | 368.6 | 369.6 | +0.3% |
| 单文件批量写 | 15,627 | 15,475 | −1.0% |
| 四文件并发批量写 | 11,842 | 12,107 | +2.2% |

这些路径没有确立提速；各项样本范围重叠，也不据此宣称完全没有开销。共享缓存仍在 pin、缺页与淘汰时获取实例锁；热读沿用文件内的不可变视图路径。四文件结果不能代替更多文件、全缺页、大事务或长期稳定性测试。最终判断应结合目标设备和业务的工作集分布。

## 复现

在两个版本分别编译二进制；四文件写的夹具需要先复制到基线：

```sh
CGO_ENABLED=0 GOFLAGS='-mod=readonly -buildvcs=false' \
  go test -c -tags research -o /path/to/candidate.test

/path/to/candidate.test -test.run='^$' \
  -test.bench='^BenchmarkInstanceHotFileBudget/shared_128$' \
  -test.benchtime=32768x -test.cpu=1
# 同一二进制将子项改为 separate_64_plus_64；交换两者顺序，重复五轮。

/path/to/candidate.test -test.run='^$' \
  -test.bench='^BenchmarkResearchResidentGet$' -test.benchtime=1s -test.cpu=1,8
/path/to/candidate.test -test.run='^$' \
  -test.bench='^BenchmarkResearchSmallRecordWrites$' -test.benchtime=8192x -test.cpu=8
/path/to/candidate.test -test.run='^$' \
  -test.bench='^BenchmarkInstanceParallelFileWrites$' -test.benchtime=8192x -test.cpu=8
# 对基线运行相同命令，交替先后顺序，重复五轮。
```

测试夹具、二进制、原始输出和命令保留在 `/private/tmp/sokv-instance-validation-fjwffhwq`；数据库产物目录记录于测试日志。基线工作树为 `/Users/rainstorm/GitRepo/github.com/zbh255/sokv-instance-baseline`。没有删除文件或调整系统设置。
