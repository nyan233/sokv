# Bucket 与 SQL 索引：验证及性能 — 2026-12-03

实现引入 v07 多树格式：每个 Bucket 有独立的 B-link 根描述页，跨 Bucket 修改使用同一文件事务及 WAL。SQL 表和二级索引使用真实 Bucket；主键和二级索引的等值/范围路径进入 Get/Scan，查询后仍检查原始谓词。配置与接口见 [Bucket 指南](buckets.md)，语法与计划限制见 [SQL 设计](sql-design.md)。

## 方法

- Apple M1 Pro，10 个逻辑 CPU，macOS 27.0.1 arm64，Go 1.25.0。
- 基线为 `56e329c`（共享 Buffer Pool 和 I/O，v06 单树）；候选为本报告随附的 v07 Bucket/索引实现。基线和候选提前编译，计时期间没有并行编译、测试或分析器。
- 固定 `GOMAXPROCS=8`，五轮串行执行，偶数轮反转样本顺序。下表报告中位数，[CSV](bucket-index-samples.csv) 保留全部 70 个观测，不删除较慢样本。
- SQL 基准均使用 4 个共享 I/O worker、QD256、4,096 页缓存、200 μs group commit delay，关闭自动 vacuum，定时刷脏设为一小时。Darwin 原生窗口仍为每 worker 最多 16。
- 查询是内存可容纳的数据集。插入/更新包含事务提交和 Darwin F_FULLFSYNC；建表、建索引、生成数据及结果校验放在各基准约定的计时区间之外。未执行 Linux NVMe、冷缓存、物理掉电或长时间 SSD 稳态试验。

## 二级索引与扫描

两侧都是候选版本，使用同样的 2,048 行、六列数据、128 B BLOB、prepared `SELECT id FROM bench WHERE name = ?`。每次只匹配一行，按固定步长轮换参数；区别是有没有普通二级索引 `by_name(name)`。每轮 256 次查询，EXPLAIN 验证访问路径，逐次检查返回 ID。

| 路径 | ns/query | B/query | allocs/query |
| --- | ---: | ---: | ---: |
| 表 Bucket 全扫描 | 928,995 | 1,602,473 | 26,424 |
| 二级索引定位后回表 | 4,923 | 3,422 | 72 |

该选择性等值查询约快 **188.7 倍**。扫描范围为 900,587～945,689 ns/query，索引为 4,746～6,296 ns/query。收益来自减少候选行读取、解码和物化，不能推广为所有 SQL 查询都快相同比例。OR、复杂表达式、混合数值比较等场景可能回退到扫描；没有统计信息驱动的优化器、覆盖索引或排序消除。

## 插入时的索引维护成本

两侧各从空表开始，写入相同的 128 行六列数据，每行独立提交；每行含 128 B BLOB。比较只有主键与增加一个 `by_name(name)` 二级索引，计时之后核对总行数和末行索引查询。

| 索引设置 | ns/insert | B/insert | allocs/insert |
| --- | ---: | ---: | ---: |
| 只有主键 | 4,779,906 | 67,652 | 124 |
| 主键 + 二级索引 | 4,826,051 | 96,720 | 170 |

中位耗时增加约 1.0%，但分配字节数增加约 43.0%，分配次数增加约 37.1%。两组耗时范围重叠：4.709～4.834 ms 与 4.709～4.998 ms。持久化延迟限制了本机此工作负载的吞吐，不能从耗时接近得出索引维护没有成本；多个索引、大键、批量写入及其他设备需要另外测量。本项没有单独测量索引的 WAL 字节开销。

## 与上一版的回归对照

SQL 使用原 `BenchmarkSQLStorage` 和相同逻辑数据：512 行、每行含 1 KiB BLOB。扫描执行 128 次；32 行一事务插入执行 16 次（共 512 行）；`update512` 实际是在 512 行中按主键更新一行，每次提交，执行 16 次。旧版需先扫描行，新版主键路径只读取目标行。两版无额外二级索引。

原生 KV 对照保持 `BenchmarkResearchResidentGet` 的 1,024 键全命中读取，以及 `BenchmarkResearchSmallRecordWrites` 的单事务 8,192 条 16 B 键/100 B 值；I/O 默认配置在两版均按同一主机 CPU 数选择。

| 操作 | 基线 ns/op | 候选 ns/op | 中位耗时变化 |
| --- | ---: | ---: | ---: |
| SQL 全扫描 512 行 | 672,238 | 620,406 | −7.7% |
| SQL 持久插入 32 行 | 5,833,539 | 5,854,950 | +0.4% |
| SQL 主键定位并持久更新一行 | 4,995,036 | 4,423,594 | −11.4% |
| 默认 KV 树全命中 Get | 371.0 | 367.4 | −1.0% |
| 默认 KV 树批量写，每条 | 15,746 | 16,138 | +2.5% |

这些端到端耗时的样本范围均有重叠，不据此宣称整体系统稳定提速或完全没有回退。主键更新的内存分配则由 1,462,430 B / 6,523 次降到 98,492 B / 136 次。原生 KV 热读仍为零缺页、112 B 和一次分配；原生批量写的分配次数从 26 增至 27 次/条。

## 验证

最终 research 全套无 cgo、race 和 vet 通过；YCSB 子模块 race/vet 通过。所有根模块 research 测试交叉编译通过 Linux amd64/arm64、Windows amd64 和 Darwin amd64；本机原生执行仅 Darwin arm64。SQL parser 的两 worker、有时限 fuzz 检查通过 130,073 次执行，不代表穷尽验证。

测试覆盖独立物理树及分裂、嵌套/二进制名称、类型冲突、Begin 快照与自身写入、跨树键锁、同树多写、两种并发策略、祖先删除冲突、删除重建后的旧句柄、读者保留期间 vacuum、描述页明确复用、共享 packed 页存活值、Checkpoint/Vacuum 与写者并行。崩溃测试包含子树已落盘的 loser 更新、跨 SQL/KV 的两个 loser 事务及嵌套树重新创建，均检查两次恢复结果。追加定向 race 回归还确认乐观事务的私有嵌套建树经历实际 WAL 轮换后，可以提交并重开，或回滚后安全回收。

SQL 检查包含 EXPLAIN 路径、复合等值/范围边界、残余过滤、预编译参数、唯一 NULL、REAL 正负零、超过 2^53 的混合数值比较、TEXT/BLOB 零字节及最大键、建索引回填失败、索引/主键变更维护、事务错误回滚、并发表写者和旧快照跨索引/表重建。

v06 完整和短 WAL/control 头均明确拒绝。另由基线程序实际生成 v06 数据库，候选 Open 返回 ErrFormat，四个既有文件的 SHA256 全部保持不变。Astra 复查发现的短旧头误入初始化问题已修复。没有删除文件或修改系统设置。

## 复现

```sh
CGO_ENABLED=0 GOFLAGS='-mod=readonly -buildvcs=false' \
  go -C sql test -c -tags research -o /path/to/candidate-sql.test .

/path/to/candidate-sql.test -test.run='^$' \
  -test.bench='^BenchmarkSQLSecondaryIndex$/^lookup$/^secondary_index$' \
  -test.benchtime=256x -test.cpu=8 -test.v
# 将 secondary_index 改为 table_scan，交错先后顺序，五轮。

/path/to/candidate-sql.test -test.run='^$' \
  -test.bench='^BenchmarkSQLSecondaryIndex$/^insert$/^secondary_index$' \
  -test.benchtime=128x -test.cpu=8 -test.v
# 对照 primary_only。
```

代码、原始 stdout、基线/候选二进制、`run-benchmarks.py`、真实 v06 文件、测试数据库和环境记录均保留在 `/var/folders/9n/5rz6jf412tn2jszgr1cry7yr0000gn/T/sokv-buckets-validation-skk0wca9`。旧版二进制/JSON 存储对照仍保留在 [原 SQL 报告](sql-storage-results.md)。
