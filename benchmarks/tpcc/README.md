# sokv/sql 与 SQLite：TPC-C 派生负载

在同一进程模型下，通过 `database/sql` 对比两个嵌入式 SQL 引擎。九张业务表、数据生成、五类事务逻辑及执行的 SQL 语句共用；SQLite 驱动依赖仅在这个独立 Go module 内，不加入 KV/SQL 产品模块。

基准从旧的 `codex/tpcc-kv-sql` / `5178f9d` 工作负载迁入，改为比较当前 main 的 sokv/sql 与 SQLite，并把 Delivery 的最早待办查询改成有序 `LIMIT 1`。这是 **Derived from TPC-C**，没有终端思考时间、键入时间、审计或正式资格验证，不能与官方 tpmC 分数比较。[TPC-C 业务概览](https://tpc.org/tpcc/detail5.asp)

## 运行

需要 Go 1.23+、Python 3 和 SQLite C 驱动所需的 C 编译器。在仓库根目录执行：

```sh
python3 benchmarks/tpcc/run_suite.py \
  --output /absolute/path/to/new-results-directory \
  --clients 1 4 8 --rounds 3 --warmup 10s --duration 60s
```

输出目录必须尚不存在。工具先构建同一个二进制，再依次装载、校验两个引擎的完整单仓库数据，并要求两个初始逻辑摘要相同。每次测量从各自已关闭的种子库复制出独立库；引擎和并发配置交替执行，不同时跑两端。

每个样本先预热，再测量，停止接收新请求后等待在途请求完成，等待时间计入分母。随即关闭、重开并验证全部业务数据。原始 JSON、执行命令、数据库副本、源码快照、依赖版本和二进制摘要都保留；剩余空间不足以创建下一个副本并保留 30 GiB 余量时停止。**不自动删除数据文件**。

单独执行某一步：

```sh
CGO_ENABLED=1 go -C benchmarks/tpcc build -o /absolute/path/tpcc ./cmd/tpcc
/absolute/path/tpcc seed -backend sokv -dir /absolute/path/new-seed
/absolute/path/tpcc validate -backend sokv -dir /absolute/path/new-seed
/absolute/path/tpcc run -backend sokv -dir /absolute/path/copied-seed \
  -clients 8 -warmup 10s -duration 60s -run-id 1
```

`-backend sqlite` 切换引擎。`seed`、`run`、`validate` 的缩放参数必须一致；同一目录重复运行要更换 `run-id`，避免 HISTORY 标识重复。开发测试可缩小数据规模，但不能把缩小后的结果标成完整单仓库。

## 配置

| 项目 | sokv/sql | SQLite |
| --- | --- | --- |
| 引擎 | 当前 checkout，原生 Go 存储 | `mattn/go-sqlite3 v1.14.53` 自带的 C SQLite，实际版本写入结果 |
| 页大小 | 8 KiB | `page_size=8192`，建库时设定并读取验证 |
| 页缓存配置预算 | Instance 共享 128 MiB，CLOCK | 所有读写连接私有 cache_size 上限之和 128 MiB |
| 读/写池连接上限 | 各等于客户端数 | 各等于客户端数 |
| 写事务 | 引擎原有多写快照事务 | `BEGIN IMMEDIATE`，由 SQLite 串行化写事务 |
| 只读事务 | 独立读池、只读快照 | 独立读池、`BEGIN DEFERRED`、`query_only=ON` |
| 持久化 | 原有直接 I/O 和同步屏障；Darwin 保留 `F_FULLFSYNC` | WAL、`synchronous=FULL`、`fullfsync=ON`、`checkpoint_fullfsync=ON` |
| 自动维护 | 默认 100 ms 刷脏、1 分钟 Vacuum、64 MiB WAL 触发 | `wal_autocheckpoint=1000`，保留自动 checkpoint |
| mmap / 加密 | 不使用 mmap；不加密 | `mmap_size=0`；不加密 |

SQLite 的 `FULL` WAL 提交会同步日志；macOS 的 `fullfsync` 进一步选择设备同步方法。配置写入后查询 PRAGMA 检查实际值。[SQLite PRAGMA](https://www.sqlite.org/pragma.html#pragma_synchronous) · [fullfsync](https://www.sqlite.org/pragma.html#pragma_fullfsync)

SQLite WAL 模式允许读写并行，但同一时刻只有一个 writer；这里没有在应用层额外加写锁。SQLite `BUSY` 使用 5 秒 busy timeout，仍失败时与 sokv 的事务冲突一样重试整笔业务输入，并报告重试数和包含等待的延迟。[SQLite 并发模型](https://www.sqlite.org/wal.html#concurrency)

缓存预算是配置上限，不等于进程 RSS。SQLite 缓存属于连接，连接按需打开；一个连接的空闲份额不会自动转借其他连接。SQLite 还可使用 OS 页缓存，而 sokv 的数据 I/O 绕过它；本测试不清空 OS 缓存、不修改系统设置，也不声称两端总内存占用或冷盘状态相同。

## 负载和正确性

默认一仓库、10 个区、每区 3,000 位客户和初始订单、900 笔待交付订单；100,000 种商品及本仓库存，初始每单 5–15 行。九表是 Warehouse、District、Customer、History、Orders、New-Order、Order-Line、Item、Stock。金额使用整数分，复合业务主键编码成有序 `INTEGER PRIMARY KEY`。

事务目标混合：New-Order / Payment / Order-Status / Delivery / Stock-Level = **45 / 43 / 4 / 4 / 4**。保留 NURand、按姓找客户并取下中位、约 1% New-Order 的无效末行回滚、坏信用客户数据更新、库存计数和一次 Delivery 处理多个区的业务语义。单仓库没有远端仓库访问；小规模双仓库重放测试单独覆盖远端支付和供货。

两端都使用客户姓名和客户订单二级索引。Delivery 使用主键区间 `ORDER BY pk LIMIT 1`，LatestOrder 使用客户索引 `ORDER BY order_id DESC LIMIT 1`。关系遍历用同一事务内的点查/范围查完成；Stock-Level 在 Go 中对近期订单的商品去重，再按键读取本仓库存，不是引擎各自优化后的 JOIN / COUNT DISTINCT 表达式。更新通过共同适配器写回完整业务行。这是同一 SQL 访问路径的对照，不是每个引擎各自最优 SQL 的上限测试。

成功提交、规定的回滚、冲突尝试和重试分别计数；延迟从首次尝试开始，包含锁等待及退避。失败或重试耗尽会使整个样本失败，不把错误请求当吞吐。报告“成功提交事务/s”和“成功提交新订单/min”，不使用官方 tpmC 名称。

完整验证检查：九表行类型/主键、引用关系、仓库/区域/HISTORY 金额相等、客户余额及付款/交付计数、订单号连续、待办与承运状态、明细金额/供货仓及库存累计量。固定输入重放还比较两个引擎的业务输出和最终摘要，确认回滚与只读请求不改变状态。测试只检查这些业务不变量，不宣称两种引擎的事务隔离强度相同。

```sh
go -C benchmarks/tpcc test -race ./... -count=1
go -C benchmarks/tpcc vet ./...
```

2026-12-11 的完整单仓库对比见[性能报告](../../docs/tpcc-sqlite-results.md)，18 个原始样本及汇总保存在 [results/2026-12-11](results/2026-12-11)。数据库副本、源码快照和二进制留在报告中记录的外部运行输出目录。

## 同一引擎改动前后的对照

保留旧版二进制及已关闭的完整单仓库种子库后，可以与当前 checkout 对比。该脚本构建新版，交替运行两个版本，每次都复制种子库，并在测量后重开校验；不重新装载或修改原种子库。

```sh
python3 benchmarks/tpcc/run_compare.py \
  --baseline /absolute/path/to/previous-results/tpcc \
  --seed /absolute/path/to/previous-results/seed-sokv \
  --output /absolute/path/to/new-comparison-results \
  --clients 1 4 8 --rounds 3 --warmup 10s --duration 60s
```

当前比较标签为 `baseline` 与 `early-row-lock`，用于验证 SQL 提前锁定主记录的改动；数据规模固定为本页的完整单仓库。输出包含两个二进制、当前源码快照及差异、原始样本、重开校验和中位数/范围。它只比较两个 sokv 版本，不重跑 SQLite。

其他优化可通过 `--candidate-label NAME` 设置当前源码的标签，通过重复的 `--extra-candidate LABEL=/absolute/path/tpcc` 加入已冻结的中间版本。中间版本必须带有相邻的 `metadata.json`，其二进制摘要会被校验。三个或更多版本按轮次轮换顺序，以区分不同改动的效果。

本次结果：1／4／8 客户端的吞吐中位数变化分别为 −0.01%、+0.43%、−0.80%，未见稳定提升。[加锁顺序、行为测试与完整报告](../../docs/sql-row-lock-results.md) · [18 个原始样本](results/2026-12-11-row-lock)。

## 性能诊断

`run -profile-dir /absolute/path/new-profile-directory` 可输出 CPU、block、mutex、allocs profile，并在 JSON 中增加每类操作的调用数和累计耗时。目录必须尚不存在且父目录已存在。采样覆盖预热和测量、不包含打开与关闭；allocs 为进程累计分配。诊断会增加开销，默认关闭，不用于正式吞吐对比。

[低吞吐诊断](../../docs/tpcc-diagnosis.md)记录了提交等待、冲突后的空回滚同步，以及对应的最小复现和优化优先级。

[后续 WAL 优化对照](../../docs/wal-lazy-begin-results.md)包含原版、仅延迟 BEGIN、再加入组提交调度的 27 个样本。原始数据保存在 [results/2026-12-11-wal-optimization](results/2026-12-11-wal-optimization)；吞吐和 p99 改善，同时保留 p95 回退与重试增多的说明。
