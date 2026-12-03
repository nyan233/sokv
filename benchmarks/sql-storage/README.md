# SQL table storage comparison

对比提交 `3dc6e39` 的真实 JSON SQL 存储路径与当前二进制实现。相同的 `sql/storage_benchmark_test.go` 原样用于两个 worktree，不在新版本里模拟旧 JSON 路径，也不切换 durability 或事务策略。结果见 [sql-storage-results.md](../../docs/sql-storage-results.md)。

准备基线（保留该 worktree 和压测文件，不自动删除）：

```sh
git worktree add --detach /private/tmp/sokv-sql-json-baseline 3dc6e39
python3 benchmarks/sql-storage/compare.py \
  --baseline /private/tmp/sokv-sql-json-baseline \
  --optimized "$PWD" \
  --output /private/tmp/sokv-sql-storage-comparison \
  --rounds 5 --operations 256 --cpu 8 --codec-time 200ms
```

输出目录必须不存在。脚本会将相同 benchmark 文件复制到基线；若基线已有不同版本的同名文件，会报错而不覆盖。之后先构建两个无 cgo 的测试二进制，再交替运行 JSON→binary、binary→JSON。正式测量阶段只有一个 benchmark 进程；请避免其他测试、构建和磁盘负载。

输出包含每轮日志、`samples.csv` 全量原始样本、`summary.csv` 中位数与范围、源码快照及 SHA-256、版本信息、二进制和全部数据库 fixture。脚本与 benchmark 不删除文件。异常样本不会自动丢弃，命令失败会停止本次比较。

可用 `--suite codec` 或 `--suite sql` 单独运行一组。针对并发写入做更长的复核时，使用 `--suite parallel-write --operations 4096`，其余参数相同；仍交替运行五轮。务必给每次运行使用新的输出目录。

## 工作负载

- Row codec：同一条六列记录，BLOB 分别为 64 B、1 KiB、8 KiB，分别测 encode/decode，报告 ns/op、B/op、allocs/op 和编码字节数。
- Catalog decode：从该版本真实 CREATE TABLE 写出的 catalog 读出字节，测 decodeSchema；不包含 KV Get。
- `scan512`：512 行、每行 1 KiB BLOB，预编译 SELECT 所有列并排序，完整消费并检查结果。每次操作返回 512 行。
- `parallel_scan512`：同一数据集，通过连接池并发执行完整扫描；并发度由 `--cpu` / GOMAXPROCS 决定。
- `durable_insert1`：每次操作插入一行并持久提交。
- `durable_insert32`：每次操作在一个显式事务中插入 32 行并持久提交。
- `update512`：在 512 行中修改一个轮转主键的 REAL 列。当前 SQL 执行器仍会扫描整表，再更新并持久提交。
- `parallel_insert_tables`：每个 worker 使用不同表，逐行持久提交，不产生同表写锁冲突；有 group commit 机会。

所有 SQL 负载使用相同六列定义和确定性伪随机 BLOB。没有压缩性很强的全零 payload。数据生成、DDL、Prepare、预填充、读取预热和最后的 Close/checkpoint 都不计入操作耗时。每次写操作的 Commit 屏障仍计时。读取 fixture 为新建的相同逻辑数据集，不把 JSON 文件当成二进制数据库打开。

配置固定为 4096 页 Buffer Pool（32 MiB 原始页）、4 个 I/O worker、每 worker 请求深度 256、group commit delay 200 μs。关闭自动 vacuum，MaxWALBytes 设为极大值，定时刷脏间隔一小时；Buffer Pool 仍可因压力正常刷脏。默认固定 256 次 SQL 操作：批量插入每个样本共 8192 行，其余插入每个样本共 256 行。操作数相同，避免时间制插入压测导致两个实现的数据量不同。

`rows/s` 对批量插入和扫描分别乘以 32、512；更新按实际修改的一行计。文件指标在关闭数据库后采集：`data-file-B` 是数据文件逻辑长度，`wal-files-B` 是两个 WAL 文件及 control 文件逻辑长度之和，均不是 SSD 物理写入量或设备写放大。历史版本尚未 vacuum，因此它们也不是仅存活行的稳态空间。

单独运行：

```sh
CGO_ENABLED=0 go -C sql test -run='^$' \
  -bench='^BenchmarkSQL(RowCodec|CatalogDecode)$' -benchmem -benchtime=200ms -cpu=8
CGO_ENABLED=0 go -C sql test -run='^$' \
  -bench='^BenchmarkSQLStorage$' -benchmem -benchtime=256x -cpu=8
```

这些是固定数据量的短程压测，扫描主要测热缓存下的 SQL/codec 路径，不能据此推断冷读、TB 级数据集、持续 SSD GC、尾延迟或 Linux io_uring 性能。
