# 单库 64 表的日常 SQL 压测

基准使用一个 sokv 文件数据库，通过 `database/sql` 执行 62 张事实表和两张维表的日常查询与写入。事实表分为 24 张小行表、24 张中行表、14 张大行表。默认正文为 1,920、16,064 和 64,640 字节，按种子、表和主键生成。维表各有 256 行。[测量方法](../../docs/sql-large-methodology.md) · [64 GiB 实测结果](../../docs/sql-large-results.md)

## 构建和运行

在仓库根目录执行以下命令。使用专用目录保留数据库、装载清单、命令和报告。默认空间上限为 200,000,000,000 字节，同时预留 32 GiB 文件系统可用空间。

```sh
artifact_root=$(mktemp -d)
(cd sql && go build -o "$artifact_root/sql-large" ./cmd/sql-large)

"$artifact_root/sql-large" load \
  -artifact-root "$artifact_root" -dir "$artifact_root/db" \
  -target-data-bytes 68719476736 -min-payload-bytes 34359738369 \
  > "$artifact_root/load.jsonl"

"$artifact_root/sql-large" suite \
  -artifact-root "$artifact_root" -dir "$artifact_root/db" \
  -client-counts 1,8 -localities hot,uniform -pools split \
  -rounds 3 -warmup 5s -duration 30s \
  > "$artifact_root/suite.jsonl"

"$artifact_root/sql-large" validate \
  -artifact-root "$artifact_root" -dir "$artifact_root/db" \
  > "$artifact_root/validate.jsonl"
```

装载目标同时比较数据文件的逻辑长度和已分配块，并单独核算已提交正文。中断装载后，用同一目录和相同种子、正文参数运行 `load`，可按清单核对最后一批并继续。开发验证可把独立测试库的 `-target-data-bytes` 和 `-min-payload-bytes` 改为 `134217728` 和 `0`，再将计时缩短到几秒。

默认矩阵在同一次打开中依次运行 12 个样本。独立的读池服务查询，单连接写池服务写请求和读写事务。每个样本包含预热、计时以及等待在途请求结束。热点模式中 80% 的基础键抽自所选表前 1% 的键，其余 20% 抽自全表。均匀模式的基础键全部抽自全表。两个模式都对 62 张事实表均匀抽样。同一库的后续样本继承早先写入和缓存状态。

## SQL 访问与验证

目标请求权重为点查 30%、二级索引 20%、主键区间 10%、分组聚合 10%、维表 JOIN 5%、插入 10%、更新 7%、删除 5% 和跨表事务 3%。列表和聚合候选最多 16 行。JOIN 的两侧是固定的 256 行维表。运行前逐表用 `EXPLAIN` 核对主键和复合索引的路径。

点查核对正文主键、表标识、长度和 CRC。列表和聚合核对返回的键、记录数与金额。写语句核对影响行数，跨表事务在提交或回滚前从事务内读回两张表写入的行。预期回滚的事务还从独立读池核对两行缺失。运行报告可保留可重开复验的写入见证。

验证命令重新打开数据库，在每张事实表均匀抽检最多 16 个基础键，重新生成正文并逐字节核对，同时检查两张维表的行数和全部连接结果。报告分别列出装载清单行数、正文大小和实际抽检数。

`observe.py` 可在带归属标记的专用目录中包装命令，分别记录 `.data`、两份 WAL、全目录字节数、卷可用空间和进程内存。样本报告以实际计时分母为准，装载、重开和独立校验各自计量。

测试使用小规模专用数据库，可用 `SOKV_LARGE_TEST_ROOT` 指定已存在的目录。测试覆盖查询边界、失败的批量装载、九类日常操作、回滚及重开后的写入见证。

```sh
(cd sql && go test -race ./cmd/sql-large)
```
