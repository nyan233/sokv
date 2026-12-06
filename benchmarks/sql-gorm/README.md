# SQL IN 多点查找

2026-12-06，Apple M1 Pro / macOS arm64，Go 1.25.0，CGO_ENABLED=0。每个样本建 10,000 行表，按 8 个固定主键查找，使用预编译；初始化与装载不计时，先预热一次。页缓存为 64 × 8 KiB，3 次 × 20 查询，以下取中位数。

| 查询 | 时间/次 | 分配字节/次 | 分配次数/次 |
| --- | ---: | ---: | ---: |
| `id IN (...)`，主键多点查找 | 9.902 μs | 7,267 | 153 |
| 等价的 8 项 OR，当前整表扫描计划 | 11.403 ms | 5,609,292 | 99,079 |

这是同一版本上索引多点查找与扫描的访问路径对照，说明小 ID 集合查大表的收益；不是整个数据库或 GORM 的吞吐提升，也不代表长 IN 列表、冷启动、并发或写入性能。测试逐次确认结果为 8 行。

```sh
CGO_ENABLED=0 go -C sql test -run '^$' \
  -bench '^BenchmarkSQLMembership$' -benchmem -benchtime=20x -count=3
```

[原始结果](darwin-arm64.txt) · [测试代码](../../sql/membership_benchmark_test.go) · [设计与功能验证](../../docs/sql-gorm-design.md)

临时数据保留，未执行文件删除。
