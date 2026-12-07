# ORDER BY / LIMIT 优化前后

2026-12-07，Apple M1 Pro / macOS arm64，Go 1.25.0，`CGO_ENABLED=0`。基线为 main `a7c3465`；优化版本为本报告同分支的有序扫描实现。两边使用完全相同的[测试代码](../../sql/ordered_scan_benchmark_test.go)、数据与 SQL，单调用方顺序运行，先测基线再测优化版，没有同时运行压测。

## 条件

- 20,000 行，INTEGER 主键、16 个 tenant、created、score、128 字符 TEXT payload；一个 `(tenant,created)` 二级索引。
- 每次返回 50 行，查询 id 与完整 payload；每轮逐行校验所有 ID、顺序、行数和 payload。
- 页缓存 64 × 8 KiB = 512 KiB；数据集大于缓存。每个样本独立建库，装载与 Prepare 不计时，先执行一次查询预热。
- 3 个样本，每个 20 次查询；以下时间、分配字节和分配次数各取中位数。固定次数的小规模对照，不代表并发吞吐或冷启动延迟。

## 结果

| 查询 | 优化前 / 次 | 优化后 / 次 | 分配字节 / 次，前 → 后 | 分配次数 / 次，前 → 后 |
| --- | ---: | ---: | ---: | ---: |
| 主键 `ORDER BY id DESC LIMIT 50` | 74.152 ms | 39.833 μs | 22,155,881 → 47,219 | 226,557 → 769 |
| `WHERE tenant=7 ORDER BY created DESC,id DESC LIMIT 50` | 107.178 ms | 65.450 μs | 14,277,875 → 53,529 | 53,374 → 987 |
| 无索引 `ORDER BY score DESC,id ASC LIMIT 50` | 77.194 ms | 63.700 ms | 22,085,170 → 19,494,325 | 226,252 → 228,383 |

主键路径从读完整 20,000 行变为只取末尾一批；复合索引路径从回表约 1,250 行变为取 50 行。优化后所需页面可以驻留小缓存，基线仍要扫描更大的工作集，因此前两项的大幅收益同时包含减少扫描、回表、排序和缓存淘汰的效果，不能解释为 B-tree 单次操作本身加速上千倍。

无索引 Top-N 仍扫描所有候选行，中位耗时减少 **17.5%**，累计分配字节减少 **11.7%**，分配次数增加约 **0.9%**。堆最多保留 OFFSET+LIMIT 行，另有当前扫描批次；B/op 是一次查询的累计分配量，**不是峰值驻留内存**。本次没有测峰值 RSS。

该结果不代表 200 GB 数据库的整体提速、随机翻页或并发写入性能。无 LIMIT 查询仍需收集最终全部结果；不匹配索引的排序和深 OFFSET 仍有扫描成本。[计划选择、错误语义及限制](../../docs/sql-ordered-scans.md)

## 复现

将同一个 `ordered_scan_benchmark_test.go` 放入基线的 sql 目录，在两个版本分别运行：

```sh
CGO_ENABLED=0 go -C sql test -run '^$' \
  -bench '^BenchmarkSQLOrderedLimit$' -benchmem -benchtime=20x -count=3
```

[基线原始输出](before-darwin-arm64.txt) · [优化后原始输出](after-darwin-arm64.txt)

测试目录与基线 worktree 保留，没有执行文件删除。
