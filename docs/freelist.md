# 无序 freelist

实现日期：2026-12-11。实现位于 [`freelist.go`](../freelist.go)。

每个文件数据库共享一个页号栈，各 Bucket 从同一栈领取空闲页。取页为 O(1)，归还单页为均摊 O(1)，不维护 page ID 排序、不使用 min-heap。栈空时沿用原来的高水位分配，页大小仍是 8KiB。栈用一把短 mutex 保护；这次没有增加每 Bucket 预留区或分区锁。

此前热路径本来就用栈，本次将其收拢为独立组件，并改进持久化编码。不能把这次变化描述成“将已有 min-heap 替换后获得吞吐提升”。普通恢复中也取消了将 free map 的 keys 排序的步骤。

## 持久化

现有 `logReclaim` 在读者安全条件满足、回收日志持久化以后，才将页号发布到栈中。页复用写入完整页面镜像；analysis 按 WAL 顺序处理回收和后续页写入，防止把已经复用的页再次分配。

checkpoint 中不再内联整个 JSON `FreePages` 数组。页号采用 little-endian uint64 编码，每条 `logFreelist` 最多 8,192 个 ID，即 64KiB 原始载荷，沿用 WAL 的压缩、CRC 和对齐写入。

各 chunk 的 `Prev` 指向上一块，最终 checkpoint 的 `Freelist` 包含 `First`、`Last`、`Count`。checkpoint 发布整个快照；缺少最终 checkpoint 的残缺 chunk 链不参与恢复。强制最终 checkpoint LSN 就覆盖之前的 chunk，不为每个页号单独同步。

WAL 回收的保留位置包含 freelist 第一块、checkpoint、dirty-page recLSN 和活跃事务 Begin LSN 的最小值。clean Close 同样保留完整 chunk 链。恢复只使用最新完整 checkpoint，校验块类型、链指针、长度、页号数量，以及页号范围和重复项。

新版本可以读取旧的 JSON `FreePages` checkpoint；新 chunk 使用新增的 WAL record kind，**不支持用旧程序降级打开已写入新格式的库**。没有新增数据库文件，备份文件集合仍是 `.data`、`.wal`、`.wal.alt`、`.control`。

## 成本与边界

- 日常取页、归还无需排序。批量归还 N 页是 O(N)，整份 checkpoint 的写入和加载是 O(F)，F 是空闲页数。
- 栈仍全部驻留内存，原始页号载荷为每个空闲页 8 字节，另有 slice 容量和恢复校验开销；没有声称元数据受 Buffer Pool 页预算限制。
- 分块避免 freelist 本身撑爆单条 checkpoint，也避免在序列化时克隆整份页号数组。checkpoint 期间仍持有写操作屏障，大量空闲页时仍有编码和写入成本。
- clean Open 直接恢复名单。异常 Open 仍执行 ARIES、分裂修复和孤儿页/槽扫描；这些检查承担的职责超出 freelist。本次没有取消异常启动全树扫描，也没有引入增量 MVCC GC 或节点合并。
- 其他 JSON restart 元数据（事务表、packed-page 空间索引等）仍有大小边界。

## 验证

`freelist_test.go` 覆盖并发分配唯一性、多 chunk 快照和 WAL 轮换、无序栈顺序保持、clean Open 读页数、复用后高水位不增长、损坏链拒绝，以及子进程中断后的重复恢复。崩溃点包括未完成的新快照、完整 checkpoint、新 WAL bank 已持久化、control 已发布、提交后的复用、未提交复用、回收日志已持久化但尚未发布到内存。

`BenchmarkFreelistEncoding` 仅比较同一页号数组的 JSON 和二进制编码 CPU/内存开销，不包含 WAL 压缩、设备同步或 SQL/KV 吞吐；不能用其结果代替整体数据库性能测量。

```sh
go test -race ./...
go test -run '^$' -bench '^BenchmarkFreelistEncoding$' -benchmem -count=3
```

SQL/GORM 使用独立 Go module，另在 `sql/` 运行 `go test -race ./...`。测试沿用项目的 artifact 目录约定，不自动删除生成的数据库文件。

本次主 module 与 SQL/GORM 的全量 race 测试、两处 `go vet ./...` 均通过；新增的 WAL bank 持久化/control 发布中断点也通过 race 测试。

编码微基准在 Apple M1 Pro、darwin/arm64、Go 1.25.0 下执行，页号取自 200GiB/8KiB 页空间的高地址区并打乱顺序，以下为三次样本的中位数。原始记录见 [encoding.txt](../benchmarks/freelist/encoding.txt)。

| 页号数量 | JSON 编码 | 二进制编码 |
| --- | ---: | ---: |
| 1,024 | 18.435 µs | 1.931 µs |
| 1,000,000 | 16.631 ms | 1.166 ms |

微基准一次编码整个数组，生产路径按 64KiB chunk 编码并写 WAL；以上数字仅量化编码步骤，不是整份 checkpoint 延迟或整体写入吞吐提升。

## KV / SQL 整体压测

同机 A/B 只撤销 freelist 改动作为基线；一个文件包含 1,000 个 Bucket / SQL 表，1GiB Buffer Pool、8 并发，通过真实插入、删除、Vacuum 产生约 12.8 万空闲页。主矩阵每项 5 组配对，另对 SQL 混合读写加长复核，共 130 个正式样本；原始记录、方法及边界见 [完整性能报告](../benchmarks/freelist/README.md)。

维护收益较明确：KV / SQL 无并发 checkpoint 耗时分别降低 28.33% / 27.31%，有并发混合读写时事务 P99 降低 13.95% / 16.36%；空闲库正常重开耗时分别降低 15.06% / 10.63%。多数日常吞吐变化在几%以内，不能称为明显整体提速。SQL 短混合负载测到 −7.78%，事务数扩大到 4 倍后为 +4.32%，原因尚未定位；普通 KV 混合事务 P99 也测到 +8.32%。这次结果支持持久化维护的改善，不支持“所有业务负载都更快”。

测试以预热后的少量活跃数据为主；文件大小约 1GiB，大部分是已经回收的空闲空间，不代表大规模冷读或 Linux NVMe 的吞吐。130 个样本均保持数据文件大小不增长并通过记录数及正常重开校验。
