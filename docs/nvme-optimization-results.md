# NVMe 方向的第一轮优化：实现与实测

日期：2026-12-01。实现位于 `codex/blink-aries-mvcc`，对照引擎为 `f3ccdba`（引擎代码与调研时的 `0d7e7b7` 相同）。依据见 [论文调研](nvme-btree-paper-notes.md)，设计不变量见 [storage-design.md](storage-design.md)。

这轮保留固定 **8 KiB 页、Begin 快照、自身未提交写可见、可选悲观/乐观控制、GetForUpdate、ARIES、WAL-before-data 和持久 Commit**。磁盘格式升级为 **v05**，不兼容 v04。

## 实现

- **缓存读路径：** 常驻页通过并发目录读取原子发布的不可变视图，绕过全局 pin/unpin 元数据锁；通知 channel 仅在确有等待者时创建。淘汰不修改旧视图，frame 不改作其他页 ID，epoch 保护页/槽复用。缺页和写页仍走 pin/latch。
- **版本槽页：** ≤ 2 KiB 的 value 共用固定 8 KiB 页，使用稳定槽号；较大 value 保持专页/溢出页。16 个分片按空闲空间档位选择页。回收清空槽前仍等待读者退出，活邻居不移动槽号；重启清理孤儿槽并重建空间索引。
- **WAL 打包和 force：** 逻辑记录装入 4 KiB 对齐、通常不超过 64 KiB 的块。已经提交给 I/O 的块即封口，后续追加不重写其 padding。undo 支持块内定位，回收保留包含最早所需 LSN 的完整块。提交/checkpoint、刷数据页或 8 MiB 日志缓冲背压才请求 force。大的 checkpoint 块最多 128 MiB。
- **完整镜像的编码：** 共享版本页使用简单字节游程编码；其他页/检查点继续 DEFLATE BestSpeed。编码变大时保存原始字节。两种编码都能还原完整 after-image、pageLSN 和校验和，没有引入依赖旧页基底的 delta redo。
- **清洁 victim / 批量刷脏：** CLOCK 只淘汰清洁帧；脏页占容量 75% 或缺页无清洁 victim 时唤醒共享刷脏器。先 force 对应 WAL，再并行写页，最后一次数据 Sync；并发更新过的页继续保持 dirty。`DirtyPages`、`DemandFlushes`、`DirtyEvictionWaits` 可观察压力，后两者不是物理 Sync 计数。
- **持续 I/O 补位：** Linux SQ/CQ、Darwin AIO、Windows IOCP 均在请求完成后补充空位。Sync 阻止后续请求越过屏障，Close 排空请求。Darwin 原生窗口仍最多 16；Linux/Windows 采用配置深度。这项尚未证明独立吞吐收益，详见下面的实测限制。

## 环境与方法

macOS / arm64，Apple M1 Pro，Go 1.25.0，语言目标 Go 1.23；使用本项目的 F_NOCACHE / POSIX AIO / F_FULLFSYNC。基准与 race、编译检查分开执行；每组报告三个样本和中位数。没有关闭 WAL、MVCC、持久化或校验。

这些结果用于核验共用层瓶颈，不是 Linux io_uring、目标服务器 NVMe 或稳定态 NAND 写放大成绩。固定相同物理缓存页数不代表两版总 RSS 相等；打包降低缓存占用本来就是本轮收益之一。测试未覆盖整个工作负载空间，也没有 p99 或真实掉电结果。

基线使用独立 detached worktree `/private/tmp/sokv-nvme-baseline.U9LRtn`，只复制相同的 `nvme_pipeline_test.go` 测量代码，未修改基线引擎。实现 worktree 为 `/private/tmp/sokv-blink-aries-mvcc`。main 及其原有未提交修改未动。

## 小记录空间

1024 条，16 B key + 100 B 确定性伪随机 value，一个悲观事务；2048 帧。排除初始化页/日志，提交并 flush 后计数。逻辑总量 118,784 B。最终三个样本一致。

| 指标 | 基线 | v05 | 变化 |
| --- | ---: | ---: | ---: |
| 新分配数据页 | 8,437,760 B | 196,608 B（192 KiB） | −97.67% |
| 新增 WAL | 8,462,336 B | 4,644,864 B（4.430 MiB） | −45.11% |
| 数据分配 / 逻辑字节 | 71.03× | 1.66× | |
| WAL / 逻辑字节 | 71.24× | 39.10× | |
| 每条数据分配 / WAL | 8,240 / 8,264 B | 192 / 4,536 B | |
| 树页分裂 | 5 | 5 | |

这是新分配页面和主机 WAL 字节，不是整库文件总大小、累计数据刷写量或 NAND WAF。WAL 仍反复记录完整共享页，所以 39.10× 依然很高；本轮没有把这部分问题宣称为已经解决。

## 常驻读取

1024 条记录、2048 帧，每个 worker 独立只读事务；全部 0 miss/op。每个样本 1 秒，worker 数等于 GOMAXPROCS。

| Workers | 基线三次 ns/op | v05 三次 ns/op | 中位数总吞吐：基线 → v05 | 吞吐比 |
| ---: | --- | --- | --- | ---: |
| 1 | 426.2 / 481.6 / 417.7 | 256.9 / 276.7 / 266.6 | 2.35 → 3.75 M Get/s | 1.60× |
| 2 | 623.8 / 600.1 / 590.7 | 247.3 / 245.0 / 233.8 | 1.67 → 4.08 M Get/s | 2.45× |
| 4 | 1019 / 1060 / 1026 | 259.7 / 215.8 / 225.8 | 0.975 → 4.43 M Get/s | 4.54× |
| 8 | 1424 / 1415 / 1471 | 383.9 / 377.9 / 384.0 | 0.702 → 2.60 M Get/s | 3.71× |

每次 Get 从 **448 B / 4 allocs** 降至 **112 B / 1 alloc**。这些读取样本是在缓存/槽页/队列改动完成后采集；随后只调整 WAL 编码和 force 触发，不改变被计时的常驻只读路径。4 到 8 workers 仍有负扩展；事务状态表、共享统计及 CPU 调度等仍可能限制扩展，不能称为全引擎无锁。

## 固定工作量写入

`nvme_pipeline_test.go` 的两个探针都计入一个事务的 Begin、全部 Put 和 durable Commit；数据库初始化/Close 不计时。它们是所有改动合并后的 A/B，不能将全部差异归给某一项论文技术。

| 工作量 | 基线三个 ns/op | v05 三个 ns/op | 中位数 | 中位数吞吐比 |
| --- | --- | --- | --- | ---: |
| 1024 条 16 B key / 100 B 伪随机 value，2048 帧 | 102636 / 95780 / 94755 | 81731 / 77708 / 77404 | 95.78 → 77.71 µs/条 | 1.23× |
| 1000 条 8 B key / 4 KiB 伪随机 value，32 帧 | 8102598 / 7826138 / 7708368 | 620041 / 606852 / 625083 | 7.826 → 0.620 ms/条 | 12.62× |

4 KiB value 超过槽页阈值，因此第二项不依赖小版本密度收益；每条约一次淘汰（基线 0.976，v05 1.005–1.006）。其 WAL Sync 从每条约 **0.946** 降至 **0.063**；这是 WAL force 统计，不包含数据文件 Sync。小记录整笔事务最终只需 **1 次 WAL force**，基线约 15 次。

第二项刻意制造小缓存连续脏页淘汰，旧版单页刷脏/同步的成本很高，不能把 12.62× 外推成通常 KV 吞吐。较早一组基线的两项中位数分别为 93.79 µs 和 7.465 ms，保留在原始目录中；与最终结论方向一致。

开发中的全 DEFLATE 槽页版本曾出现小记录写回退，未作为最终结果。最终针对共享页改用轻量游程编码并按需 force 后，完整镜像/恢复保证保留，回退消除。旧中间输出也保留，避免只留下有利样本。

## 连续异步读取：未证明吞吐收益

固定独立 8 MiB 文件、8 KiB 读、32 个 worker、GOMAXPROCS=1，绕过 Buffer Pool；不使用随磁盘格式变化的数据文件。每样本 3 秒。

| | 三次 ns/read | 中位数 |
| --- | --- | ---: |
| 基线 | 24844 / 22625 / 22743 | 22.743 µs |
| 持续补位 | 23099 / 21972 / 28593 | 23.099 µs |

中位数慢约 1.6%，范围明显重叠；更短的 1 秒样本也波动很大。**这里没有稳定加速证据，不计入优化收益。** 队列补位及屏障顺序已通过协议测试和 Darwin 原生读写验证，Linux/Windows 仅完成交叉编译。目标 NVMe 上的在途深度、长尾和持续负载仍待原生测量。

## 正确性验证与复现

完整 race 套件、补充 WAL 背压/清洁 victim 测试、`go vet -tags research ./...`、Linux amd64/arm64 与 Windows amd64 全包测试交叉编译通过。覆盖槽复用/重启、相邻版本、空值/溢出、游程镜像校验、块内 undo 读取、WAL 回收边界、撕裂后继块、现有 CLR/重复恢复/并发 MVCC 测试、I/O 屏障和 Close 排空。详细记录见 [validation.md](validation.md)。

```sh
export GOCACHE=/private/tmp/sokv-go-cache
export GOFLAGS='-mod=readonly -buildvcs=false'
go test -race -count=1 -timeout 3m ./...
go vet -tags research ./...
go test -tags research -run '^TestResearchSmallRecordFootprint$' -count=3 -v
go test -tags research -run '^$' -bench '^BenchmarkResearchResidentGet$' -benchtime=1s -count=3 -cpu=1,2,4,8 -benchmem
go test -tags research -run '^$' -bench '^BenchmarkResearchSmallRecordWrites$' -benchtime=1024x -count=3 -cpu=8
go test -tags research -run '^$' -bench '^BenchmarkResearchDirtyEviction$' -benchtime=1000x -count=3 -cpu=8
go test -tags research -run '^$' -bench '^BenchmarkResearchStreamPages$' -benchtime=3s -count=3 -cpu=1
```

原始产物：`/private/tmp/sokv-nvme-optimized.U9LRtn`。最终空间/写入为 `footprint-accepted.txt`、`small-write-accepted.txt`、`dirty-accepted.txt`；对应基线为 `small-write-baseline-metrics.txt`、`dirty-baseline-metrics.txt`，空间基线在原调研目录 `/private/tmp/sokv-nvme-research.CoQQvk`。读取为 `resident-{baseline,final}.txt`，连续 I/O 为 `stream-long-{baseline,final}.txt`；验证为 `race-complete.txt`、`race-pressure.txt`、`vet.txt`、`cross-build.txt`。测试数据库、诊断输出和对照 worktree 全部保留，未执行删除或系统配置变更。

热点提前分裂、树节点合并、精细 MVCC GC、delta redo、固定注册缓冲区和 SPDK/FDP 没有纳入本轮。需要相应工作负载和恢复设计支持后再决定；本次性能结果不代表这些功能已经实现。
