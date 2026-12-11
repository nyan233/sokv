# 页加密开销

2026-12-11，Apple M1 Pro / macOS arm64，Go 1.25.0，`CGO_ENABLED=0`、`GOMAXPROCS=8`。工作区为 `codex/page-cipher`，基础提交 `b7486a6`，包含此前保留的单文件维护和 WAL 构建优化；两组使用完全相同的实现，仅 `Config.EncryptionKey` 开关不同。[环境和命令](environment.json) · [源码校验值](source-sha256.json)

## 结果

五轮样本中位数；耗时越低越好。

| 场景 | 明文 | AES-256-GCM | 耗时变化 |
| --- | ---: | ---: | ---: |
| 每事务更新 16 行并持久化提交 | 6.362 ms/事务 | 6.585 ms/事务 | +3.5% |
| 跨数据集读取，含 Buffer Pool 缺页 | 81.04 µs/次 | 92.11 µs/次 | +13.7% |
| 同一热 key，缓存命中 | 465.0 ns/次 | 464.5 ns/次 | 基本持平 |

前两项每轮 2,000 次；热 key 最终采用每轮 1,000,000 次。初次 2,000 次热读样本只有约 1 ms，波动明显，不据此判断差异；原始短样本仍保留在 `integration.txt`，较长复测在 `read-hit-long.txt`。

纯页编解码（包括复制输入、页头处理、CRC，以及加密时的随机 nonce）：

| 8 KiB 页操作 | 耗时中位数 | 页字节吞吐 | 额外分配 |
| --- | ---: | ---: | ---: |
| 加密 | 3.126 µs | 约 2.62 GB/s | 16 B，1 次 |
| 解密 | 2.657 µs | 约 3.08 GB/s | 16 B，1 次 |

这些数字是当前机器上的开销观测，不是加密性能提升，也不代表大库、并发吞吐、SQL 端到端或 Linux NVMe 的结果。读盘样本有明显 I/O 波动：明文 75.09–111.33 µs，加密 84.88–96.71 µs。写样本范围也有重叠：明文 6.115–6.424 ms，加密 6.260–6.895 ms；不把一次中位数比例当作所有设备上的固定开销。热缓存读不进入加解密路径。

## 负载和边界

`BenchmarkEncryption` 每组建立独立 DB，预置 4,096 条记录，8 字节 key、256 字节固定 value，单文件缓存限制 32 页；预置后执行一次 Vacuum。测量期间关闭自动 Vacuum，后台定时刷页设为一小时，缓存压力引发的刷页仍启用。所有真实提交及数据页写入都沿用原生 I/O 和持久化屏障；macOS 保留 `F_FULLFSYNC`。

写测试使用单个写协程，在原有 4,096 个 key 中循环更新，每次事务 16 行、每轮 2,000 次提交。读测试在一个已打开的只读快照中运行；跨数据集读取用固定乘法散列选取 key，数据集超过缓存，热读则反复访问 key 0。每次 Get 都验证返回值。初始化、预置、预热、末尾 Close 不计时；本报告的写入耗时包含提交期间遇到的缓存压力维护，但不包含最终关闭维护。

同一组先跑明文后跑加密，未随机交错次序，也未宣称统计显著性。性能测试期间没有并行运行编译、测试或其他压测。数据文件按照仓库约定保留在日志列出的临时目录中，没有删除。

## 复现

从仓库根目录运行：

```sh
CGO_ENABLED=0 go test . -run '^$' -bench '^BenchmarkPageCipher$' -benchmem -benchtime=300ms -count=5 -cpu=8
CGO_ENABLED=0 go test . -run '^$' -bench '^BenchmarkEncryption$' -benchmem -benchtime=2000x -count=5 -cpu=8 -timeout=300s
CGO_ENABLED=0 go test . -run '^$' -bench '^BenchmarkEncryption/(plain|aes256gcm)/read-hit$' -benchmem -benchtime=1000000x -count=5 -cpu=8
```

[微基准原始输出](micro.txt) · [落盘读写输出](integration.txt) · [热读较长复测](read-hit-long.txt) · [所有样本和中位数](summary.json) · [设计及恢复限制](../../docs/page-cipher.md)
