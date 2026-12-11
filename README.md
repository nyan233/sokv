# sokv

一个用 Go 编写的嵌入式有序 KV 库，无需独立服务。支持快照事务、多读多写、范围扫描、同文件多 Bucket，以及可选的 [`database/sql` 接入](sql/README.md)。

## 快速上手

需要 Go 1.23+；支持 Linux、macOS 和 Windows，具体运行要求见[平台说明](docs/storage-overview.md#原生-io)。

```sh
mkdir sokv-demo && cd sokv-demo
go mod init example.com/sokv-demo
go get github.com/nyan233/sokv
```

写入、读取并提交一个事务：

```go
package main

import (
	"context"
	"fmt"

	"github.com/nyan233/sokv"
)

func main() {
	db, err := sokv.Open(sokv.Config{RootDir: "data", Name: "example"})
	if err != nil {
		panic(err)
	}
	defer db.Close()

	tx, err := db.Begin(context.Background(), false) // 可写事务
	if err != nil {
		panic(err)
	}
	defer tx.Close() // 未提交时回滚

	if _, err := tx.Put([]byte("hello"), []byte("world")); err != nil {
		panic(err)
	}
	value, found, err := tx.Get([]byte("hello")) // 提交前就能读到自己的写入
	if err != nil {
		panic(err)
	}
	if err := tx.Commit(); err != nil {
		panic(err)
	}
	fmt.Printf("hello = %s (found: %t)\n", value, found)
}
```

保存为 `main.go` 后执行 `go run .`，输出 `hello = world (found: true)`。在本仓库中也可直接运行 `go run ./example/kv`。示例数据保存在当前目录的 `data/` 下。

只读事务使用 `db.Begin(ctx, true)`；范围读取使用 `tx.Scan(start, end)`。事务读取 Begin 时的快照和自己的修改。冲突通过错误返回，由调用方决定是否重试；并发策略、配置和字节 API 见 [KV 使用指南](docs/kv-guide.md)。

`sokv.Open` 打开的文件数据库默认共用 128 MiB 原始页缓存预算和按 CPU 逻辑线程数配置的 I/O worker。需要独立资源或自定义容量时，用 `NewInstance` 创建实例，再通过 `instance.Open` 创建或打开文件数据库，见[实例配置示例](docs/kv-guide.md#实例与文件数据库)。

项目仍在开发中，当前格式不兼容旧版本；已有数据库请先阅读[格式与兼容性](docs/storage-overview.md#文件格式与兼容性)。

## Bucket

一个文件 DB 可以保存多棵独立的树。沿用上面的 import 和已打开的 `db`，下面的函数创建两个 Bucket，并在同一事务中读写、一起提交：

```go
func writeBuckets(ctx context.Context, db *sokv.DB) error {
	tx, err := db.Begin(ctx, false)
	if err != nil {
		return err
	}
	defer tx.Close() // 未提交时回滚两个 Bucket 的修改

	users, err := tx.CreateBucketIfNotExists([]byte("users"))
	if err != nil {
		return err
	}
	orders, err := tx.CreateBucketIfNotExists([]byte("orders"))
	if err != nil {
		return err
	}
	if _, err := users.Put([]byte("42"), []byte("Alice")); err != nil {
		return err
	}
	if _, err := orders.Put([]byte("1001"), []byte("user:42")); err != nil {
		return err
	}
	value, found, err := users.Get([]byte("42")) // 提交前即可读到自己的写入
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	fmt.Printf("user = %s (found: %t)\n", value, found)
	return nil
}
```

在上面的 `main` 中调用 `writeBuckets(context.Background(), db)` 并检查返回错误，即可输出 `user = Alice (found: true)`。

- 打开已有 Bucket：`tx.Bucket(name)`，缺失返回 `nil, nil`；只读事务也可使用。
- 扫描与删除键：`bucket.Scan(start, end)`、`bucket.Delete(key)`；大量数据可用 `ScanPage` / `ScanPageReverse` [正向或倒序分页](docs/buckets.md#分页扫描)。
- 嵌套与管理：`bucket.CreateBucketIfNotExists(name)` 创建子 Bucket，`tx.BucketNames()` 枚举顶层名称，`tx.DeleteBucket(name)` 删除整个 Bucket。

Bucket 句柄只在所属事务内有效，新事务需要重新打开。普通键与子 Bucket 不能同名。[完整用法与事务语义](docs/buckets.md)。

## 页加密

打开时提供 32 字节随机原始密钥，即可启用 AES-256-GCM，数据页和 WAL 一起加密：

```go
// key 从应用自己的密钥存储读取；重开必须使用相同密钥。
db, err := sokv.Open(sokv.Config{
    RootDir: "data", Name: "private", EncryptionKey: key,
})
if err != nil { return err }
defer db.Close()
```

SQL / GORM 直接复用这个 DB。省略密钥则使用原明文格式；当前不支持原地转换或在线换钥，也不兼容 SQLite 加密文件。[密钥使用限制、格式与恢复说明](docs/page-cipher.md)。

## Benchmark

**与 SQLite 的 SQL 事务对比**：TPC-C 派生负载，完整单仓库、9 张表、初始 59.9 万行，三轮成功事务/s 中位数：

| 并发客户端 | sokv/sql | SQLite |
| ---: | ---: | ---: |
| 1 | 176.3 | 236.4 |
| 4 | 236.3 | 224.8 |
| 8 | 231.9 | 205.0 |

M1 Pro / macOS，8 KiB 页、128 MiB 页缓存配置预算，每轮预热 10 秒、测量 60 秒；保留完整持久化和默认后台维护。18 个样本均通过重开业务校验。SQLite 单客户端更快；sokv 并发吞吐中位数略高、总体 p99 较低，但 p50/p95 较高，吞吐范围存在重叠。这不是官方 TPC-C 分数。[延迟、范围、配置差异与原始结果](docs/tpcc-sqlite-results.md) · [复现方法](benchmarks/tpcc/README.md)。

SQL 提前获取行锁的独立对照：原版已经支持行锁；调整加锁顺序后，1／4／8 客户端吞吐中位数变化均在 1% 以内，未见稳定的 TPC-C 提速。[行为修正与成对测试](docs/sql-row-lock-results.md)。

**后续 WAL 优化**：同负载的三版本、27 个样本对照中，最终版 1／4／8 客户端为 **189.0／280.3／291.6 TPS**，比同期原版提高 3.1%／21.2%／22.1%。并发 p99 改善，但 8 客户端 p95 从 97.8 增至 140.9 ms，重试次数增加。[实现、取舍与原始结果](docs/wal-lazy-begin-results.md)。

**页加密开销**：M1 Pro / macOS，五轮中位数，32 页缓存的小库对照中，开启 AES-256-GCM 后，16 行持久化提交耗时约增加 3.5%，含缺页读取增加约 13.7%，热缓存读基本持平。[条件、波动和原始样本](benchmarks/page-cipher/README.md)。

**Buffer Pool**：KV 默认 S3-FIFO；SQL 可通过 `sokvsql.NewInstance` 使用默认 CLOCK。同一 Instance 的文件和 Bucket 共用页预算与缓存管理器。1,000 Bucket、1–2 GiB 缓存的拆锁实验没有带来一致的写入提升，已撤回。[实测与限制](benchmarks/bucket-pools/README.md) · [策略对照](benchmarks/buffer-aging/README.md)。

**IM SQL 并发优化**：单库 3 张表、100 万条消息，初始文件约 1.02 GB，128 MiB 页缓存。M1 Pro / macOS，保留正常持久化与后台维护，三轮中位数：

| 分布与读/写协程 | 成功读请求/s（旧 → 新） | 成功写提交/s（旧 → 新） | 写 p99 ms（旧 → 新） |
| --- | ---: | ---: | ---: |
| 热点 32/8 | 5269 → 5495 | 98 → 828 | 301.9 → 24.8 |
| 热点 64/16 | 6169 → 6021 | 80 → 1450 | 342.9 → 32.5 |
| 全域随机 32/8 | 1218 → 1197 | 83 → 755 | 303.0 → 23.5 |

新版以上样本的写重试耗尽为 0，旧版失败率分别为 18.94%、37.37%、20.72%；读写连接等待均为 0。一次读可能返回 50 行，库不会自动重试业务事务。[对照条件与完整结果](docs/im-sql-optimization.md) · [此前 1,000 万消息基线](docs/im-sql-results.md) · [运行方法](benchmarks/sql-im/README.md)。

**大库日常 SQL 模拟**：单个 DB、64 张表、初始 64 GiB 数据文件（62.46 GiB 正文），1 GiB 页缓存、独立读池与单连接写池。三轮成功业务操作/s 的中位数：

| 访问分布 | 1 客户端 | 8 客户端 |
| --- | ---: | ---: |
| 80% 热点 + 20% 全域 | 427.7 | 869.0 |
| 全域随机 | 350.1 | 817.3 |

Apple M1 Pro / macOS，每轮预热 5 秒、测量 30 秒；目标 75% 读、25% 写，保留默认后台维护。以上为 `8fb918d` 基线，64 GiB 装载后的一次 Vacuum 约 6.6 分钟。[延迟、波动、数据规模与完整测试条件](docs/sql-large-results.md) · [复现方法](benchmarks/sql-large/README.md)。

**启动优化**：同一份 64 GiB SQL 库，正常关闭后的打开从旧版 **474.6 秒**降到新版 **60.9 毫秒**（新版三次中位数）。旧库首次打开或异常退出仍走完整恢复。[对照数据、适用条件与验证](docs/fast-open-results.md)。

历史 YCSB 纯读基线（Workload C），单位 ops/s，三轮中位数：

| 并发客户端 | sokv | bbolt | Pebble | Badger |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 333,577 | 312,703 | 236,949 | 178,126 |
| 8 | 407,674 | 336,750 | 399,678 | 288,293 |
| 32 | 431,857 | 358,955 | 405,012 | 317,149 |

Apple M1 Pro / macOS，20,000 条约 1 KiB 记录，预热后每轮 500,000 次读取；sokv 基线为 `d535a77`。这是热数据集的历史测量，不代表当前版本或 Linux NVMe 的性能上限。[完整读写结果、版本及测试条件](docs/ycsb-kv-results.md) · [复现方法](benchmarks/ycsb/README.md)。

写入、恢复时间和日志空间的前后对比见 [增量 WAL 性能报告](docs/wal-delta-results.md)。SQL 二进制存储的独立对比见 [SQL 性能报告](docs/sql-storage-results.md)。

## 接下来

- [KV 使用指南](docs/kv-guide.md)：事务、冲突处理、配置、字节接口与测试命令。
- [SQL 快速上手](sql/README.md)：DDL/DML、时间、自增主键、结构查询与 `database/sql`；[GORM 接入](sql/gorm/README.md)。
- [存储设计](docs/storage-overview.md)：B-link Tree、MVCC、ARIES、I/O 与当前限制；[详细不变量](docs/storage-design.md)。
- [论文与优化记录](docs/blink-write-paper-review.md)：论文来源、已采用的思路、代码位置、实测结果及尚未实现的方向。
- [SQL 设计](docs/sql-design.md)：支持的语法、事务语义、执行过程与二进制格式。
- [验证记录](docs/validation.md)：测试覆盖、平台验证范围与性能实测。

[MIT License](LICENSE)
