# 页加密

`Config.EncryptionKey` 接受 **32 字节随机原始密钥**，启用 AES-256-GCM；省略或传入空切片使用原有明文格式。密钥属于文件 DB，同一 Instance 中不同 DB 可以使用不同密钥，仍然共享 Buffer Pool 预算和异步 I/O worker。

```go
// key 从应用自己的密钥存储读取；每次重开必须提供相同的 32 字节。
db, err := instance.Open(sokv.Config{
    RootDir: "data",
    Name: "private",
    EncryptionKey: key,
})
if err != nil { return err }
defer db.Close()
```

首次创建时可用 `crypto/rand.Read` 生成密钥，并在应用的密钥存储中安全保存。库不生成或保管用户密钥，不接受口令，也不会把任意长度字符串补齐成 AES 密钥。不要在每次打开数据库时重新生成密钥。`Open` 返回后调用方可以清空自己的密钥切片；DB 保存派生后的 AES 状态，不把原始密钥留在 `db.config` 中。

SQL 沿用同一个 DB：`database/sql.OpenDB(sokvsql.NewConnector(db))`。表、索引、表结构和自增计数器都位于加密的 Bucket 中；SQL、GORM 无需独立的加密选项，不把密钥放进 DSN 或 SQL 文本。

## 覆盖范围和格式

这是 sokv 自己的磁盘格式，**不能与 SQLite SEE / SQLCipher 互相打开**。参考的是页边界加密及同时保护日志的做法：SQLCipher 的设计覆盖主数据库页及 WAL/journal 中的数据；其具体 AES 模式、口令派生和布局与这里不同。[SQLCipher 设计](https://www.zetetic.net/sqlcipher/design/) · [SQLite SEE](https://sqlite.org/see/doc/trunk/www/readme.wiki)

加密覆盖 `.data` 中写出的页面、`.wal` / `.wal.alt` 中的日志块，以及 `.control` / WAL bank header 中的恢复锚点。Buffer Pool、事务、WAL 构建缓冲和查询结果在内存中保持明文。它不保护进程内存、交换文件、core dump、应用自己输出的日志和导出文件；文件名、长度、访问模式、格式标识和随机 salt 仍然可见。

明文 v07 格式不变。加密格式使用独立的 `SOKVPE01`、`SOKVWE01`、`SOKVCE01`、`SOKVBE01` 标识。旧程序会拒绝这些文件。给已有明文数据库设置密钥会返回 `ErrEncryptionMode`，不会自动加密已有文件；不给加密数据库提供密钥会返回 `ErrEncryptionKeyRequired`。当前没有原地转换或在线换钥，转换需要应用读取旧库、写入新建的目标库。

### 密钥与认证

首次创建产生 32 字节随机数据库 salt，持久化在控制槽和 WAL bank header 中。使用 HMAC-SHA256，以原始密钥为 HMAC key，对 `sokv/aes-256-gcm/v1/<domain>\x00 || salt` 求值，分别派生 `page`、`wal`、`header` 三个 AES-256 密钥。输入要求为高熵原始密钥；这里不是口令 KDF。同样的用户密钥创建两个新数据库，会得到不同的派生密钥。

每次加密调用 `crypto/rand` 产生新的 96 位 nonce，GCM tag 为 128 位。即使页号和 pageLSN 相同，重新刷页也产生不同密文，不依赖进程内计数器或提交是否成功。实现使用 Go 标准库 `crypto/aes`、`crypto/cipher`、`crypto/hmac`、`crypto/sha256`，不增加外部密码库或 cgo。

随机 nonce 有使用上限：**同一数据库、同一派生用途的密钥，生命周期内不得超过 2³² 次加密**，重启不会重置这一上限。页用途按刷出的页次数计，WAL 用途按新写入的块次数计，header 用途按头写入次数计；读取和密文原样轮换不计。当前不持久化使用计数、也不自动换钥，长期高写入应用需要在达到上限前迁移到带新 salt/密钥的新库。这遵循 Go 的随机 GCM nonce 使用限制。[Go cipher 文档](https://pkg.go.dev/crypto/cipher#NewGCM)

页认证绑定格式和预期 page ID，可以发现页被交换位置；独立 salt 可以发现跨库替换。认证错误同时匹配 `ErrEncryptionAuth` 和 `ErrCorrupt`，错误密钥和认证头损坏无法可靠区分。AEAD 不提供外部可信的版本锚点，**不保证抵御整库回滚、旧页重放或完整文件截断**。

### 数据页：仍为 8 KiB

| 区间 | 内容 |
| --- | --- |
| 0–7 | 加密页格式标识 |
| 8–19 | 随机 nonce |
| 20–8175 | 8156 字节密文 |
| 8176–8191 | GCM tag |

明文页原有 64 字节页头中，保留需要存储的 28 字节字段（类型/层级、LSN、右链、长度和数量），加上全部 8128 字节页体，共 8156 字节。固定 magic、CRC、隐含的页号和保留零值可在通过认证后恢复。因此不缩小叶页、分支页、版本页或溢出页容量，也不改变页号到文件偏移的映射。

刷页只加密独立快照，不改动正在被读事务使用的页或解码视图；解密发生在缺页读完成之后、页发布到缓存之前。复用既有对齐缓冲区，保留连续页批量提交。命中缓存的读不会重新执行 AES。

### WAL 与控制头

每个 WAL 块预留 48 字节：32 字节外层头（格式、块长、保留位、nonce）和 16 字节 tag。内部仍为原 WAL 块及记录布局，压缩发生在加密前。48 字节计入对齐、块大小上限及构建背压预算，物理长度保持 4096 字节对齐；边界情况下比明文块多一个对齐单元。

整块认证覆盖 WAL 数据、LSN 和 framing。已持久化记录的随机读取需要读取并认证整个块，而不再只读取记录所在的几个扇区；这可能增加大事务回滚及恢复的 I/O。新记录仍并行构建，加密在 WAL writer 组装批次时、全局 WAL mutex 外进行。

WAL 认证不绑定 bank 或物理偏移，以便沿用原双 bank 协议原样复制密文；LSN 和记录序列仍验证。控制槽和 bank header 各占 4096 字节，公开 magic、salt、nonce，恢复锚点（generation/base/bank/checkpoint）加密认证；剩余 padding 必须为零。bank 持久化之后才发布控制槽。创建在两步之间崩溃时，重开复用已持久化 bank 中的 salt，不另建密钥空间。

## 恢复与限制

顺序仍是 WAL 持久化 → 对应数据页落盘；Linux 的同步直接写入、macOS 的 `F_FULLFSYNC`、Windows 的原生持久化路径均保留。ARIES 对通过认证的明文记录执行 redo/undo/CLR，页损坏且有完整有效 redo 基底时仍可按既有协议重建。

错误密钥在恢复或回收 WAL 之前被拒绝。完整密文块认证失败会报错，**即使位于日志尾部也不会自动当作可丢弃的尾巴**。已有完整首扇区、但声明块长超出文件的密文尾块也报错，避免长度篡改导致删除已持久化记录。少于一个 4096 字节扇区的末尾残片仍受既有 checkpoint 下限约束并丢弃。

这是完整性优先的取舍：真实掉电造成完整尾块内的撕裂，或多扇区块只写了一部分时，可能需要从备份恢复，不能承诺所有撕裂都自动恢复。本轮覆盖进程崩溃和篡改注入，没有执行设备掉电实验，也没有第三方密码审计。

## 验证和性能

- 满容量页及分支页字节级往返；重复刷写 nonce 不同；错页号、错 salt、错密钥、nonce/密文/tag 篡改被拒绝。
- WAL 跨扇区打包、随机记录读取；错误密钥、模式混用和启动失败前后四个文件逐字节不变。
- 多 Bucket 并发、MVCC 自读写、溢出页、32 页缓存淘汰、持久化后回滚和 Vacuum 轮换；同一 48 页预算实例混用两个不同密钥的库与一个明文库。
- 11 个子进程崩溃边界，包括 winner、loser、部分 CLR、关闭刷页/发布及 Vacuum 轮换；每个场景恢复并再打开一次。
- SQL 双表事务、唯一/普通索引、自增计数器、回滚和重开；检查四个文件不包含选定明文标记。
- 完整 KV/SQL/GORM race 测试和 vet；macOS `CGO_ENABLED=0` 加密测试；Linux arm64、Windows amd64 的 KV/SQL 无 cgo 编译。

可复现命令、原始样本和条件见 [页加密性能测试](../benchmarks/page-cipher/README.md)。实现位于 `page_cipher.go`、`cipher_header.go`、`cipher_wal.go`，接入点为 `buffer.go`、`wal.go`、`wal_files.go` 和 `wal_recycle.go`。
