# 自增 ID：MySQL、PostgreSQL、SQLite 与 sokv

调研日期：2026-12-06。核验 MySQL/InnoDB 8.4 手册及源码标签 `mysql-8.4.0`、PostgreSQL 18 手册及源码标签 `REL_18_0`；这两部分是官方文档和静态源码核验，不是运行数据库得到的实验结果。SQLite 部分另注明源码版本和本地内存实验范围。讨论普通持久表和 logged sequence，默认步长为 1。

## 最终实施：事务内的内部计数器表

用户最终选择在 SQL 层维护内部计数器表，每次自动生成时递增，显式大值推进上限，删除行不降低上限。已在 `codex/sql-autoincrement` 实现；下面的 atomic 恢复、独立事务号段和 KV 元数据扩展方案保留为评估记录，不是当前实现。

- [sequence.go](../sql/sequence.go) 使用内部 Bucket `\x00sokv.sql/v1/sequences`，按表名保存 8 字节非负 int64 上限。与业务行、索引和 DDL 共用原事务，没有新增 KV 接口、页格式或 WAL 类型。
- 第一版支持整数主键 `AUTO_INCREMENT`。INSERT 省略该列，或使用 NULL、DEFAULT、0 时生成正整数；显式非零值及 UPDATE 主键的大值提高上限，小值不回退。计数器不存在或损坏时返回错误，不尝试扫描数据后重置。
- 一条语句逐行分配并记录最大值，结束时写回一次；同事务的后续语句能读到更新后的计数器。提交保存历史上限，删除/清空以及重启不重用这些值；回滚则连计数器一起撤销，未提交号码可以重用。DROP/CREATE 是新表生命周期，可以重置。
- `GetForUpdate` 的计数器锁持续到事务结束；同表 INSERT 和修改主键的 UPDATE 可能等待或冲突，包括因旧快照落后于其他提交而冲突。不同表计数器独立，普通快照读、DELETE 和不修改主键的 UPDATE 不获取该计数器锁。为保持改动集中，当前明确接受这一并发限制。
- 多行 INSERT 的 `LastInsertId()` 返回第一个生成 ID。显式值混合插入时不承诺按行号推导其余 ID。初版 SQL catalog 写 v4，自增属性使用列标志 bit 3；当前 v5 仍保留该标志并兼容 v3/v4，详见[结构演进](sql-gorm-design.md)。未生成 ID 的 Result 现返回 `(0,nil)`，GORM 混合批次逐行获得实际 ID；行头继续使用 v2。

[接口及语义](sql-design.md#自增主键) · [行为、并发与崩溃恢复测试](../sql/autoincrement_test.go) · [基准入口](../sql/autoincrement_benchmark_test.go) · [实测条件与结果](../benchmarks/sql-autoincrement/README.md)

## MySQL：表级计数器，短时预留号段

InnoDB 在内存表对象保存计数器。默认 `innodb_autoinc_lock_mode=2` 不取专用表级 `AUTO-INC` 锁，但仍由 `innobase_lock_autoinc()` 取得 `autoinc_mutex`。`get_auto_increment()` 在锁内读取起点、预留所需数量、提高计数器，然后立即释放；不能把 mode 2 称为“无锁”。[8.4 参数](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_autoinc_lock_mode)、[分配源码](https://github.com/mysql/mysql-server/blob/mysql-8.4.0/storage/innobase/handler/ha_innodb.cc)

普通单行、多行 `INSERT ... VALUES` 的行数已知，属于 simple insert，可一次预留。`INSERT ... SELECT`、`LOAD DATA` 属于行数未知的 bulk insert，mode 2 下可与其他语句交错；纯 simple insert 的单语句生成值没有这种空洞，混合显式 ID/自动 ID 除外。mixed insert 可能多预留而浪费号码；bulk 的估计也可能造成语句之间跳号。因此不能把“多行插入”一律归为 bulk，也不能保证所有批次连续。[8.4 发号规则](https://dev.mysql.com/doc/refman/8.4/en/innodb-auto-increment-handling.html)

mode 0 的专用 `AUTO-INC` 锁通常持有到**语句结束**；mode 1 的 bulk 使用该锁，simple 通常只短时分配，但遇到已有专用锁会等待。这些不是事务结束才释放的业务行锁。mode 0/1 主要还承担语句复制的确定性要求，不能仅按吞吐取舍。[锁模式](https://dev.mysql.com/doc/refman/8.4/en/innodb-auto-increment-handling.html)

持久化与内存预留分开：插入路径从行值提高持久计数水位，`dict_table_autoinc_log()` 写 redo，checkpoint 将动态元数据纳入持久存储；恢复结合字典水位与后续 redo。该函数明确不在这里强制刷盘，故“已预留”不等于“每个号码已落盘”。异常退出前 redo 未刷盘，先前分配值可能再次出现。[插入路径](https://github.com/mysql/mysql-server/blob/mysql-8.4.0/storage/innobase/row/row0ins.cc)、[计数器日志](https://github.com/mysql/mysql-server/blob/mysql-8.4.0/storage/innobase/dict/dict0dict.cc)、[恢复说明](https://dev.mysql.com/doc/refman/8.4/en/innodb-auto-increment-handling.html)

## PostgreSQL：独立 sequence，缓存与 WAL 预记分开

identity 由隐含 sequence 提供值。省略列或写 `DEFAULT` 时，重写器生成 `NextValueExpr`，执行器调用 `nextval_internal()`；不是每次插入扫描 `MAX(id)+1`。`ALWAYS` 需要 `OVERRIDING SYSTEM VALUE` 才接受显式 ID，`BY DEFAULT` 允许直接指定。[identity 文档](https://www.postgresql.org/docs/18/ddl-identity-columns.html)、[重写器](https://github.com/postgres/postgres/blob/REL_18_0/src/backend/rewrite/rewriteHandler.c)、[执行器](https://github.com/postgres/postgres/blob/REL_18_0/src/backend/executor/execExprInterp.c)

`CACHE` 默认 **1**。调大后，每个 backend 保留自己的号段，后续命中直接取本地值；例如 A 预留 1–10，B 预留 11–20，调用可依次返回 1、11、2，连接结束的剩余号会丢弃。它提高分配效率，却放弃跨会话按调用时间递增。[CREATE SEQUENCE](https://www.postgresql.org/docs/18/sql-createsequence.html)

取新号段时，`read_seq_tuple()` 短时排他锁定 sequence 页，更新后释放。另有 `RowExclusiveLock` 留到顶层事务结束：这是 **relation 锁**，彼此兼容，用于协调冲突 DDL，不是把所有 `nextval()` 串行到事务提交的行锁。缓存命中也先初始化/锁定 sequence。[sequence.c](https://github.com/postgres/postgres/blob/REL_18_0/src/backend/commands/sequence.c)、[锁兼容关系](https://www.postgresql.org/docs/18/explicit-locking.html#LOCKING-TABLES)

`SEQ_LOG_VALS=32` 是另一层优化：需要生成 WAL 时预记更远的未来状态，减少后续 WAL 记录；checkpoint 后按页 LSN 判断是否重记。它不是用户 `CACHE` 参数，也不是每次 `nextval()` 都同步刷盘；即使 `CACHE=1`，崩溃恢复也可能跳过预记号码。[nextval_internal 源码](https://github.com/postgres/postgres/blob/REL_18_0/src/backend/commands/sequence.c)

## SQLite：B-tree 末尾取号，加普通表保存历史水位

补充核验日期：2026-12-06。源码固定为 SQLite `version-3.51.0`；末尾另列本机 SQLite 3.54.0 的内存行为实验，两者版本与证据范围分开。

普通 `id INTEGER PRIMARY KEY` 已经是 ROWID 的别名；省略或传 `NULL` 就会自动取号，不必写 `AUTOINCREMENT`。通常取当前表最大 ROWID 加 1，空表从 1 开始，删除最大行后可能重用它的 ID。`INTEGER PRIMARY KEY AUTOINCREMENT` 额外记住历史水位，防止正常删除后重新自动使用已提交插入的号码；它增加存储与写入开销，也不保证无空洞。[官方自增说明](https://www.sqlite.org/autoinc.html)

**源码观察：** `OP_NewRowid` 调用 `sqlite3BtreeLast()`，取得最右记录的整数 key 后加 1；不是遍历整表执行 SQL `MAX()`。`sqlite3BtreeLast()` 若游标已有效且有 `BTCF_AtLast` 标记就直接返回，否则从根走到最右叶。这是游标位置复用，不是跨事务的持久号段缓存。普通 ROWID 到达有符号 64 位上限时会尝试随机未用正整数；AUTOINCREMENT 路径遇到上限则报 `SQLITE_FULL`。[OP_NewRowid](https://github.com/sqlite/sqlite/blob/version-3.51.0/src/vdbe.c)、[B-tree 最右路径](https://github.com/sqlite/sqlite/blob/version-3.51.0/src/btree.c)

历史水位保存在内部表 `sqlite_sequence(name,seq)`，由现有表存储和日志机制管理。建 AUTOINCREMENT 表会创建该内部表；相应水位行按需建立，删除业务表时删除对应行。它不是放在每张表根页上的专用计数器字段。[文件格式](https://www.sqlite.org/fileformat2.html#the_sqlite_sequence_table)

**源码观察：** `sqlite3AutoincrementBegin()` 生成语句初始化代码，读取该表的 sequence 值到 VDBE 寄存器；`OP_NewRowid` 的 P3 指向水位寄存器，使新号同时高于当前 B-tree 最大值和水位。逐行 `autoIncStep()` 通过 `OP_MemMax` 跟踪最大值，也包含显式插入的高 ID；`autoIncrementEnd()` 在顶层语句退出前把变化写回内部表，触发器插入共享顶层跟踪状态。多行插入不必每行读写一遍 sequence 表，且这里没有独立于业务事务的预留提交。[insert.c](https://github.com/sqlite/sqlite/blob/version-3.51.0/src/insert.c)、[水位指令](https://github.com/sqlite/sqlite/blob/version-3.51.0/src/vdbe.c)

**回滚语义与 MySQL/PG 不同：** sequence 修改随当前事务回滚，已回滚的 ROWID 可以再次分配。不要将 AUTOINCREMENT 扩大为“任何曾返回的 ID 永不复用”：手工修改 `sqlite_sequence` 会干预算法；普通 `UPDATE` 修改 ROWID 不更新该历史水位；失败插入也可能留下空洞。[事务与例外](https://www.sqlite.org/autoinc.html)

这一实现依赖重要前提：SQLite 对**同一数据库仅允许一个写事务**；WAL 增加读写并行，仍然只有一个 writer。序列表与业务行一起提交、一起回滚，因而没有另一写事务同时争取相同候选号的问题。[隔离说明](https://www.sqlite.org/isolation.html)、[WAL 并发](https://www.sqlite.org/wal.html#concurrency)

**对 sokv 的推论：** 可以借鉴“SQL 层维护内部序列记录、复用普通 KV 事务”，不必为此增加专用页格式；但 SQLite 自己仍调用 VDBE/B-tree 能力，并非纯 SQL 文本实现。将同事务计数器直接移植到多写的 sokv，会使同表事务在计数器 key 上等待或冲突到事务结束。若保持并发且保存历史上限，可以采用后文的独立短事务预留号段方案；若允许删除后重启复用号码，也可以采用共享 atomic 并按当前最大主键恢复。两者都需要明确与 SQLite 不同的事务或重启语义。

本机补充实验使用 Python `sqlite3`，运行库为 **3.54.0**，数据库为 `:memory:`：

| 操作 | 普通 INTEGER PRIMARY KEY | 加 AUTOINCREMENT |
|---|---|---|
| 插入 1、2，删除 2，再自动插入 | 得到 2 | 得到 3 |
| 接着在事务内插入，再回滚，再自动插入 | 先得到 3，回滚后重用 3 | 先得到 4；sequence 从事务内 4 回到 3，再重用 4 |

两行 `VALUES` 的 `EXPLAIN` 中，普通表的 `NewRowid` 为 P3=0；AUTOINCREMENT 表的业务取号为 P3=7，并出现 `MemMax`，另有内部 sequence 行使用的 `NewRowid`。寄存器编号属于该实验计划，不是稳定接口。这些实验只验证删除、回滚和指令形态，没有测量磁盘持久性、崩溃恢复、多写或性能。

## 不能混同的语义

- **回滚与崩溃不同。** MySQL 与 PostgreSQL 正常事务回滚都不归还已生成号码；但 PostgreSQL 明确说明，含 `nextval/setval` 的事务提交前崩溃，sequence 可能恢复到旧状态，已返回值可能重发。MySQL 也有上述未刷 redo 边界，不能承诺“任何已发 ID 永不复用”。SQLite 则允许重用已回滚事务的号码。[MySQL 回滚/恢复](https://dev.mysql.com/doc/refman/8.4/en/innodb-auto-increment-handling.html)、[PostgreSQL 持久性说明](https://www.postgresql.org/docs/18/functions-sequence.html)、[SQLite 回滚语义](https://www.sqlite.org/autoinc.html)
- **发号顺序不是提交顺序。** 即使 PG `CACHE=1`，T1 先取号后暂停，T2 后取号先提交也成立；这是由取号与事务提交分离得出的推论。自增值不适合充当提交时间线。[nextval 事务语义](https://www.postgresql.org/docs/18/functions-sequence.html)
- **显式高值不同。** MySQL 插入/更新更高 ID 会抬高表计数器；PG 被允许的显式常量跳过默认发号表达式，不会自动抬高隐含 sequence。导入高 ID 后，PG 可能需要另行协调 `setval/RESTART`；这是源码路径推论。identity 本身也不保证唯一，仍需主键/唯一约束。[MySQL 高值处理](https://github.com/mysql/mysql-server/blob/mysql-8.4.0/storage/innobase/handler/ha_innodb.cc)、[PG 重写路径](https://github.com/postgres/postgres/blob/REL_18_0/src/backend/rewrite/rewriteHandler.c)、[identity 约束](https://www.postgresql.org/docs/18/ddl-identity-columns.html)
- **生命周期要单独设计。** MySQL `TRUNCATE` 重置自增；PG identity sequence 与列建立内部依赖，不能随意改 `OWNED BY`。PG `RESTART` 有事务性并阻塞并发取号，区别于不随回滚撤销的 `setval`；源码还在 sequence 存储身份变化时清除旧缓存。[TRUNCATE](https://dev.mysql.com/doc/refman/8.4/en/truncate-table.html)、[依赖及缓存失效](https://github.com/postgres/postgres/blob/REL_18_0/src/backend/commands/sequence.c)、[RESTART](https://www.postgresql.org/docs/18/sql-altersequence.html)

## sokv 的实现评估

评估基于 `main` 的 `a097b69`。以下保留最终选择之前的候选方案，均未作为本轮实现；实际方案见开头“最终实施”。

### 新候选：内存 atomic，按最大可见主键恢复

用户提出用共享原子计数器分配，重启时从 B-tree 最后一条已提交记录恢复。这个方案可行且省去号段预留事务，前提是接受“恢复依据当前仍存在的数据”，不要求记住已删除行和未提交分配的历史号码。尚未实现，以下是代码检查后的约束。

- 共享范围应是同一打开 DB、同一表实例、同一自增列；多个连接池和事务使用同一计数器。不能每个连接各自初始化，也不能在仍有事务使用它时回收并重建。表元数据声明自增属性及表身份；原子值本身留在 SQL 层内存。
- 如果“开启事务记一次数”指只在 `Begin` 加 1，这只能得到一个事务号。一个事务可以插入多行、多张表，应该在插入需要生成的字段时取号，或为已知大小的批次一次原子预留 N 个号码。读事务和没有插入的写事务无需取号。
- 初次分配前完成一次初始化，并与显式高值推进协调。对已经存在的表使用新建只读事务的最新已提交视图，不能从调用者可能很旧的业务快照恢复。随后生成号码和显式高值推进使用 CAS 循环；推进取最大值，不能直接 `Store` 覆盖其他并发分配，且必须在算术运算前检查溢出。正常路径不再新增计数器 KV 写入。
- “最后一条”必须指排序最大的可见主键，而不是最后提交的事务。例如 102 先提交、101 后提交，恢复值仍需为 102。B-tree 的物理末尾也可能是删除标记或不可见版本，必须经过现有 MVCC 可见性判断；主键约束继续处理手动指定值与已经发出号码之间的冲突。[事务可见性](../transactions.go)
- 删除语义是主要取舍：先提交 1000，再删除 1000，重启后如果最大存活 ID 是 999，则下一个可以重新成为 1000；清空表后也可能从 1 开始。仅凭存活行无法区分“历史上插入并删除了 1000”和“从未使用 1000”，因此无法承诺历史 ID 永不复用。同一次计数器生命周期内，删除和普通回滚不主动降低原子值。
- 一棵表 B-tree 仅按主键排序。整数主键的最大值可以从末尾得到；多个自增列的最大值未必在同一行。非主键自增列需要各自的有序索引、扫描或持久计数器。为控制第一版范围，适合先支持整数主键自增，而不承诺任意多个自增字段都能只读一次树尾恢复。[SQL 主键编码](../sql/storage.go)

当前 `Bucket` 只有返回整个区间结果的 `Scan`，没有 `Last/SeekLast`。使用现有 `Scan` 恢复会把区间全部读取并物化，不适合大库。最低限度的 KV 改动是增加通用、按事务视图返回最大普通键的只读能力，例如 `Last` 或带上界的 `SeekLT`；分配器仍在 SQL 层，页格式和恢复协议不变。沿最右路径定位后还需跳过删除和不可见记录；尾部大量墓碑时仍可能访问多页，不能承诺固定一次读取。[Bucket 接口](../buckets.go)、[扫描实现](../blink.go)、[MVCC 扫描](../transactions.go)

初始化可以延迟到首次写入该表，避免打开数据库就触碰所有表，但这会把恢复计数器的读取成本转移到首次写入。初始化、建表后立即插入、删表重建及缓存生命周期需要在 SQL 层协调；在此期间不能先发号后补初始化值。

判断：若目标是避免与现存主键重复，并接受删除后重启可能复用号码，这个方案比持久号段方案更小、更直接。若要求已删除的历史号码也不可重用，则仍须持久保存历史上限。验证要增加乱序提交后重启、删除最大行/清空后重启、尾部墓碑、旧快照触发初始化、多连接首次取号竞争、显式高值与 CAS 并发、溢出及多行插入；不能在未经基准前把“少了内部提交”写成实测吞吐提升。

### 备选：只修改 SQL 层，持久化号段上限

此前按“不希望对 KV 有较大侵入”的约束提出 **SQL 层管理序列、普通 KV 短事务持久化号段**。相较前述 atomic 候选，它保存历史上限并增加内部提交，适用于要求保留这一持久语义的场景。后文扩展 Bucket 元数据的设计保留为比较材料，暂不采用。自增 SQL 属性、schema 编码、发号缓存和 `LastInsertId()` 均在 `sokv/sql` 实现；不新增 KV 接口，也不修改 B-link 页格式、WAL 类型或恢复协议。

已有 SQL 连接持有底层 `*sokv.DB`，可以直接开启内部 KV 事务，不需要再借一个 `database/sql` 连接。SQL 已保留 `\x00sokv.sql/v1/` 命名空间，可以在其中为每个序列保存普通计数器 key。该 key 与用户行和 catalog key 分开，也不放在业务表的子 Bucket 内，避免内部事务与用户事务持有的表级 DDL 保护相互冲突。[连接持有 DB](../sql/driver.go)、[SQL 命名空间](../sql/storage.go)、[Bucket 生命周期保护](../bucket_locking.go)

分配流程：

1. SQL 层按“打开的 DB 对象 + 序列身份”协调缓存，多个连接池/Connector 必须使用同一协调状态；锁按序列划分，不能有一把覆盖所有表取号的全局锁。缓存注册与连接关闭配套，避免长期保留已经不用的 DB。
2. 缓存用完时，先取得该序列的短锁，再开启一个新的内部 KV 事务，通过 `GetForUpdate` 读取计数器、`Put` 提高预留上限并 `Commit`。新事务的快照用于读取最新已提交上限，不能复用业务事务的旧快照。
3. **内部提交成功以后**才发布号段；业务事务从已预留范围中取号，然后正常写行和索引。计数器锁不会跟随业务事务持有到提交。只有封装好的内部取号事务可以处理冲突并重试，不重放用户事务或用户逻辑；提交结果不确定时不得直接交出号段。
4. 业务事务回滚不影响已经提交的预留上限。重新打开丢弃剩余缓存，从持久上限之后继续。因此允许空洞，正常关闭也可以跳过未用完的号段；对已确认提交的预留范围，崩溃后不会重新发出其中的号码，范围限定在同一序列生命周期内。

这个方案的成本要明确：**每次补充号段增加一次独立提交及其持久性等待**，而不是前一方案所说的“预留日志随业务提交一起刷盘”。预留 256 个号码时，普通连续发号大致每 256 个 ID 补充一次；大批量语句可按实际数量申请。256 不是已验证默认值，吞吐及补充时的 p99 需要测量。缓存命中的分配没有新增 KV 写入，普通读取也不获取发号锁。

DDL 和显式 ID 仍须由 SQL 层完整处理：

- schema 保存独立且不复用的序列身份，不能只使用表名或可复用的物理页号。可用另一个内部短事务递增 SQL 的序列编号；该全局编号只在创建序列时使用，不进入日常发号路径。
- 同一事务建表后插入时，内部事务不应尝试读取尚未提交的表 schema；由业务事务传入序列身份，内部事务只操作独立的计数器 key。序列可先独立提交，再由 DDL 提交其引用。建表回滚/崩溃遗留的无引用记录需要 SQL 层安全回收，不能仅因当前 catalog 不可见就删除仍在创建中的序列。
- DML 先取得现有表的共享保护，再申请 ID。删除/重建使用新的序列身份；旧缓存及记录的回收必须与活跃 DDL/事务协调，不能在业务事务中锁住计数器后，又让内部事务申请同一个 key。
- 若保留 MySQL 风格的显式高值推进，推进必须通过同一个协调状态使所有连接的后续分配跳过该值，并在必要时用内部短事务提高持久上限。已交给另一并发语句的号码不能收回，主键冲突仍按原规则处理。缓存并非只实现一个 `atomic.Add` 即可。

结论：这个备选可以做到代码改动集中在 SQL 包，代价是号段补充的额外提交，以及 SQL 层的序列生命周期管理。是否选择它取决于是否需要保存历史上限；若采用，只有基准证明内部提交是主要瓶颈，再评估是否值得新增通用 KV 发号能力。验证除后文列出的恢复和性能项目外，必须增加多 Connector、单连接池下的内部取号、显式高值导致缓存失效、同事务建表后插入及孤立序列回收。

### 备选：扩展 KV 元数据（暂不采用）

以下为最初的引擎内方案。它可以减少额外内部提交，但需要修改 KV 元数据及恢复相关路径，当前不作为实施选择。

### 现有基础与选择

SQL 当前必须提供主键，AST 编译器没有接收 `ColumnOptionAutoIncrement`，`LastInsertId()` 明确返回不支持。已有 PingCAP parser 可以继续使用；工作在 AST 到执行计划、schema 编码和插入执行路径，不需要另写 parser。[SQL 编译](../sql/parser.go)、[插入执行](../sql/execute.go)、[驱动结果](../sql/driver.go)

建议采用 **MySQL 风格的自增列，底层使用每个 Bucket 独立的号段分配器**。先支持正数 `int64` 主键、从 1 开始、步长 1、溢出报错；暂不扩展为完整的 SQL `CREATE SEQUENCE`、任意步长、循环和重置系统。对外可提供一个很小的 Bucket 发号接口供独立的 `sokv/sql` 模块使用，内部封装锁、缓存、日志和恢复。

每棵树已有稳定的元数据页，以及同一打开文件内共享的 `blinkTree` 对象；根分裂不会改变元数据页地址，适合分别存放持久预留上限和内存分配状态。号段缓存挂在实际 Bucket 的树对象上，而不是 SQL 连接、表名或者跨文件的全局计数器。这样同一表的连接共享缓存，不同表没有同一把计数器锁。[树对象与元数据](../blink.go)、[Bucket 树加载及创建](../bucket_trees.go)

### 分配、事务和持久性

1. 在内存维护 `next` 和 `reservedThrough`，用每个 Bucket 的短 mutex 分配单个 ID 或连续号段。取号结束即释放，不持有到用户事务提交；普通 MVCC 读取不获取这把锁。缓存补充仍可能受 WAL 背压影响，不能承诺所有取号都不等待。
2. 缓存不足时提高元数据中的预留上限，先成功追加 redo-only `logSystem`，再发布新号段。已有 WAL 支持系统页操作和按 LSN 恢复，不需要为第一版新增一套序列日志系统。[WAL 类型](../wal.go)、[恢复路径](../engine.go)
3. **默认不为取号额外同步刷盘。** 预留日志必须先于使用它的行日志和提交记录；事务提交刷新 WAL 前缀时一并保证预留上限持久化。计数器更新不加入行版本的 undo，因此普通回滚不归还号码。现有提交和回滚路径可以复用；若公开仅取号、不写行的 Bucket API，也必须让它的 `Commit` 等待对应预留 LSN，不能走当前 `tx.last == 0` 的无日志快捷路径。[事务提交与回滚](../transactions.go)、[WAL 前缀刷新](../wal.go)
4. checkpoint、脏页刷新及 WAL 回收遵守现有 WAL-before-data 约束。重新打开从恢复后的元数据上限之后取号，跳过没有用完的预留区间；不扫描整张表计算 `MAX(id)`。正常关闭后也可先采用这一规则，换取简单、一致的恢复逻辑。[Buffer Pool](../buffer.go)、[checkpoint](../vacuum.go)、[快速重启](../restart.go)

例如上限为 1000，追加预留到 1256 的日志后，T1 取得 1001、T2 取得 1002；T2 可以先提交，T1 可以回滚。只要该预留日志已经落盘，重启就从 1257 继续。如果日志尚未落盘就崩溃，未提交的号码可能重新分配；**已成功持久提交的行不应因此发生自增碰撞**。这与前述数据库的提交前持久性边界一致。256 只是例子，实际缓存大小要通过基准确定。

如果将来要求“返回给调用者、尚未提交的 ID 在崩溃后也绝不重发”，需要在发布每个新号段前强制 WAL 落盘。这是更强且有额外延迟的契约，建议作为独立需求评估；仍不能跨 `DROP` 后重建、显式重置等生命周期变化承诺永不重复。

不能把计数器简单写成用户事务里反复 `GetForUpdate/Put` 的一个普通 key：同表事务会争抢该 key 到提交，重新把同表写入串行化。计数器要独立于行 MVCC，但行数据、主键约束和索引仍走原来的事务机制。

### SQL 行为与必须处理的边界

- 支持 `INTEGER PRIMARY KEY AUTO_INCREMENT`。建议省略该列、`NULL`、`DEFAULT` 触发生成；若采用 MySQL 风格，也明确规定 `0` 触发生成。这些是拟定语义，不能仅靠 parser 接受关键字就算完成。
- 显式插入或更新更高的主键时推进后续起点，不因事务回滚倒退；推进与取号使用同一协调机制。显式值落在已经发给另一事务的区间内时，仍由主键约束解决冲突，不能追溯收回已发号码。
- 纯自动 ID 的多行 `VALUES` 已知数量，可一次取连续范围；`LastInsertId()` 返回本次语句的第一个生成值，`RowsAffected()` 独立保存。显式与自动 ID 混合批次要规定逐行分配行为，不能承诺每一行的 ID 都是 `firstID + rowIndex`。这也是以后 ORM 批量回填需要单独验证的部分。
- 当前元数据 payload 严格为 8 字节根地址，`setRoot()` 会重写整个 payload。扩展计数器必须同时修改元数据版本/解码和根更新，确保分裂不覆盖计数器；旧文件读取及旧程序拒绝新格式的策略要明确。SQL schema 也需要增加版本化的自增属性；行内 ID 仍是原有整数，不必因此改变行编码。[元数据校验](../bucket_trees.go)、[根更新](../blink.go)、[SQL 编码](../sql/codec.go)
- 复用 Bucket 的共享生命周期保护，与 `DROP` 等排他 DDL 协调；不能重新在每次 DML 上写锁 catalog。要覆盖同一事务 `CREATE TABLE` 后立即插入、建表回滚、删除再建和元数据页重用。树对象回收时丢弃旧缓存，避免新表继承旧对象状态。[Bucket 保护](../bucket_locking.go)、[SQL 表加载](../sql/storage.go)、[回收](../vacuum.go)

### 工作量和验证

这是**中等规模、可复用现有引擎能力**的改动。语法、schema 属性、插入补值和驱动返回值较直接；工作重点是元数据与根分裂的一致更新、日志顺序、DDL 生命周期和错误恢复。无需改成单写，也无需重做 ARIES 或 Buffer Pool。

实现后至少验证：并发取号唯一性、同事务读到新 ID、回滚留空洞、显式高值与自动生成交错、多行结果、整数溢出、根分裂、建表回滚/重建，以及在预留日志追加/落盘、行提交、checkpoint/WAL 回收等位置中断并重启。故障测试要同时断言行数据和计数器状态，不能只检查序列是否递增。

性能对比以显式主键为基线，测自动提交和批量事务、单表和多表、1/8/32 个写线程；比较吞吐、p99、WAL 字节和同步次数，并保留并发读取负载。号段大小可先测 1/64/256/1024。只有实际结果才能确定默认值和写入开销，当前不承诺性能收益。
