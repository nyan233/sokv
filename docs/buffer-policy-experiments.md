# 历史实验说明（已收敛为两项策略）

以下保留上轮五策略实验的设计和取舍，不代表当前 API。当前实现见 [Buffer Pool 说明](buffer-policy-implementation.md)。

# Buffer Pool 老化与扫描策略实现

本轮在 `codex/lfu-buffer-pool` 落地三条论文候选，保留原 LFU 和 CLOCK 对照。原始依据见[论文调研](buffer-aging-scan-paper-review.md)，实测与复现见[本轮报告](../benchmarks/buffer-aging/README.md)。默认仍为 CLOCK，但命中 pin/unpin 使用已经验证的原子生命周期协议；不把扫描负载的改善当作全负载收益。

## 使用

```go
instance, err := sokv.NewInstance(sokv.InstanceConfig{
    BufferPoolPages: 16384,
    BufferPoolPolicy: sokv.BufferS3FIFO,
})
if err != nil { return err }
defer instance.Close()
db, err := instance.Open(sokv.Config{RootDir: "data", Name: "example"})
```

`BufferPoolPolicy` 在实例创建时确定；同一实例所有文件共用该策略，运行中不切换。空值等价于 `BufferCLOCK`。可选值为 `BufferCLOCK`、`BufferLFU`、`BufferAgedLFU`、`BufferS3FIFO`、`BufferSRS3FIFO`，未知值返回错误。后三者及原 LFU 保留为可复现实验选项，按业务 trace 选择。

## 共同边界

- 所有策略使用同一 `resident` 目录、原子 pin、共享页预算、文件 cap、cleaner 与 WAL-before-data 协议，不改变数据格式或事务语义。
- immutable view 命中不拿管理锁；原始缓冲必须 pin。淘汰以 `pins: 0 → -1` CAS 排除新 pin，再检查 dirty；只有仍然干净才摘除目录并永久退休。检查失败则恢复为 0、保留原 frame 和字节，防止“检查后 writer pin→写脏→unpin”的 ABA 窗口。旧 view 不引用被复用的原始字节。
- 只有干净且未 pin 的页才能复用。繁忙页暂时离开候选索引，最后 unpin 或 cleaner 完成后重新进入，保留原有释放序号与通知握手。
- FIFO 与 LFU 的全局、文件索引引用同一 frame。文件达到自身 cap 时从本文件候选选择，否则允许跨文件回收；不增加另一份页数据缓存。
- 分数和访问时间仅影响保留优先级，不承担生命周期或持久性保证。并发 hit 可以改变近似淘汰顺序。

## Aged LFU

借鉴 [TinyLFU §§3.3、3.6](https://arxiv.org/pdf/1512.00727) 的频次遗忘，但没有实现 Doorkeeper、sketch 或完整 W-TinyLFU admission，名字因此为 aged LFU。

每次访问推进实例请求计数，默认每 `8 × 实例页容量` 次访问进入下一 epoch。需要淘汰时执行驻留页衰减；每次管理锁临界区最多处理 32 个 frame，未完成则释放锁重试。每跨一 epoch 将频次减半，多次衰减合并为移位，最高频次 63 最多六次衰减归零。全部驻留页都会被处理，包括不再访问、仍位于高频桶的页。

衰减通过 CAS 与 hit 协调，并同步修正全局和文件索引。注册表删除使用末尾交换时会回退 sweep cursor，避免漏掉被交换到已扫描位置的旧页。新载入 frame 记录当前 epoch，避免被旧的一轮重复衰减。

这是缺页驱动的批量近似衰减：一轮内不同 frame 的衰减时刻不同，近期 hit 也可能在维护到来时被衰减。单批有界，完整一轮仍为 O(驻留页数)；访问计数引入额外的共享原子操作。

## S3-FIFO

依据 [SOSP 2023 论文 §4、Algorithm 1](https://jasony.me/publication/sosp23-s3fifo.pdf)：

1. 新页进入 probation FIFO，频次从 0 开始；命中只将频次加至上限 3，不移动队列。
2. 有历史 ghost 命中的读入页直接进入 protected FIFO。
3. probation 页达到两次命中后，在淘汰路径晋升 protected；否则被淘汰，身份进入 ghost。
4. protected 候选有分则减一并重新排队，无分才淘汰。这是替换压力驱动的遗忘，不是时间触发的周期清零。

probation 的初始目标为容量的 10%，作为选择淘汰队列的阈值；不是额外预留的一份容量。两队列共用全部页预算。ghost 是一个容量约为总页数 90% 的环与查找表，仅保存文件身份、pageID 和历史时间，不保存页数据或旧 frame。物理页号以 `create` 重用时丢弃旧 ghost，文件关闭时清理其历史。

页缓存适配与对象缓存论文有差异：队列只包含当前合格候选，脏页、pin 页的队列类别另外保存，恢复后重新排队；两类页仍计入真实容量。每次选择最多检查 32 个候选，随后释放管理锁重试。为避免持续命中让所有 protected 页反复获得分数，累计重排超过四倍驻留页数时允许回收一个干净、未 pin 的候选，保留分配进展。

## SR-S3-FIFO 工程版本

依据 [SR-Gadgets v1 §§6.1–6.3](https://arxiv.org/html/2609.30468v1)，增加首次淘汰前的 probation bypass，以及 ghost 创建、ghost 命中晋升两处 RecencyGuard。记录实例虚拟请求序号；last-access 使用单调 CAS 发布，避免并发写回较旧时间。

guard 的门槛来自 protected 下一候选的最近访问时间。优先选择最靠近淘汰端的零分、干净且未 pin 的页；如果没有零分页，使用最靠近淘汰端的最低频页，模拟无新命中时经过完整 FIFO 轮次后的下一候选。队列版本、候选分数改变或候选繁忙时重新搜索。文件受自身 cap 约束的淘汰使用本文件门槛；读入晋升采用共享池门槛。

这是对数据库可回收状态及双重预算的明确适配，不能等同于论文所有性质均已复现。watermark 搜索最坏扫描 protected 队列，尚未分批；只有 SR 版本承担此开销。每次命中还会更新共享请求计数和页时间，必须把吞吐成本与缺页收益一起比较。

未实现 PG 式扫描 ring 或修改 SQL 扫描提示，避免同时改变多个实验变量。CLOCK-Pro 也保留为论文候选，本轮没有实现。

## 验证入口

- `buffer_policy_test.go`：未触碰高频页老化、ghost 晋升和身份隔离、RecencyGuard、随机容量与候选成员关系、并发提交与重开。
- `buffer_lfu_test.go`：各策略并发 pin/淘汰时直接解码原始缓冲，验证退休协议；候选释放与容量等待者通知。
- `buffer_policy_crash_test.go`：各策略在超过缓存容量的脏页压力下强制 STEAL、checkpoint 后进程退出，验证已提交值恢复及未提交更新/插入撤销。
- `buffer_policy_trace_test.go`：相同 SHA-256 的确定性页序列通过实际策略代码重放，独立观察缺页与切换初期恢复。
- `buffer_policy_fixed_benchmark_test.go`、`sql/buffer_policy_benchmark_test.go`：固定各 worker 工作量、种子和阶段；真实异步 I/O、KV 事务及 SQL 查询对照。
