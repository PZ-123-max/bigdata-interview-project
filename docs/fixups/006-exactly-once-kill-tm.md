# 006 杀掉 TaskManager 之后 —— exactly-once 的验证难点不在实现，在测量

| 项 | 内容 |
|---|---|
| 发现时间 | 2026-12-01 |
| 影响范围 | 端到端语义保证；这条错了，下游所有对账数字都不可信 |
| 严重级别 | P0 正确性（但**错的是我的验证方法，不是管道**） |
| 排查耗时 | 约 4 小时（其中 2 小时在修测量方法） |
| 一句话根因 | Kafka sink 的 exactly-once 走事务，被回滚的记录仍占 offset，用 `kafka-get-offsets` 计数会把正确实现判成错的 |

---

## 1. 我想验证什么

前面 001~005 全是「数据不对」的坑，都靠对账抓出来的。
但有一类问题对账抓不到：**管道中断之后还行不行。**

正常跑完全量、13 项逐项相等，只能证明「一切顺利时结果对」。
真出故障（机器挂、网络断、作业重启）会不会丢数据、会不会重复写，得专门制造故障去测。

所以这个实验的设计是：

1. 往 Kafka 灌 800 万条（够长，保证人手/脚本来得及在半路动手）
2. 起一个流作业，`checkpoint.interval = 10s`
3. 消费到一半时**直接 `docker kill` 掉 TaskManager**（不是优雅停止，是 SIGKILL）
4. 等 Flink 自己重启 TM、从 checkpoint 恢复、把剩下的消费完
5. 数 sink 端到底写了多少条，和输入比对

预期：
- `EXACTLY_ONCE` → 输出 == 输入
- `AT_LEAST_ONCE` → 输出 > 输入

**先写下预期再跑**，这是 005 那课教的 —— 不然跑出什么数字都会觉得「嗯，大概就是这样」。

---

## 2. 实验设计上的两个意外发现

### 2.1 Paimon sink 根本不允许你降级

第一版对照实验想得很简单：同一份 SQL，把 `execution.checkpointing.mode` 从 `EXACTLY_ONCE` 改成 `AT_LEAST_ONCE` 就完事了。

结果 Flink 直接拒绝提交：

```text
java.lang.IllegalArgumentException: Paimon sink currently only supports
EXACTLY_ONCE checkpoint mode. Please set execution.checkpointing.mode
to exactly-once
```

**这不是 bug，是设计。** Paimon 用「不允许配置」换来了「只要作业跑起来就一定有 exactly-once 保证」。
对比 Kafka sink（两种模式都支持），这是两种完全不同的产品哲学：

| | Paimon sink | Kafka sink |
|---|---|---|
| 语义可降级 | ❌ 不允许 | ✅ 可配 |
| 代价 | 灵活性 | 正确性靠配置 |

所以对照实验只能换 sink。**这个「撞墙」本身比实验结论更有价值** ——
面试时讲「Paimon 在 API 层就拒绝语义降级」，比讲「我跑了个对比」更像真的用过。

### 2.2 800 万条才够时间动手

第一个版本用 200,600 条（全量订单），结果 **45 秒就消费完了**，
脚本还没来得及判断进度、作业就 FINISHED 了。

灌到 800 万条（10 × 200,600 + 补足）后，全程约 75 秒，才留出「在 50% 时动手」的窗口。
这个数字本身也是个可讲的点：**这台 32 核机器上，3 分区 Kafka → Flink → Paimon 的吞吐约 10 万条/秒**。

---

## 3. 结果

三个组，同一份输入 8,024,647 条，同一时刻、同一比例（约 50%）kill TM。

| 组 | sink | checkpoint 模式 | 输入 | 可见输出 | 差值 | 恢复耗时 |
|---|---|---|---|---|---|---|
| A | Paimon append | EXACTLY_ONCE | 8,024,647 | **8,024,647** | **0** | 13.8 s |
| B | Kafka topic | EXACTLY_ONCE | 8,024,647 | **8,024,647** | **0** | 13.9 s |
| C | Kafka topic | AT_LEAST_ONCE | 8,024,647 | **9,835,334** | **+1,810,687（+22.56%）** | 14.0 s |

三组都在 kill 后 **约 14 秒** 恢复 RUNNING，总耗时 72~76 秒。

组 A 的验证不只是数行数，还验了内容：

```sql
SELECT COUNT(*), COUNT(DISTINCT order_id), MIN(msg_seq), MAX(msg_seq)
FROM eo_stream_out;
-- 8,024,647 / 8,024,647 / 0 / 9,999,999
```

`COUNT(*) == COUNT(DISTINCT order_id)` → append 表没有任何一行重复。

### 3.1 那个 +22.56% 是怎么来的

AT_LEAST_ONCE 组多了 181 万条。这不是「随便多写了一点」，而是有明确机制的：

`at-least-once` 下 sink **不参与两阶段提交**。作业从 checkpoint 恢复时，source 从上一个
checkpoint 记录的 offset 重放，而 sink 端在 checkpoint 之后、kill 之前已经写出去的那批数据**没有回滚能力**，
于是「写了两遍」。

组 C 里还有个可以解释但容易误判的观察：

```text
[3] kill 前  输出 topic 当前 = 6,501,984 条
             输入已消费     = 5,326,393 条   ← 差 117 万
```

这个差**不是重复**。`lag()` 读的是 consumer group 的 **已提交 offset**，而 offset 只在 checkpoint 时提交；
sink 是实时写的。所以「已写出 650 万 / 已提交 offset 532 万」之间的 117 万，是
**checkpoint 间隔（10s）内在途的数据**，10s × 约 11 万条/秒 ≈ 110 万，对得上。

> 教训：同一个「差 117 万」，如果理解成「已经在重复了」，就会得出完全错误的结论。
> 判断重复只能看最终 sink 条数，不能看中间过程的两个不同口径的数字相减。

---

## 4. 走错的路：两个把正确实现判成错的测量 bug

这是这篇复盘真正想记的部分。**实验本身 40 分钟就跑完了，剩下 2 小时都在怀疑「是不是我的数法不对」。**

### 4.1 弯路一：用 log-end-offset 数，多出 14.7%

第一次跑 B 组（Kafka sink + EXACTLY_ONCE），得出：

```text
输入消息数 = 8,024,647
输出消息数 = 9,206,485
差值       = +1,181,838  (+14.7276%)
=> 重复 1,181,838 条
```

第一反应是「exactly-once 没生效」。
差点就去查 Flink 的 two-phase-commit 配置了。

**真相**：`kafka-get-offsets.sh` 返回的是 **log-end-offset**。
exactly-once 的 Kafka sink 走事务，被 `abort` 掉的那批记录**仍然写在日志里占着 offset**，
只是带了个 abort marker，对 `isolation.level=read_committed` 的消费者不可见。
所以 log-end-offset 天然等于「成功提交的 + 被回滚的」。

改对了以后同一组变成：

```text
log-end-offset（含已回滚事务） = 9,467,384
read_committed 实际可见        = 8,024,647
差 1,442,737 条是回滚事务
差值 = +0  => 不重不漏
```

**144 万条被回滚的记录**，就是「exactly-once 真的在工作」的直接证据 ——
它们写进去了，又被撤销了。用 log-end 数，恰好把这个证据当成了罪证。

### 4.2 弯路二：`kafka-console-consumer.sh | wc -l` 数不完

知道要用 `read_committed` 之后，第一版实现是：

```bash
kafka-console-consumer.sh --isolation-level read_committed ... | wc -l
```

跑 AT_LEAST_ONCE 组时直接超时：

```text
subprocess.TimeoutExpired: Command '[... kafka-console-consumer.sh ... | wc -l]'
timed out after 720 seconds
```

原因很朴素：`console-consumer` 会把**每条消息反序列化并打印到 stdout**。
800 万条 JSON 打到管道里，720 秒都不够。加了 `--property print.value=false` 也没用（3.x 仍会解析）。

换成 `kafka-consumer-perf-test.sh`（纯吞吐工具，只 fetch 计数、不解析消息体）：

```text
data.consumed.in.nMsg = 10,168,278
fetch.time.ms = 2,709          ← 1000 万条 2.7 秒
```

**同一个数字，一个工具 720 秒数不完，另一个 3 秒。**
选工具这件事本身就值半小时。

### 4.3 弯路三：`lag=0` 是假信号，kill 早了

第一版驱动脚本这样判断进度：

```python
if L <= target:      # target = 总数 * 0.5
    break            # 到 50% 了，可以 kill
```

第一次跑，脚本报告「到达 50%」，实际只消费了 **1,077,844 条（13%）**。

原因：consumer group 还没注册成功时，`kafka-consumer-groups.sh --describe` 输出里一行数据都没有，
累加结果为 0，被当成「lag=0，已经消费完 / 肯定超过阈值了」。

修法是显式判断 group 是否真的存在：

```python
def group_ready() -> bool:
    """group 还没建时 lag() 返回 0，会被误判成「已消费完」。"""
    for line in describe_output.splitlines():
        f = line.split()
        if len(f) >= 6 and f[0] == GROUP_IN and f[1] == TOPIC_IN:
            return True
    return False
```

> 这是所有监控里的通病：**「没有数据」和「数据是 0」在代码里长得一模一样。**
> 任何基于「差值为 0」的判断，都要先问一句：这个 0 是真的 0，还是没采到？

### 4.4 弯路四：RESTARTING 的僵尸作业污染下一轮

AT_LEAST_ONCE 组第一次跑出 +26.71%，但 `kill 之前` 输出就已经比输入多了 26% —— 逻辑上不可能。

查 `jobs/overview` 发现有两个更早的作业卡在 `RESTARTING`：

```text
1b54e44fcadebf8b22800198a65e9439 [RESTARTING] insert-into_...eo_dst
646fed5ce61e23a20ca6b274b19ed122 [RUNNING]    insert-into_...eo_dst
```

它们来自上一轮「事务超时配错」的失败尝试（见 5.1），既不是 RUNNING 也不是终止态，
被清场逻辑（只 cancel `state == "RUNNING"`）漏掉了，于是继续往同名 topic 写。

修法：**cancel 所有非终止态作业**，并断言清场后确实没有残留：

```python
TERMINAL = {"FINISHED", "CANCELED", "FAILED"}
stale = [j for j in jobs() if j.get("state") not in TERMINAL]
for j in stale:
    cancel(j["jid"])
# 清完必须验证，不能假设
if [j for j in jobs() if j.get("state") not in TERMINAL]:
    print("[FATAL] 还有作业没停掉，实验会被污染"); return 1
```

修完重跑：+22.56%，稳定复现。

---

## 5. 顺带撞到的配置坑

### 5.1 Kafka sink 的 transaction timeout 默认值比 broker 上限大 4 倍

启用 `sink.delivery-guarantee = exactly-once` 后，作业永远起不来，卡在 RESTARTING：

```text
org.apache.flink.kafka.shaded.org.apache.kafka.common.KafkaException:
Unexpected error in InitProducerIdResponse; The transaction timeout is larger
than the maximum value allowed by the broker (as configured by
transaction.max.timeout.ms).
    at TransactionManager$InitProducerIdHandler.handleResponse(TransactionManager.java:1303)
    at Sender.maybeSendAndPollTransactionalRequest(Sender.java:426)
```

| 参数 | 默认值 |
|---|---|
| Flink Kafka sink `transaction.timeout.ms` | **3,600,000（1 小时）** |
| Kafka broker `transaction.max.timeout.ms` | **900,000（15 分钟）** |

默认值直接撞车。必须显式压下来：

```sql
'properties.transaction.timeout.ms' = '900000'
```

而且这个坑**只在 exactly-once 模式出现** —— at-least-once 不用事务，所以跑对照组时反而不会撞。
这也是为什么必须先跑 A/B 组：撞墙的地方全在「更严格的那一侧」。

### 5.2 `sink.transactional-id-prefix` 是必填项

```text
org.apache.flink.table.api.ValidationException:
sink.transactional-id-prefix must be specified when using DeliveryGuarantee.EXACTLY_ONCE.
```

事务 id 前缀决定了「作业重启后怎么认领自己上次未完成的事务」。
不填等于告诉 Kafka「我不知道我是谁」，无法 abort 上一次的悬挂事务。

### 5.3 作业状态判断不能只认 RUNNING

```python
# 错：作业刚提交是 INITIALIZING，配错时是 RESTARTING
def find_job(frag, state="RUNNING"): ...

# 对：接受所有非终止态
def find_job(frag, states=None):
    ...
```

这个错误让脚本报「作业没起来」，而实际作业已经提交了 —— 白白多查了半小时。

---

## 6. 为什么「测量」比「实现」更难

这一节是这篇复盘的核心结论。

exactly-once 的实现，我只做了一件事：把 `execution.checkpointing.mode` 设成 `EXACTLY_ONCE`，
把 `sink.delivery-guarantee` 设成 `exactly-once`，配上事务 id 前缀和超时。**十几行 SQL。**

但验证它花了 2 小时，走了 4 条弯路。核心矛盾在于：

> **exactly-once 的效果是「某些数据不该存在」，而你手上所有的默认工具都在数「存在的数据」。**

| 你想验证的 | 默认工具给你的 | 差异 |
|---|---|---|
| 没有重复 | log-end-offset | 含已回滚事务 → 虚高 |
| 没有丢失 | 已提交 offset | 落后于实际写出 → 虚低 |
| 恢复后正确 | 作业状态 RUNNING | RUNNING 不代表数据对了 |

三行全是「指标语义 ≠ 业务语义」。
**所以 exactly-once 类的问题，验证方案必须先设计、再实现** —— 这和普通 bug「跑一遍看结果对不对」完全不是一回事。

一条可复用的判断标准：

> 如果一个验证方案的结论是「数字相等」，那它必须能回答：
> **这个数字是在哪个语义层面采的？换一种采法会不会变？**
> 两种采法结果不同时，哪个才是业务关心的那个？

---

## 7. 方案对比：如果你要在生产里验证这件事

| 方案 | 做法 | 优点 | 缺点 | 适用 |
|---|---|---|---|---|
| A 数 sink 条数（本次） | `read_committed` 消费一遍计数 | 直接、无副作用 | 800 万条要 3s~12min，取决于工具；大数据量不可行 | 实验环境、抽样验证 |
| B 主键表自证 | sink 写成主键表，查 `COUNT(*) == COUNT(DISTINCT pk)` | 不用消费，一条 SQL | 只能验证「没重复」，验证不了「没丢」 | 有主键的场景（**组 A 用的就是这个思路**） |
| C 端到端校验和 | 输入输出各算 `SUM(hash)` 对比 | 能同时验丢失+重复 | 需要确定性 hash，有计算成本 | 生产巡检 |
| D 对账表 | 每批写「应有条数」，跑完比对 | 可增量、成本低 | 需要额外的对账管道 | ✅ 生产推荐 |
| E 混沌测试 | 定期在预发环境随机 kill | 能发现未知问题 | 成本高、噪音大 | 季度演练 |

本次选 A+B 组合：组 A 用 Paimon 主键表的 `COUNT(*)==COUNT(DISTINCT)` 自证，
组 B/C 用 `read_committed` 计数对照 —— 两种独立方法都指向同一结论，才敢写进文档。

---

## 8. 修复与验证

| 检查项 | 修复前 | 修复后 |
|---|---|---|
| B 组输出条数（log-end） | 9,206,485（假重复 1,181,838） | 9,467,384（含 1,442,737 回滚） |
| B 组输出条数（read_committed） | 未测 | **8,024,647** ✅ == 输入 |
| C 组输出条数 | 数不出来（超时） | **9,835,334**，+22.56% |
| A 组 Paimon 行数 | 8,024,647 ✅ | 8,024,647 ✅ |
| A 组 `COUNT(DISTINCT order_id)` | 8,024,647 ✅ | 8,024,647 ✅ |
| 作业恢复耗时 | 未记录 | 13.8 / 13.9 / 14.0 s（三组一致） |
| checkpoint restored 标记 | — | `restored = 1`（确实从快照恢复，不是冷启） |

---

## 9. 沉淀：两条应该自动化的断言

### 9.1 exactly-once 验证脚本必须用 read_committed

已经写进 `scripts/006b_control_kafka_sink.py` 的 `count_committed()`，函数注释里写清了三个坑。
下次任何人改这个脚本，注释会拦住他。

### 9.2 任何「差值为 0」的判断，先断言数据源非空

这条是给所有监控/对账脚本的：

```python
# 反例：group 没注册时 lag=0，被当成「消费完了」
if lag() == 0: ...

# 正例：先证明我没有在自我欺骗
if not group_ready():
    raise RuntimeError("consumer group 未注册，lag 不可信")
if lag() == 0: ...
```

---

## 10. 最一般的教训

> **验证「不会重复」比实现「不重复」难一个数量级，因为默认的度量工具都在数「存在的东西」，而你要证明的是「某些东西不存在」。**

以及一个更朴素的：

> **第一次跑出来的数字如果「正好印证了你的担心」，先怀疑测量方法。**
> 我最开始的假结论（+14.7%）恰好符合「我以为 exactly-once 很难做对」的心理预期，
> 所以没有第一时间怀疑工具 —— 这是确认偏误最典型的发作方式。

---

## 11. 面试预演（4 分钟）

**问：你验证过 exactly-once 吗？**

> 验证过，而且我是先做了一次失败的验证。
>
> 我的管道是 Kafka → Flink → Paimon，800 万条数据，checkpoint 10 秒一次。
> 我在消费到一半的时候直接 `docker kill` 掉 TaskManager，不是优雅停，是 SIGKILL，
> 然后等 Flink 自己重启、从 checkpoint 恢复、把数据跑完。
>
> 三组结果：Paimon sink 用 exactly-once，输出 8,024,647 条等于输入，一条不多一条不少，
> `COUNT(*) == COUNT(DISTINCT order_id)` 也成立；
> Kafka sink 用 exactly-once，同样 8,024,647；
> 换成 at-least-once 之后，输出 9,835,334，多了 181 万，22.56%。
>
> **但第一次跑的时候我得到的是「多了 14.7%」，差点以为 exactly-once 没生效。**
> 原因是我用 `kafka-get-offsets` 数输出 —— 那个返回的是 log-end-offset，
> 而 exactly-once 的 Kafka sink 走事务，被 abort 掉的记录仍然占 offset，只是对 read_committed 的读者不可见。
> 换用 `--isolation-level read_committed` 重新数，同一组就变成了精确相等；
> 而且那 144 万条「对不上」的记录，恰好就是被回滚掉的事务，是 exactly-once 在工作 的证据。
>
> 所以我的结论是：exactly-once 的难点不在实现，在测量。
> 实现只是几个配置项，验证要先把「哪个指标代表什么语义」想清楚，
> 否则会用错的指标把正确的实现判成错的。

**追问 1：为什么 Paimon 那组没有 at-least-once 对照？**
> 因为 Paimon 在 API 层就不允许。设成 AT_LEAST_ONCE 会直接抛
> `IllegalArgumentException: Paimon sink currently only supports EXACTLY_ONCE checkpoint mode`。
> 它用「不许配置」换「跑起来就一定对」。所以对照实验我换成了 Kafka sink —— 它两种模式都支持。

**追问 2：恢复花了多久？**
> 三组都是 13.8~14.0 秒，从 checkpoint 恢复（`restored=1`）。
> 这个时间基本是「重新申请 slot + 加载状态 + 追平 Kafka lag」的总和。
> 追平 lag 这块和吞吐直接相关，这台机器上大约 10 万条/秒，所以恢复后 30 秒内就追完了。

**追问 3：如果数据量是 10 亿条，你还能这么验吗？**
> 不能。数一遍不现实。生产上应该用「对账表 + 校验和」：
> 每批数据在 source 侧记一条「应有条数/应有金额」，sink 侧记「实际写入条数/金额」，跑完比对，
> 差异非零就告警。我这个项目里其实已经有这套的雏形 ——
> 就是 `_ground_truth.json` 加 13 项对账，只是它在批处理侧，不是流式侧的实时对账。

**追问 4：at-least-once 多写了 22%，那下游怎么处理？**
> 两种做法。一是下游有幂等能力（主键表、去重键），多写的会被合并掉 —— 这就是组 A 的 Paimon 主键表干的事；
> 二是下游做去重，但去重本身又有窗口和状态成本。
> 所以 at-least-once 不是「差一点的方案」，它是「正确性责任转移给下游」的方案，选它要先确认下游接得住。
