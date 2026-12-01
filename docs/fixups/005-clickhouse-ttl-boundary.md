# 005 ClickHouse 的 TTL 吃掉了一整天数据，不报错 —— 而且我修了一次没修对

**类型**：正确性（静默丢数）· **发现**：2026-11-30 · **复发**：2026-12-01 · **总耗时**：约 1.5 小时，两次

> **这篇复盘分两幕，第二幕比第一幕值钱。**
>
> **第一幕（11-30）**：`TTL dt + INTERVAL 90 DAY` 里的 `dt` 是 `Date`，Date 做 TTL 按**当天 00:00:00** 求值。
> 灌 196,046 行进去，出来只有 192,691，少的那 3,355 行正好是 `dt=2026-09-01`。
> 我改成 `toIntervalDay(91)`，留一天缓冲，13 项对账全对，以为修完了。
>
> **第二幕（12-01，隔了一夜）**：一开电脑，**09-01 又被吃了**，一模一样 3,355 行。
> 因为 `toDate('2026-09-01') + 91 day` 正好等于 `2026-12-01 00:00`，而那天就是 12-01。
>
> **真正的根因不是 off-by-one，是「固定历史窗口的数据 + 相对 now() 的 TTL」这个组合本身错。**
> 加多少天都只是把问题推迟 N×24 小时。

---

# 第一幕：Date 的 TTL 按零点求值

## 1.1 现象

把 DWD 的 parquet 灌进 ClickHouse（`ads.dwd_orders`，MergeTree，`PARTITION BY toYYYYMM(dt)`）：

```powershell
docker cp datagen\out\dwd_orders_for_ch.parquet lake-clickhouse:/tmp/x.parquet
docker exec lake-clickhouse sh -c "cat /tmp/x.parquet | clickhouse-client --query 'INSERT INTO ads.dwd_orders FORMAT Parquet'"
```

`INSERT` 返回干净的成功，**没有任何 warning、没有任何 error**。然后对账：

```sql
SELECT count() FROM ads.dwd_orders;              -- 192,691        ← 期望 196,046
SELECT sum(amount) FROM ads.dwd_orders;          -- 45,550,027.79  ← 期望 45,550,615.01
```

少了 **3,355 行**，而金额差了 **587.22**，方向不一致 —— 说明不是"整体丢一段"，而是"某一天整个没了，别的都在"。

```sql
SELECT min(dt), max(dt), uniqExact(dt) FROM ads.dwd_orders;
-- 2026-09-02 | 2026-10-31 | 60        ← 期望 dt 从 09-01 开始、共 61 天
```

**09-01 这一天整整天没了。**

## 1.2 排查过程（含两条弯路）

### 弯路 1：以为 parquet 里就没有 09-01

第一反应是上游数据问题。用 pandas 数：

```python
df = pd.read_parquet("datagen/out/dwd_orders_for_ch.parquet")
print(len(df), df["dt"].min(), df["dt"].max(), df["dt"].nunique())
# 196046  2026-09-01  2026-10-31  61      ← parquet 完全正确
```

parquet 里 09-01 有 3,355 行。**问题在 ClickHouse 侧，不是数据。**

### 弯路 2：以为是分区没建 / 写失败

查 `system.parts`：

```sql
SELECT partition, rows FROM system.parts
WHERE database='ads' AND table='dwd_orders' AND active
ORDER BY partition;
-- 202609 | 56299     ← 09 月分区只有 56,299 行（本应 59,654）
-- 202610 | 136392
```

`202609` 分区**存在**，但行数少了。那 3,355 行是被**删掉**的，不是没写进去。
分区级删除只有两种可能：**TTL merge** 或后台 merge 策略 —— 指向生命周期管理，不是写入路径。

### 正确的路：把 TTL 表达式单独跑一遍

```sql
SELECT
  toDate('2026-09-01') + INTERVAL 90 DAY    AS exp_0901,
  toDate('2026-09-02') + INTERVAL 90 DAY    AS exp_0902,
  now()                                     AS now_;
```

输出：

```
exp_0901            | exp_0902            | now_
2026-11-30 00:00:00 | 2026-12-01 00:00:00 | 2026-11-30 22:4x:xx
```

**`exp_0901 = 2026-11-30 00:00:00 < now()` 成立** → 09-01 判过期、删。
`exp_0902 = 2026-12-01 00:00:00 > now()` → 09-02 还活着。

一天不差，正好卡在这一天。

## 1.3 根因

> **`Date` 类型做 TTL 时，"满 N 天"的时刻是「日期 + 间隔」的 00:00:00，不是当天的 23:59:59。**

ClickHouse 的 `TTL <expr>` 语义是「`expr` 早于 `now()` 就过期」。写 `dt + INTERVAL 90 DAY` 时：

- `dt` 是 `Date`（只有年月日，没有时分秒）
- `Date + INTERVAL 90 DAY` 结果提升成 `DateTime`，但**时分秒取 00:00:00**（源值没有时间部分）
- 于是"满 90 天"被定义成第 90 天的**零点**，不是那天的结束

后果：数据实际只活了 **89 天整**，第 90 天那批在当天凌晨被 merge 掉。

这个过程**完全静默**：TTL 删除发生在后台 merge，不产生 query 级错误，`INSERT` 照样返回成功。**只有对账能抓到。**

**为什么是 09-01**：这份数据 `dt` 范围 2026-09-01 ~ 10-31，实验当天 11-30。09-01 正好是"差 90 天"那一天。晚一天做实验，被吃的就是 09-02。

## 1.4 第一幕的"修复"

改成 `TTL dt + toIntervalDay(91)`，重灌，13 项对账全对。**然后我以为完事了。**

---

# 第二幕：隔一夜它又犯了

## 2.1 现象

2026-12-01 早上跑回归：

```sql
SELECT count(), uniqExact(dt), min(dt) FROM ads.dwd_orders;
-- 192691 | 60 | 2026-09-02      ← 昨天验过是 196046 / 61 / 2026-09-01
```

**一模一样少 3,355 行，一模一样 09-01 整天没了。**

## 2.2 根因：不是 off-by-one，是组合错了

```sql
SELECT
  toDate('2026-09-01') + toIntervalDay(91)  AS exp,
  toTypeName(toDate('2026-09-01') + toIntervalDay(91)) AS t,
  now()                                      AS now_,
  (toDate('2026-09-01') + toIntervalDay(91)) < now() AS expired;
-- exp=2026-12-01 | t=Date | now_=2026-12-01 01:37:xx | expired=1
```

今天就是 12-01，09-01 正好 91 天前。**91 天只是把"今天丢"推迟成"明天丢"。**

> **这份数据的 `dt` 是固定的历史窗口（造数时刻意造的 2026-09-01 ~ 10-31），
> 而 TTL 是相对 `now()` 一直往前走的。**
>
> 只要写"保留 N 天"，**每过一天就往前吃掉一天数据**。
> N 从 90 改成 91，只是把"今天就丢"变成"明天再丢" —— **24 小时后必然复发**。

这就是「补丁式修复」的典型症状：**症状消失了，机制没变**。
识别方法只有一个问题：**明天再跑一次，还会犯吗？** 答案不是"不会"，那就没修对。

## 2.3 为什么第一次的验证没抓出来

因为我验的是「**现在** count 对不对」，而不是「**明天** count 对不对」。

对 TTL 这类**时间驱动**的机制，单点验证天然无效 —— 它的缺陷只在时间前进后才暴露。
更准确地说：**我验的是状态，没验机制。**

**这类 bug 的正确验证方式**（把"未来几天会不会踩线"一起算出来）：

```sql
SELECT
  dt,
  dt + toIntervalDay(91)                            AS expires_at,
  (dt + toIntervalDay(91)) <= now()                 AS already_expired,
  dateDiff('day', now(), dt + toIntervalDay(91))    AS days_left
FROM (SELECT min(dt) AS dt FROM ads.dwd_orders);
-- 2026-09-01 | 2026-12-01 00:00:00 | 1 | 0     ← days_left=0 就是"今天到期"
```

`days_left` 掉到个位数，就说明这数据马上要没了。**这比"现在 count 对不对"有效一个数量级。**

## 2.4 试过但不可行的路（也记一下，免得下次再试）

想用常量锚点把 TTL 冻住：

```sql
ALTER TABLE ads.dwd_orders MODIFY TTL toDate('2026-12-31') + toIntervalDay(90);
```

直接被拒：

```
Code: 36. DB::Exception: Received from localhost:9000. DB::Exception:
TTL expression toDate('2026-12-31') + toIntervalDay(90) does not depend on any of the columns of the table. (BAD_ARGUMENTS)
```

**ClickHouse 要求 TTL 表达式必须引用表里的列** —— 这个限制本身就在告诉你：TTL 是给"随数据推进的时间"用的，不是给"冻结一个绝对时间点"用的。

---

# 3. 方案对比（这次要选对）

| 方案 | 写法 | 优点 | 缺点 | 采用 |
|---|---|---|---|---|
| **A. 把天数拉大** | `toIntervalDay(365)` | 一行改动，本地项目活一年不用管 | **还是定时炸弹**。365 天后照样炸，而且那时没人记得这事 | ✅ **本地用这个，但注释里必须写清「这只是够用，不是修对」** |
| **B. `ttl_only_drop_parts = 1`** | `SETTINGS ttl_only_drop_parts = 1` | 只在**整个 part 都过期**时才删，避免重写整个 part 的写放大；配月分区就是整月整块删 | 不解决"固定历史数据"的问题，只是让删除更高效 | ✅ **和 A 一起用** |
| C. 换 `DateTime` 列做 TTL | `TTL created_at + INTERVAL 90 DAY` | 时分秒参与计算，边界精确到秒 | 语义变成"按写入时间过期"而不是"按业务日期过期"；多 8 字节/行 | 滚动数据场景可用，这个项目语义不对 |
| D. 显式 `expire_at` 列 | ETL 算好 `expire_at DateTime`，`TTL expire_at` | 规则写在数据里，可审计、可按分区定制；合规场景标准做法 | 多一列、ETL 要维护 | 生产上"必须精确保留 N 天"时选这个 |
| **E. 历史分区不挂 TTL，靠 `DROP PARTITION`** | 调度器定时删老分区 | 生命周期由调度器管，可审计、可回滚、可精确指定 | 要额外调度 | **回灌/补数的历史分区，这才是正解** |
| F. 常量锚点 | `TTL toDate('2026-12-31') + ...` | —— | **被 ClickHouse 拒绝**，见 2.4 | ✗ 不可行 |

**最终选择**：
- **本项目（本地练习）**：A + B —— `toIntervalDay(365)` + `ttl_only_drop_parts = 1`，注释里写清「只是够用」。
- **生产上的滚动数据**：A+B，`dt + toIntervalDay(90)` 配月分区 + `ttl_only_drop_parts=1`。
- **生产上的回灌历史分区**：E —— 根本不挂 TTL，生命周期交给调度器。
- **合规要求精确 N 天**：D —— 显式 `expire_at` 列。

**最关键的认识**：

> TTL 这个机制天然假设「数据是滚动的、会一直有新数据进来」。
> **当数据是固定历史窗口时，TTL 就是错误的工具**，该用分区生命周期管理。
> 我一开始没意识到这个前提，所以才会在"改天数"上打转。

## 3.1 修法（本项目的最终状态）

`docker/clickhouse/init/01_schema.sql`：

```sql
ENGINE = MergeTree
PARTITION BY toYYYYMM(dt)
ORDER BY (dt, order_id)
TTL dt + toIntervalDay(365)
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1;
```

**注释里完整记了两幕的过程**（比代码长得多，但这才是防止第三次的关键 —— 否则下一个人会"顺手改回 90 好看"）。

**已经在跑的表怎么改**（`CREATE TABLE` 里的 TTL 不会自动应用到已存在的表）：

```sql
ALTER TABLE ads.dwd_orders MODIFY TTL dt + toIntervalDay(365);
```

这是**元数据变更**，不重写数据，秒级完成。已被删掉的行**回不来**，要重新灌。

⚠️ **`ttl_only_drop_parts` 是表级 SETTINGS，`ALTER` 改不了**，必须重建表（或改 `system.merge_tree_settings` 默认值）。
本项目通过「删卷重建容器」解决：

```powershell
docker compose rm -sf clickhouse
docker volume rm bigdata-lakehouse_clickhouse-data
docker compose up -d clickhouse
```

---

# 4. 修复与验证

**步骤**：

1. `docker/clickhouse/init/01_schema.sql`：TTL 90 → 365，加 `ttl_only_drop_parts = 1`，写两幕注释。
2. 运行时 `ALTER TABLE ads.dwd_orders MODIFY TTL dt + toIntervalDay(365)`（立即止血，防 09-02 也被吃）。
3. `TRUNCATE TABLE ads.dwd_orders` 重灌 parquet。
4. 跑 11 项对账。

**验证（实测）**：

| 检查项 | 修复前 | 修复后 | 期望 |
|---|---|---|---|
| `count()` | 192,691 | **196,046** | 196,046 ✅ |
| `uniqExact(dt)` | 60 | **61** | 61 ✅ |
| `min(dt)` | 2026-09-02 | **2026-09-01** | 2026-09-01 ✅ |
| `max(dt)` | 2026-10-31 | 2026-10-31 | 2026-10-31 ✅ |
| `sum(amount)` | 45,550,027.79 | **45,550,615.01** | 45,550,615.01 ✅ |
| `uniqExact(order_id)` | — | 196,046 | 196,046 ✅ |
| `countIf(status='PAID')` | — | 164,578 | 164,578 ✅ |
| `sumIf(amount, status='PAID')` | — | 38,202,753.18 | 38,202,753.18 ✅ |
| `countIf(PAID AND paid_at IS NOT NULL)` | — | 159,648 | 159,648 ✅ |
| `sumIf(... paid_at IS NOT NULL)` | — | 37,058,075.83 | 37,058,075.83 ✅ |
| `countIf(is_contradiction=1)` | — | 4,930 | 4,930 ✅ |
| `sumIf(amount, status='REFUND')` | — | 2,299,473.42 | 2,299,473.42 ✅ |
| `countIf(amount < 0)` | — | 990 | 990 ✅ |

**11 项全部与 `_ground_truth.json` 逐项相等。**

另查 `system.tables` 确认全库只有 `ads.dwd_orders` 一张表带 TTL，没有别处埋雷。

---

# 5. 沉淀

## 5.1 自动化措施 1：日粒度范围断言

```sql
-- 总量对不代表每一天都对。这条能一眼看出"某天整段消失"。
SELECT
    CASE
        WHEN min(dt) <> toDate('2026-09-01') THEN concat('FAIL: min(dt)=', toString(min(dt)))
        WHEN max(dt) <> toDate('2026-10-31') THEN concat('FAIL: max(dt)=', toString(max(dt)))
        WHEN uniqExact(dt) <> 61              THEN concat('FAIL: 只有 ', toString(uniqExact(dt)), ' 天')
        ELSE 'PASS'
    END AS dt_integrity
FROM ads.dwd_orders;
```

**为什么这条必要**：TTL 吃数据时 `sum(amount)` 只差 0.0013%、`count()` 只差 1.7%，
肉眼看数字根本不觉得有问题。**只有"天数对不对"这种结构性断言能抓到。**

## 5.2 自动化措施 2：TTL 到期倒计时检查（第二幕的直接产物）

```sql
-- 任何一个带 TTL 的表，最早的分区还有几天到期？
-- days_left <= 7 且这张表不该丢数据 -> 立刻告警。
SELECT
    'ads.dwd_orders' AS table,
    min(dt)          AS oldest_dt,
    min(dt) + toIntervalDay(365) AS expires_at,
    dateDiff('day', now(), min(dt) + toIntervalDay(365)) AS days_left
FROM ads.dwd_orders;
```

这条是**把「补丁式修复」变成「机制性防护」**的关键：
下次不管 TTL 写成多少天，只要还在倒计时，就能提前一周发现。

## 5.3 最一般的教训

> **判断一个修复是不是真的修好了，只问一个问题：明天再跑一次，还会犯吗？**
>
> TTL 这次，我改 90→91 之后验证通过 —— 但那只是证明"今天不丢"。
> 第二天一开电脑就又丢了。因为根因是「固定历史数据 + 相对时间 TTL」这个**组合**，不是那个数字。
>
> **补丁式修复的特征**：症状消失，机制没变，复发只是时间问题。
> **识别方法**：把修复条件里的常量改一下，问「换个值还会不会犯」。会 → 没修对。

另一条同等重要：

> **任何"自动删除数据的机制"（TTL / 分区过期 / 生命周期策略）都必须配范围断言 + 倒计时检查，
> 而不是只有总量断言。** 因为删除按范围发生，总量校验对"均匀分布的小比例丢失"天然不敏感。

---

# 6. 面试问答预演（4 分钟）

**问：讲一个你排查过的数据丢失问题。**

「我往 ClickHouse 灌 19.6 万行，INSERT 成功、没报错，但 `count()` 出来只有 19.2 万，少了 3,355 行。
我先查是不是 parquet 缺数据 —— pandas 数过，196,046 行完整。
再查 `system.parts`，发现 09 月分区存在但行数少了，说明**是被删了**，不是没写进去。
分区级删除只有 TTL 或后台 merge 两种可能。
我把 TTL 表达式单独跑：`toDate('2026-09-01') + INTERVAL 90 DAY` 等于 `2026-11-30 00:00:00`，
而当时是 11-30 晚上 —— 已经小于 `now()` 了。

根因是 **`Date` 类型做 TTL 按当天 00:00 求值，不是 23:59**。
所以 90 天 TTL 实际只保 89 天，第 90 天凌晨整批删。
我改成 91 天留缓冲，重灌后 13 项对账全对。」

**追问：然后呢？**

「**第二天它又犯了。** 一开电脑还是少那 3,355 行。
因为 `toDate('2026-09-01') + 91 day` 正好是 `2026-12-01 00:00`，而那天就是 12-01。

这时候我才意识到根因不是 off-by-one。这个项目的 `dt` 是**固定历史窗口**（09-01 到 10-31 造的数据），
而 TTL 是相对 `now()` 一直往前走的。**只要写"保留 N 天"，每过一天就吃掉一天**，N 加多少都只是推迟。

所以真正的修法是承认「TTL 不适合固定历史数据」：本地项目把 TTL 拉到 365 天当成"别删我数据"，
同时加 `ttl_only_drop_parts=1` 让删除按分区整块走；
生产上如果是回灌的历史分区，应该根本不挂 TTL，让调度器用 `DROP PARTITION` 管生命周期。」

**追问：为什么第一次验证没发现？**

「因为我验的是『**现在** count 对不对』，不是『**明天** count 对不对』。
对 TTL 这种时间驱动的机制，单点验证天然无效 —— 缺陷只在时间前进后才暴露。
后来我加了两条断言：一条查日粒度完整性（`min(dt)` / `uniqExact(dt)`），
一条查 TTL 到期倒计时（`dateDiff('day', now(), min(dt) + TTL)`），
后者能提前一周发现『这表要开始吃数据了』。」

**追问：`ttl_only_drop_parts` 解决什么？**

「默认 ClickHouse 的 TTL merge 会**重写整个 part**：把过期行剔掉、剩下的重新写盘。
19.6 万行还好，生产上几百 GB 的 part 每次 merge 都是巨大写放大。
开了这个设置，只有**整个 part 都过期**时才删，否则不动。
配合按月分区，就是「整个月都过期了才整块删」，IO 几乎为零。
代价是删除粒度变粗：月分区里只要有一天没过期，整月都留着。
对保留期精度要求不高的场景，这是标准做法。」

**追问：如果必须精确保留 90 天呢？**

「那就不该把规则藏在 DDL 常量里。我会加一列 `expire_at DateTime`，
由 ETL 按业务规则算好（比如账期结束 + 90 天），`TTL expire_at`。
这样规则写在数据里，可以按数据源、按分区定制，也能审计。
合规审计问我『这条数据为什么还在』，我能给出具体日期，而不是『因为 DDL 写了 90 天』。」

**追问：为什么不干脆把 `dt` 改成 `DateTime`？**

「语义会变 —— 变成按写入时刻过期，不是按业务日期过期。
而且多一列高基数 DateTime 是 8 字节/行的存储。
如果只是想修边界，`Date` + 留一天缓冲更简单；如果要精确，就上 `expire_at` 列。」
