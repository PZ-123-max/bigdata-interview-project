# 005 ClickHouse 的 TTL 吃掉了整整一天数据，而且不报错

**类型**：正确性（静默丢数）· **发现时间**：2026-11-30 · **修复耗时**：约 40 分钟

> 一句话：`TTL dt + INTERVAL 90 DAY` 里的 `dt` 是 `Date`，
> Date 做 TTL 按**当天 00:00:00** 求值，不是 23:59:59。
> 所以"第 90 天"那天在凌晨就被判过期、整批删除。
> 灌 196,046 行进去，出来只有 192,691 行，**少的那 3,355 行正好是 `dt=2026-09-01`**。

---

## 1. 现象

把 DWD 的 parquet 灌进 ClickHouse（`ads.dwd_orders`，MergeTree，`PARTITION BY toYYYYMM(dt)`）：

```powershell
docker cp datagen\out\dwd_orders_for_ch.parquet lake-clickhouse:/tmp/x.parquet
docker exec lake-clickhouse sh -c "cat /tmp/x.parquet | clickhouse-client --query 'INSERT INTO ads.dwd_orders FORMAT Parquet'"
```

`INSERT` 返回干净的成功，**没有任何 warning、没有任何 error**。然后对账：

```sql
SELECT count() FROM ads.dwd_orders;              -- 192,691   ← 期望 196,046
SELECT sum(amount) FROM ads.dwd_orders;          -- 45,551,203.51  ← 期望 45,550,615.01
```

少了 **3,355 行**，金额反而**多了** 588.50 —— 两个方向不一致，说明不是"整体丢一段"，而是"某一天整个没了，别的都在"。

```sql
SELECT min(dt), max(dt), uniqExact(dt) FROM ads.dwd_orders;
-- 2026-09-02 | 2026-10-31 | 60        ← 期望 dt 从 09-01 开始、共 61 天
```

**09-01 这一天整整天没了。** 而当天有 3,355 单、GMV 负 588.50（当天退款冲正多于成交）。

---

## 2. 排查过程（含走错的路）

### 弯路 1：以为 parquet 里就没有 09-01

第一反应是上游数据问题。用 pandas 数：

```python
df = pd.read_parquet("datagen/out/dwd_orders_for_ch.parquet")
print(len(df), df["dt"].min(), df["dt"].max(), df["dt"].nunique())
# 196046  2026-09-01  2026-10-31  61      ← parquet 完全正确
```

parquet 里 09-01 有 3,355 行。**问题在 ClickHouse 侧**，不是数据。

### 弯路 2：以为是分区没建/写失败

查 `system.parts`：

```sql
SELECT partition, rows FROM system.parts
WHERE database='ads' AND table='dwd_orders' AND active
ORDER BY partition;
-- 202609 | 56299     ← 09 月份分区只有 56,299 行
-- 202610 | 136392
```

`202609` 分区**存在**，但行数少了。09-01 那 3,355 行是被**删掉**的，不是没写进去。分区级删除 → 指向 TTL / 后台 merge，不是写入路径。

### 正确的路：把 TTL 表达式单独跑一遍

```sql
SELECT
  toDate('2026-09-01') + INTERVAL 90 DAY    AS exp_0901,
  toDate('2026-09-02') + INTERVAL 90 DAY    AS exp_0902,
  now()                                     AS now_;
```

输出：

```
exp_0901            | exp_0902           | now_
2026-11-30 00:00:00 | 2026-12-01 00:00:00 | 2026-11-30 22:0x:xx
```

**`exp_0901 = 2026-11-30 00:00:00 < now()` 成立** → 09-01 的数据判定过期，删。
`exp_0902 = 2026-12-01 00:00:00 > now()` → 09-02 的还活着。

一天不差，正好卡在这一天。**这就是根因。**

---

## 3. 根因

> **`Date` 类型做 TTL 时，过期时刻是「日期 + 间隔」的 00:00:00，不是当天的 23:59:59。**

ClickHouse 的 `TTL <expr>` 语义是「`expr` 早于 `now()` 就过期」。写 `dt + INTERVAL 90 DAY` 时：

- `dt` 是 `Date`（只有年月日，没有时分秒）
- `Date + INTERVAL 90 DAY` 的结果被提升成 `DateTime`，但**时分秒取的是 00:00:00**（因为源值没有时间部分）
- 于是「满 90 天」的那一刻被定义成第 90 天的**零点**，不是那天的结束

后果：数据实际只活了 **89 天整**，第 90 天那批在当天凌晨 0 点被批量 merge 掉。

这个过程**完全静默**：TTL 删除发生在后台 merge，不产生 query 级错误，`INSERT` 照样返回成功。只有对账能抓到。

**为什么是 09-01 而不是别的天**：这份数据 `dt` 范围 2026-09-01 ~ 2026-10-31，实验当天是 2026-11-30。09-01 正好是「差 90 天」的那一天。如果晚一天做实验，被吃掉的就会是 09-02。

---

## 4. 方案对比

| 方案 | 写法 | 优点 | 缺点 | 采用 |
|---|---|---|---|---|
| A. 天数 +1 缓冲 | `TTL dt + toIntervalDay(91)` | 一行改动；跨过 00:00 这个边界 | 语义上"多留一天"，要写注释说明为什么不是 90 | ✅ **采用** |
| B. 改用 `DateTime` 列做 TTL | `TTL created_at + INTERVAL 90 DAY` | 时分秒参与计算，边界精确到秒 | 需要留一列高基数 DateTime，存储 +8 字节/行；且语义变成「按写入时间过期」而不是「按业务日期过期」，多数场景不是想要的 | ✗ |
| C. 显式写到期时间 | 加一列 `expire_at DateTime`，`TTL expire_at` | 语义最清楚，可以和业务规则对齐（比如月底、账期） | 多一列、多一次写入计算；ETL 侧要维护 | 数据量大、合规要求严时选这个 |
| D. 干脆不用 TTL，靠分区 `DROP PARTITION` | 定时任务删老分区 | 控制最精确，可审计 | 要额外调度；且粒度只能到分区（这里是月），做不到 90 天 | 月分区场景其实更合适 |

**选了 A**：这个项目 TTL 只是演示"数据生命周期"，不需要精确到秒；改一行 + 注释就够。**但要承认 A 是"用一天余量换简单"，不是最优解。**

生产上如果 TTL 直接关系到成本或者合规（比如"必须保留 90 天不能少，也不能多存"），应该选 C。

**已经在跑的表怎么改**（`CREATE TABLE` 的 TTL 不会自动应用到已存在的表）：

```sql
ALTER TABLE ads.dwd_orders MODIFY TTL dt + toIntervalDay(91);
```

这条是**元数据变更**，不重写数据，秒级完成。已被删掉的行**回不来**，要重新灌。

---

## 5. 修复与验证

**修复**：
1. `docker/clickhouse/init/01_schema.sql` 第 34 行 `TTL dt + INTERVAL 90 DAY` → `TTL dt + toIntervalDay(91)`，并加 5 行注释说明原因（**这条注释比代码重要**，否则下一个人会"顺手改回 90 好看"）。
2. 运行时表 `ALTER TABLE ... MODIFY TTL dt + toIntervalDay(91)`。
3. 清空重灌。

**验证**：

| 检查项 | 修复前 | 修复后 | 期望 |
|---|---|---|---|
| `count()` | 192,691 | **196,046** | 196,046 ✅ |
| `sum(amount)` | 45,551,203.51 | **45,550,615.01** | 45,550,615.01 ✅ |
| `uniqExact(dt)` | 60 | **61** | 61 ✅ |
| `min(dt)` | 2026-09-02 | **2026-09-01** | 2026-09-01 ✅ |
| 09 月分区行数 | 56,299 | **59,654** | 56,299 + 3,355 ✅ |

修复后 13 项对账全部与 `_ground_truth.json` 逐项相等。

**注意**：改完 `init/01_schema.sql` **必须删卷重建容器**才会生效，因为 ClickHouse 的 init 脚本只在数据目录为空时执行：

```powershell
docker compose rm -sf clickhouse
docker volume rm bigdata-lakehouse_clickhouse-data
docker compose up -d clickhouse
```

---

## 6. 沉淀

**自动化措施**：在对账 SQL 里加日粒度的完整性断言，而不只是总量断言。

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

**这条断言的价值**：TTL 吃数据时，`sum(amount)` 只差 0.0013%、`count()` 只差 1.7%，
肉眼看数字根本不觉得有问题。**只有"天数对不对"这种结构性断言能抓到。**

**更一般的教训**：

> 任何"自动删除数据的机制"（TTL / 分区过期 / 生命周期策略）都必须配一条
> **范围断言**，而不是只有总量断言。因为删除是按范围发生的，
> 总量校验对"均匀分布的小比例丢失"天然不敏感。

---

## 7. 面试问答预演（3 分钟）

**问：讲一个你排查过的数据丢失问题。**

「我往 ClickHouse 灌 19.6 万行，INSERT 成功、没报错，但 `count()` 出来只有 19.2 万，少了 3,355 行。
我先查是不是 parquet 缺数据 —— pandas 数过，196,046 行完整。
再查 `system.parts`，发现 09 月分区存在但行数少了，说明是**被删了**，不是没写进去。
分区级删除只有两种可能：TTL 或后台 merge。
我把 TTL 表达式单独跑：`toDate('2026-09-01') + INTERVAL 90 DAY` 等于 `2026-11-30 00:00:00`，
而当时是 11-30 晚上 —— 已经小于 `now()` 了。

根因是 **`Date` 类型做 TTL 按当天 00:00 算，不是 23:59**。
所以 90 天 TTL 实际只保 89 天，第 90 天凌晨整批删。
修复是改成 `toIntervalDay(91)` 留一天缓冲，重灌后 13 项对账全对。」

**追问：为什么不改成 `DateTime` 列？**

「可以，但语义会变 —— 变成按写入时间过期，不是按业务日期过期。
而且多一列高基数 DateTime 是 8 字节/行的存储成本。
如果 TTL 关系到合规（必须精确 90 天），我会加一列显式的 `expire_at`，
让业务规则写在数据里，而不是藏在 DDL 常量里。」

**追问：怎么防止再发生？**

「加了一条日粒度断言，检查 `min(dt)` / `max(dt)` / `uniqExact(dt)`。
因为这类删除是范围性的，总量校验抓不到 —— 这次 `sum(amount)` 只差 0.0013%，
肉眼完全看不出来，只有结构性断言能发现。」

**追问：修复后为什么还要删卷重建容器？**

「ClickHouse 的 `/docker-entrypoint-initdb.d` 只在数据目录为空时执行。
只改 `init/*.sql` 不删卷，新脚本根本不会跑，第二次启动还是老 DDL ——
我一开始就踩了这个，改完 SQL 重新 up 发现 TTL 还是 90。」
