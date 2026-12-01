-- =============================================================================
-- 01_schema.sql  ——  ClickHouse 初始化（容器第一次启动时自动执行）
-- =============================================================================
-- 挂载位置：docker/clickhouse/init/  →  容器内 /docker-entrypoint-initdb.d/
-- 触发时机：只有 clickhouse-data 卷为空、首次启动时才跑。
--   改了这个文件要让它生效，必须：docker compose down -v（会删数据）再 up。
--   日常改表结构请直接用 clickhouse-client 执行 ALTER，不要靠重启。
-- =============================================================================

CREATE DATABASE IF NOT EXISTS ads;

-- ------------------------------------------------------- DWD 明细（Serving 层）
-- 为什么 Serving 层还要存明细：因为口径会变。
-- 面试官问「昨天活跃用户怎么算」，你要是只有预聚合的 UV 数字，改口径就得重跑链路；
-- 有明细就能现场重算。明细保留 90 天，超期的靠 Paimon 里的冷数据兜底。
CREATE TABLE IF NOT EXISTS ads.dwd_orders
(
    order_id        String,
    user_id         UInt32,
    product_id      UInt32,
    quantity        UInt16,
    amount          Decimal(18, 2),
    status          LowCardinality(String),
    source_system   LowCardinality(String),
    dt              Date,
    created_at      DateTime('Asia/Shanghai'),
    paid_at         Nullable(DateTime('Asia/Shanghai')),
    is_contradiction UInt8,
    is_late         UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(dt)
ORDER BY (dt, order_id)
-- ============================================================================
-- TTL 这一行踩过两次，值得完整写下来（复盘见 docs/fixups/005-*）
-- ----------------------------------------------------------------------------
-- 【第一次】写 `TTL dt + INTERVAL 90 DAY`：
--   Date 类型的列做 TTL，过期时刻按「当天 00:00:00」求值，不是 23:59:59。
--   toDate('2026-09-01') + 90 day = 2026-11-30 00:00 < now()  →  09-01 整天被删。
--   灌 196,046 行只进 192,691（少 3,355 = 正好那一天）。
--   → 教训：TTL 的边界要按"日期粒度的最坏情况"留缓冲。
--
-- 【第二次】改成 91 天，第二天 12-01 又被吃了同样一天：
--   toDate('2026-09-01') + 91 day = 2026-12-01 00:00 < now()  →  又被删。
--   → 真正的根因不是 off-by-one，是**这份数据的时间窗口是固定的历史区间**
--     （2026-09-01 ~ 10-31 造的数据），而 TTL 是相对 now() 前进的。
--     只要写"保留 N 天"，每天都会往前吃掉一天，N 加多少都只是推迟。
--   → 教训：**固定历史数据 + 相对时间 TTL = 必然持续丢数**。
--     补丁式修复（90→91）只是把问题推迟 24 小时，不改根因就等于没修。
-- ----------------------------------------------------------------------------
-- 本地项目怎么处理：
--   这份数据是固定窗口，TTL 在这里没有业务意义，设 365 天纯粹是"别删我数据"。
--   ttl_only_drop_parts = 1 让它只整 part 删除（配合月分区），不做逐行重写 ——
--   这是生产上必开的设置，否则每次 TTL merge 都要重写整个 part，写放大很严重。
--
-- 生产上该怎么写（三种，按场景选）：
--   A. 滚动数据（日志/订单流水，时间一直往前长）：
--        TTL dt + toIntervalDay(90) SETTINGS ttl_only_drop_parts = 1
--      这种写法是对的 —— 数据本身在滚动，90 天前的确实该删。加 ttl_only_drop_parts
--      保证按分区粒度整块删，不重写。
--   B. 需要精确到"满 90 天那一刻"的合规场景：
--        用 DateTime 列（带时分秒）而不是 Date 列做 TTL，
--        或者加一列显式的 expire_at DateTime 由 ETL 算好，
--        TTL expire_at —— 语义写在数据里，不藏在 DDL 常量里。
--   C. 回灌/补数的历史分区（像这个项目）：
--        根本不该挂 TTL，或者用 ALTER TABLE ... MODIFY TTL 在回灌期间临时摘掉。
--        历史分区的生命周期应该由调度器管（DROP PARTITION），不是由 TTL 管。
-- ============================================================================
TTL dt + toIntervalDay(365)
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1;

-- ------------------------------------------------ ADS 1：每日交易汇总（看板主表）
-- 用 AggregatingMergeTree + 物化视图，是 ClickHouse 做实时指标的标准姿势。
-- 关键点：sumState / uniqState 存的是「中间状态」，查询时必须用 sumMerge / uniqMerge，
-- 用错函数不会报错，只会给你一个毫无意义的数字 —— 这是 CH 最经典的坑。
CREATE TABLE IF NOT EXISTS ads.ads_daily_trade
(
    dt              Date,
    order_cnt       AggregateFunction(count),
    gmv             AggregateFunction(sum, Decimal(18, 2)),
    paid_cnt        AggregateFunction(count),
    paid_gmv        AggregateFunction(sum, Decimal(18, 2)),
    buyer_cnt       AggregateFunction(uniq, UInt32),
    late_cnt        AggregateFunction(count),
    contradiction_cnt AggregateFunction(count)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(dt)
ORDER BY dt;

CREATE MATERIALIZED VIEW IF NOT EXISTS ads.mv_daily_trade
TO ads.ads_daily_trade
AS
SELECT
    dt,
    countState()                                              AS order_cnt,
    sumState(amount)                                          AS gmv,
    countStateIf(status = 'PAID' AND paid_at IS NOT NULL)      AS paid_cnt,
    sumStateIf(amount, status = 'PAID' AND paid_at IS NOT NULL) AS paid_gmv,
    uniqState(user_id)                                        AS buyer_cnt,
    countStateIf(is_late = 1)                                 AS late_cnt,
    countStateIf(is_contradiction = 1)                        AS contradiction_cnt
FROM ads.dwd_orders
GROUP BY dt;

-- --------------------------------------------- ADS 2：每日 × 品类（漏斗分析用）
-- 品类不在 DWD 里（DWD 只存 product_id），需要关联维表。
-- 这里用 Join 引擎（ClickHouse 的内存字典），比普通 JOIN 快很多，
-- 代价是维表更新要手动 reload —— 换来的是查询延迟从秒级降到毫秒级。
CREATE TABLE IF NOT EXISTS ads.dim_product
(
    product_id   UInt32,
    product_name String,
    category     LowCardinality(String),
    price        Decimal(18, 2)
)
ENGINE = Join(ANY, LEFT, product_id);

CREATE TABLE IF NOT EXISTS ads.ads_daily_category
(
    dt        Date,
    category  LowCardinality(String),
    order_cnt AggregateFunction(count),
    gmv       AggregateFunction(sum, Decimal(18, 2))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(dt)
ORDER BY (dt, category);

CREATE MATERIALIZED VIEW IF NOT EXISTS ads.mv_daily_category
TO ads.ads_daily_category
AS
SELECT
    o.dt                                AS dt,
    p.category                          AS category,
    countState()                        AS order_cnt,
    sumState(o.amount)                  AS gmv
FROM ads.dwd_orders AS o
-- ⚠️ 这里必须写 ANY LEFT JOIN，不能只写 LEFT JOIN。
-- Join 引擎是用 Join(ANY, LEFT, product_id) 建的，严格度是 ANY；
-- 而 ClickHouse 里裸写 LEFT JOIN 默认是 ALL 严格度。
-- 两者不一致会直接报 Code: 264 INCOMPATIBLE_TYPE_OF_JOIN，
-- 而且是在容器启动阶段炸，表现为 ClickHouse 容器 Exited(8)，
-- 日志里只有一句 "Table 'ads.dim_product' has incompatible type of JOIN"。
ANY LEFT JOIN ads.dim_product AS p ON o.product_id = p.product_id
GROUP BY o.dt, p.category;

-- --------------------------------------------- ADS 3：用户首单/复购（留存素材）
-- 留存率是电商最核心的指标，但它的口径最容易被问倒：
--   「次日留存」的分母是「昨天新增用户」还是「昨天活跃用户」？
--   新用户在哪一天算「新增」—— 注册日还是首单日？
-- 这里用「首单日」定义新增，因为交易分析只关心产生过购买行为的用户。
CREATE TABLE IF NOT EXISTS ads.ads_user_first_order
(
    user_id     UInt32,
    first_dt    Date,
    first_amount Decimal(18, 2)
)
ENGINE = ReplacingMergeTree
ORDER BY user_id;

-- 用 argMin 取每个用户的最早一单。比 GROUP BY + JOIN 回原表快得多。
INSERT INTO ads.ads_user_first_order
SELECT
    user_id,
    min(dt)                              AS first_dt,
    argMin(amount, dt)                   AS first_amount
FROM ads.dwd_orders
WHERE status = 'PAID'
GROUP BY user_id;

-- ------------------------------------------------ ADS 4：拉链表（SCD2 演示）
-- 需求：「2026-09-15 那天，各等级的用户数是多少？」
-- 直接查 dim_user 的当前等级是错的 —— 那天的等级可能和今天不一样。
-- 必须查历史版本。这就是拉链表存在的唯一理由。
CREATE TABLE IF NOT EXISTS ads.dim_user_level_history
(
    user_id    UInt32,
    user_level LowCardinality(String),
    start_time DateTime('Asia/Shanghai'),
    end_time   DateTime('Asia/Shanghai')
)
ENGINE = MergeTree
ORDER BY (user_id, start_time);

-- =============================================================================
-- 典型查询（面试会现场让你写，必须能背）
-- =============================================================================

-- 【1】每日 GMV 与订单量（用 Merge 函数还原）
-- SELECT dt,
--        countMerge(order_cnt)  AS orders,
--        sumMerge(gmv)          AS gmv,
--        countMerge(paid_cnt)   AS paid_orders,
--        sumMerge(paid_gmv)     AS paid_gmv,
--        uniqMerge(buyer_cnt)   AS buyers
-- FROM ads.ads_daily_trade
-- GROUP BY dt
-- ORDER BY dt;

-- 【2】口径差异对比：三种「GMV」差多少？（这是最能体现你懂业务的题）
-- SELECT
--     sumMerge(gmv)        AS gmv_all_paid_status,  -- status=PAID 的原始金额
--     sumMerge(paid_gmv)   AS gmv_actual_paid,      -- PAID 且有支付时间
--     sumMerge(gmv) - sumMerge(paid_gmv) AS gmv_contradiction_part
-- FROM ads.ads_daily_trade;
-- 结论要能说出来：口径不统一，同一个公司三个部门能报出三个 GMV。
-- 我们这份数据里：status=PAID 的金额合计 38,202,753.18，
-- 但 PAID 且有支付时间的只有 37,058,075.83，差 1,144,677.35 ——
-- 这 114 万就来自 4930 条「PAID 但 paid_at 为空」的矛盾数据。
-- 报给财务前必须先问清楚：状态和支付时间打架时，以哪个字段为准。

-- 【3】次日留存（窗口函数 + 自关联）
-- WITH first AS (
--     SELECT user_id, first_dt FROM ads.ads_user_first_order
-- ),
-- act AS (
--     SELECT DISTINCT user_id, dt FROM ads.dwd_orders WHERE status = 'PAID'
-- )
-- SELECT f.first_dt AS dt,
--        count(DISTINCT f.user_id)                                AS new_users,
--        count(DISTINCT a.user_id)                                AS d1_retained,
--        round(count(DISTINCT a.user_id) / count(DISTINCT f.user_id), 4) AS d1_rate
-- FROM first AS f
-- LEFT JOIN act AS a
--        ON f.user_id = a.user_id AND a.dt = f.first_dt + 1
-- GROUP BY f.first_dt
-- ORDER BY dt;

-- 【4】拉链表区间查询：某天的用户等级分布
-- SELECT user_level, count() AS users
-- FROM ads.dim_user_level_history
-- WHERE start_time <= toDateTime('2026-09-15 23:59:59')
--   AND end_time   >  toDateTime('2026-09-15 00:00:00')
-- GROUP BY user_level
-- ORDER BY users DESC;

-- 【5】数据倾斜演示：头部商品吃掉多少订单？
-- SELECT product_id, count() AS cnt,
--        round(count() / (SELECT count() FROM ads.dwd_orders) * 100, 2) AS pct
-- FROM ads.dwd_orders
-- GROUP BY product_id
-- ORDER BY cnt DESC
-- LIMIT 10;
-- 第一名的 pct 约 0.36%（712/196046）。Spark 里如果按 product_id 分区，
-- 这个 key 会比其他 key 大好几倍 —— 这就是倾斜的起点。
