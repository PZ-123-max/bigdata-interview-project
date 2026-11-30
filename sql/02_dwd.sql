-- =============================================================================
-- 02_dwd.sql  ——  清洗层：时区统一 / 金额解析 / 空主键隔离 / 幂等去重
-- =============================================================================
-- 这条 SQL 是整个项目的心脏。它和 datagen/clean_lib.py 是同一套口径的两种实现：
--   clean_lib.py  —— pandas 版，用来出「标准答案」
--   本文件        —— Flink SQL 版，跑在真实链路上
-- 两者结果必须逐项相等，否则就是你哪边写错了。这就是"对账"的全部意义。
--
-- 校验口径（对不上就是有 bug）：
--   count(*)                     = 196034       （valid_orders）
--   count(distinct order_id)     = 196034       （去重生效）
--   sum(amount)                  = 45549212.17
--   PAID 且 paid_at 非空 的条数   = 159639
--   is_contradiction = true       = 4929
--   is_late = true                = 3882
--
-- 【重要】Flink SQL Client 每个 session 是独立的，CATALOG 不跨 session 持久化，
--   所以每个 .sql 文件开头都要重复建 catalog。第一次踩这个坑会以为建失败了。
-- =============================================================================

CREATE CATALOG IF NOT EXISTS paimon WITH (
    'type'                 = 'paimon',
    'warehouse'            = 's3://warehouse/',
    's3.endpoint'          = 'http://minio:9000',
    's3.access-key'        = 'admin',
    's3.secret-key'        = 'admin12345',
    's3.path.style.access' = 'true'
);
USE CATALOG paimon;
USE lake;
SET 'table.local-time-zone' = 'Asia/Shanghai';

-- --------------------------------------------------------------- 1. 解析视图
-- 为什么用视图而不是表：视图不落盘，改口径时不用重跑历史数据。
-- 调试阶段你会反复改这段 CASE WHEN，做成视图能省掉大量重跑时间。
--
-- 注意这里【不带 proc_time】。Flink 的 PROCTIME 属性经过 view 传递时有丢失风险，
-- 去重不靠它 —— 去重靠 Paimon 主键（见第 3 节）。这条比 ROW_NUMBER 更可靠，
-- 因为即使作业重启、消息重投，主键也会把重复压掉。
CREATE TEMPORARY VIEW v_orders_parsed AS
SELECT
    order_id,

    -- 空串必须按 NULL 处理。
    -- Kafka JSON 里的空串不会被自动转成 NULL；漏了这步你会得到 user_id='' 的行，
    -- 关联维表时全部 miss，而且 join 不会报错 —— 静默丢数是最难查的一类 bug。
    NULLIF(TRIM(user_id), '')                     AS user_id_raw,
    TRY_CAST(NULLIF(TRIM(product_id), '') AS INT) AS product_id,
    TRY_CAST(NULLIF(TRIM(quantity), '') AS INT)   AS quantity,

    -- ---- R2 金额：去掉货币符号和千分位，再转 DECIMAL
    -- 用 DECIMAL 不用 DOUBLE：钱不能有浮点误差。
    -- 高频面试题 —— sum(DOUBLE) 在大数据量下会和财务系统差几分钱，
    -- 因为 0.1+0.2 != 0.3。
    TRY_CAST(
        REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '')
        AS DECIMAL(18, 2)
    )                                             AS amount,

    `status`,
    source_system,

    -- ---- R1 时间：三种格式，靠「有没有 +08:00」判断时区语义
    --   带 +08:00 → 墙钟时间已是东八区本地时间，截掉时区后缀直接解析
    --   斜杠格式  → 第三个导出系统，存的是 UTC 裸时间，要 +8 小时
    --   其余      → 老系统 app_v1，存的是 UTC 裸时间，要 +8 小时
    -- 不做这个区分，按天聚合的 GMV 会整体错 8 小时：凌晨 0~8 点的订单会串到前一天，
    -- 月末最后一天的 GMV 会有一部分跑到上个月。这类偏差在对账表上表现为"每天都差一点"。
    --
    -- 用 REPLACE 把 ISO 里的 'T' 换成空格，避免在格式串里转义单引号（容易写错）。
    CASE
        WHEN created_at LIKE '%+08:00%' THEN
            TO_TIMESTAMP(REPLACE(SUBSTRING(created_at, 1, 19), 'T', ' '),
                         'yyyy-MM-dd HH:mm:ss')
        WHEN created_at LIKE '%/%' THEN
            TO_TIMESTAMP(created_at, 'yyyy/MM/dd HH:mm:ss') + INTERVAL '8' HOUR
        ELSE
            TO_TIMESTAMP(created_at, 'yyyy-MM-dd HH:mm:ss') + INTERVAL '8' HOUR
    END                                           AS created_at_ts,

    CASE
        WHEN paid_at IS NULL OR TRIM(paid_at) = '' THEN CAST(NULL AS TIMESTAMP(3))
        WHEN paid_at LIKE '%+08:00%' THEN
            TO_TIMESTAMP(REPLACE(SUBSTRING(paid_at, 1, 19), 'T', ' '),
                         'yyyy-MM-dd HH:mm:ss')
        WHEN paid_at LIKE '%/%' THEN
            TO_TIMESTAMP(paid_at, 'yyyy/MM/dd HH:mm:ss') + INTERVAL '8' HOUR
        ELSE
            TO_TIMESTAMP(paid_at, 'yyyy-MM-dd HH:mm:ss') + INTERVAL '8' HOUR
    END                                           AS paid_at_ts,

    ingest_time,
    created_at                                    AS created_at_raw
FROM ods_orders;

-- --------------------------------------------------- 2. 拦截规则（脏数据侧）
-- 原则：能救的救，不能救的隔离，绝对不静默丢弃。
-- 「静默丢弃」是数仓最严重的 bug 类型 —— 对账时你只会看到数字少了，
-- 永远不知道少在哪、少了多少。
CREATE TEMPORARY VIEW v_reject AS
SELECT
    order_id, user_id_raw AS user_id, product_id, quantity, amount,
    `status`, created_at_raw, paid_at, source_system, ingest_time,
    CONCAT_WS(';',
        CASE WHEN order_id IS NULL OR TRIM(order_id) = '' THEN 'order_id_null' END,
        CASE WHEN user_id_raw IS NULL THEN 'user_id_null' END,
        CASE WHEN amount IS NULL THEN 'amount_unparseable' END,
        CASE WHEN created_at_ts IS NULL THEN 'created_at_unparseable' END
    ) AS reject_reason
FROM v_orders_parsed
WHERE order_id IS NULL OR TRIM(order_id) = ''
   OR user_id_raw IS NULL
   OR amount IS NULL
   OR created_at_ts IS NULL;

CREATE TEMPORARY VIEW v_valid AS
SELECT * FROM v_orders_parsed
WHERE order_id IS NOT NULL AND TRIM(order_id) <> ''
  AND user_id_raw IS NOT NULL
  AND amount IS NOT NULL
  AND created_at_ts IS NOT NULL;

-- --------------------------------------------------------------- 3. DWD 主表
-- 用 Paimon 主键表。这带来两个好处：
--   1. 幂等 —— exactly-once 真正落地的地方。
--      Flink checkpoint 保证「至少一次」写入，Paimon 主键保证「去重成一次」。
--      两者缺一不可：只有 checkpoint 会重投，只有主键不会断点续跑。
--   2. 可更新 —— 后面做拉链表 / 状态回撤时按主键 upsert，不用重写整个分区。
--
-- 【坑】Paimon 规定：分区表的主键必须包含全部分区字段。
--   所以主键是 (dt, order_id)，写成 PRIMARY KEY (order_id) 会直接报
--   "Primary key constraint should include all partition fields"。
CREATE TABLE IF NOT EXISTS dwd_orders (
    order_id         STRING,
    user_id          INT,
    product_id       INT,
    quantity         INT,
    amount           DECIMAL(18, 2),
    `status`         STRING,
    source_system    STRING,
    created_at       TIMESTAMP(3),
    paid_at          TIMESTAMP(3),
    ingest_time      STRING,
    dt               STRING COMMENT '分区键，取自 created_at 的日期，不是 ingest_time',
    is_contradiction BOOLEAN COMMENT 'PAID 但 paid_at 为空：口径问题，只标记不剔除',
    is_late          BOOLEAN COMMENT '入库比下单晚超过 24 小时',
    PRIMARY KEY (dt, order_id) NOT ENFORCED
) PARTITIONED BY (dt) WITH (
    'bucket'                 = '3',
    'snapshot.time-retained' = '3 d',
    -- 为什么必须开 changelog-producer：
    --   默认 none 时，流式读这张表只能拿到 +I，下游 SUM 聚合会把「更新过的行」
    --   重复累加，指标虚高。开了之后写入侧额外产生 -U/+U 记录。
    --   'input' 只适合上游本身是完整 changelog（CDC / Paimon 表）；
    --   我们的上游是 Kafka 的 append 流，所以必须用 'lookup'。
    'changelog-producer'     = 'lookup'
);

-- ------------------------------------------------------- 4. 脏数据侧（可追溯）
-- 这张表故意【不设主键】：
--   order_id 本身可能就是脏的（空串 / NULL），而主键表要求主键非空，
--   用主键表会把最需要排查的那批数据挡在门外 —— 那就本末倒置了。
CREATE TABLE IF NOT EXISTS dwd_orders_rejected (
    order_id       STRING,
    user_id        STRING,
    product_id     INT,
    quantity       INT,
    amount         DECIMAL(18, 2),
    `status`       STRING,
    created_at_raw STRING,
    paid_at        STRING,
    source_system  STRING,
    ingest_time    STRING,
    reject_reason  STRING
) WITH (
    'bucket' = '1'
);

-- ------------------------------------------------------------- 5. 写入 DWD
INSERT INTO dwd_orders
SELECT
    order_id,
    CAST(user_id_raw AS INT)                                 AS user_id,
    product_id,
    COALESCE(quantity, 1)                                    AS quantity,
    amount,
    `status`,
    source_system,
    created_at_ts                                            AS created_at,
    paid_at_ts                                               AS paid_at,
    ingest_time,
    DATE_FORMAT(created_at_ts, 'yyyy-MM-dd')                 AS dt,
    CASE WHEN `status` = 'PAID' AND paid_at_ts IS NULL
         THEN TRUE ELSE FALSE END                            AS is_contradiction,
    CASE
        WHEN ingest_time IS NULL OR TRIM(ingest_time) = '' THEN FALSE
        WHEN TIMESTAMPDIFF(
                 SECOND, created_at_ts,
                 COALESCE(TRY_CAST(ingest_time AS TIMESTAMP(3)),
                          TO_TIMESTAMP(ingest_time, 'yyyy-MM-dd HH:mm:ss'))
             ) > 86400
        THEN TRUE ELSE FALSE
    END                                                      AS is_late
FROM v_valid;

INSERT INTO dwd_orders_rejected
SELECT order_id, user_id, product_id, quantity, amount, `status`,
       created_at_raw, paid_at, source_system, ingest_time, reject_reason
FROM v_reject;

-- =============================================================================
-- 对账 SQL（跑完上面之后，切到 batch 模式核对）
-- =============================================================================
-- SET 'execution.runtime-mode' = 'batch';
--
-- SELECT COUNT(*)                                            AS valid_orders,
--        COUNT(DISTINCT order_id)                             AS distinct_oid,
--        SUM(amount)                                          AS gmv,
--        SUM(CASE WHEN `status`='PAID' AND paid_at IS NOT NULL THEN 1 ELSE 0 END) AS paid_orders,
--        SUM(CASE WHEN is_contradiction THEN 1 ELSE 0 END)     AS contradiction,
--        SUM(CASE WHEN is_late THEN 1 ELSE 0 END)             AS late_cnt
-- FROM dwd_orders;
--
-- 期望：valid_orders=196034  distinct_oid=196034  gmv=45549212.17
--       paid_orders=159639   contradiction=4929    late_cnt=3882
--
-- 如果 valid_orders != distinct_oid：
--   流模式下 Paimon 主键表读出来是 changelog，COUNT(*) 会数到中间状态。
--   先切 batch 模式（上面那行 SET），或者只比 COUNT(DISTINCT order_id)。
--
-- 如果 gmv 差一点点（比如差几毛钱）：
--   十有八九是某处用了 DOUBLE。检查 SUM 的输入类型是不是 DECIMAL(18,2)。
