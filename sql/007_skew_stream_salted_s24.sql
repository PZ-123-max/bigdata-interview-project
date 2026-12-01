-- 007 对照组：加盐两阶段聚合（salt + two-stage aggregation）
--
-- ## 要解决什么
--   sql/007_skew_stream.sql 的直接 GROUP BY bkt 实测出两种病（p=3）：
--     1. 负载倾斜：档 0 独占 49.79% 订单，落在单个 subtask 上
--     2. hash 铺不开：6 个 key 分 3 个 slot，有 1 个 subtask 拿到 0 条
--   （实测 [402790, 0, 1603210]，见 scripts/007_skew_result.json）
--
-- ## 怎么治
--   把 key 拆成 bkt + 盐，先按「bkt_盐」聚合（局部预聚合，把大 key 打散到
--   多个 subtask 上并行算），再按 bkt 做第二次聚合（把盐合并回来）。
--     阶段一：GROUP BY bkt, sk   ← 6 档 x 24 盐 = 144 个 key，3 个 subtask 各 12 个
--     阶段二：GROUP BY bkt       ← 数据量已从 200 万压到 36×N 行，倾斜不再重要
--
-- ## 盐用确定性函数而不是 random()
--   `MOD(ABS(HASH_CODE(order_id)), 6)` —— 同一条订单每次都落到同一个盐。
--   用 RAND() 会导致重跑结果不同，对账时无法复现（这个项目已经因为
--   「不确定性合并」踩过一次 —— 见 docs/fixups/003）。
--
-- ## 代价（必须一起说）
--   多一次 shuffle + 多一次聚合算子，中间结果要多算一遍。
--   数据量小时这个开销比例很显著；倾斜严重时省下的时间才盖得住。
--   这就是「以空间/算力换均衡」的典型 trade-off。
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '5 s';

CREATE CATALOG IF NOT EXISTS paimon WITH (
    'type'                 = 'paimon',
    'warehouse'            = 's3://warehouse/',
    's3.endpoint'          = 'http://seaweedfs:8333',
    's3.access-key'        = 'admin',
    's3.secret-key'        = 'admin12345',
    's3.path.style.access' = 'true'
);

USE CATALOG default_catalog;
CREATE TABLE IF NOT EXISTS ods_orders_salt24 (
    order_id      STRING,
    user_id       STRING,
    product_id    STRING,
    quantity      STRING,
    amount        STRING,
    status        STRING,
    created_at    STRING,
    paid_at       STRING,
    ingest_time   STRING,
    source_system STRING,
    msg_seq       BIGINT
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'ods_orders_skew',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = 'salt_reader24',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

USE CATALOG paimon;
USE lake;

DROP TABLE IF EXISTS skew_out_salted24;
CREATE TABLE skew_out_salted24 (
    bkt INT,
    cnt BIGINT,
    gmv DECIMAL(18, 2),
    PRIMARY KEY (bkt) NOT ENFORCED
) WITH (
    'bucket'             = '1',
    'changelog-producer' = 'lookup'
);

-- 两阶段：先按 (bkt, sk) 局部聚合，再按 bkt 合并
INSERT INTO skew_out_salted24
SELECT bkt, SUM(cnt) AS cnt, SUM(gmv) AS gmv
FROM (
    SELECT
        bkt,
        sk,
        COUNT(*) AS cnt,
        SUM(amt) AS gmv
    FROM (
        SELECT
            CASE
                WHEN product_id IN (
                    '712','269','952','531','1750','526','1361','369','1173','314',
                    '142','1288','1028','920','619','1297','282','523','1829','1970',
                    '118','493','1646','136','1300','812','169','1688','1474','247'
                ) THEN 0
                ELSE LEAST(5, 1 + CAST(CAST(product_id AS INT) * 5 / 2000 AS INT))
            END AS bkt,
            -- 盐：6 个，确定性 hash，同一条订单永远同一个盐
            MOD(ABS(HASH_CODE(order_id)), 24) AS sk,
            CAST(REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') AS DECIMAL(18, 2)) AS amt
        FROM default_catalog.default_database.ods_orders_salt24
        WHERE product_id IS NOT NULL AND TRIM(product_id) <> ''
    ) t1
    GROUP BY bkt, sk
) t2
GROUP BY bkt;
