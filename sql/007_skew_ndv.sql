-- 007 机制验证第三层：让「每个 key 的状态」变贵（COUNT DISTINCT）
--
-- ## 前两层的结论（已实测，见 scripts/007_skew_result_*.json）
--   第一层 轻聚合 COUNT(*)+SUM(amt)：
--     分布 2.40x（1 个 subtask 拿到 0 条），耗时 10.77s；
--     加盐把分布摊到 1.19x，耗时 10.75s —— **没差别**。
--     原因：源端 busy 944 ms/s、聚合端 1000 ms/s 满载，瓶颈是 Kafka 读取 +
--     JSON 反序列化，聚合层压根不是瓶颈。
--   第二层 重聚合（每行 10 个三角函数/对数）：
--     不加盐 21.15s，加盐 21.05s —— **加盐也无效**。
--     原因：看 plan 就知道，重表达式被下推成 shuffle 之前的逐行 Calc[5]，
--     它按行数均匀分摊到各 subtask，跟 group key 怎么分布毫无关系。
--
-- ## 所以到底什么时候倾斜才有害？
--   只有当「单个 key 的状态维护成本」随该 key 的行数增长时才有害。
--   本例用 COUNT(DISTINCT order_id)：一个 group 要维护一个去重集合，
--   档 0 有约 100 万行、几乎都是不同 order_id → 一个 subtask 要背一个
--   百万级 hash set，另外两个 subtask 却在闲着。
--
-- ## 为什么这组不做加盐对照
--   COUNT(DISTINCT) **不可分解**：distinct 计数不能像 SUM 那样跨盐相加
--   （SUM(distinct_per_salt) 会重复计数）。所以加盐救不了它。
--   这正是要讲的：加盐只对「可分解的聚合」有效；遇到不可分解的大状态聚合，
--   得换路子（预去重明细表 / HLL 近似 / 按 key 单独打散重分区）。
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
CREATE TABLE IF NOT EXISTS ods_orders_ndv (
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
    'properties.group.id'          = 'ndv_reader',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

USE CATALOG paimon;
USE lake;

DROP TABLE IF EXISTS skew_ndv;
CREATE TABLE skew_ndv (
    bkt INT,
    ndv BIGINT,
    cnt BIGINT,
    PRIMARY KEY (bkt) NOT ENFORCED
) WITH (
    'bucket'             = '1',
    'changelog-producer' = 'lookup'
);

INSERT INTO skew_ndv
SELECT bkt, COUNT(DISTINCT order_id) AS ndv, COUNT(*) AS cnt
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
        order_id
    FROM default_catalog.default_database.ods_orders_ndv
    WHERE product_id IS NOT NULL AND TRIM(product_id) <> ''
) t
GROUP BY bkt;
