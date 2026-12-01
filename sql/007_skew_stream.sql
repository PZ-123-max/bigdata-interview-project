-- 007 数据倾斜：流作业上的分组聚合，让每个 subtask 的负载差异可观测
--
-- ## 为什么用流作业而不是批作业
--   Flink 的 vertex metrics 只对 RUNNING 作业可读。作业一旦 FINISHED，
--   GET /jobs/{jid}/vertices/{vid}/metrics 返回**空数组**（本机实测确认，
--   见 m03243：先跑了一个 4.6 秒就结束的批作业，再去取 metrics 拿到 0 条）。
--   19.6 万行的批作业 4.6 秒就完，来不及采样；流作业可以一直 RUNNING，随时取。
--
-- ## 为什么分组键不是 product_id 本身
--   1,904 个键 / 并行度 3 = 每 task 约 635 个键。TOP1 商品虽然占 8.63%，
--   但它只是 635 个键里的一个，其余 634 个键会把 task 总量摊平 ——
--   大数定律抹掉倾斜。这是本鱼第一次直接按 product_id 分组、观察不到任何
--   差异的原因（scripts/007_probe_skew.py 的输出印证了这点）。
--
-- ## 这个 SQL 的分档规则
--   和 scripts/007_make_skew_buckets.py 里的分档**完全一致**：
--     bkt 0 = 累计订单量前 50% 的那 30 个商品（硬编码清单，见下）
--     bkt 1~5 = 其余商品按订单量从多到少等分
--   为了让 SQL 自足、可独立重跑，bkt 1~5 用 product_id 的区间近似
--   （真实分档以 python 侧 parquet 的 bkt 列为准）。
--   档 0 那 30 个 ID 必须硬编码 —— 它们的 product_id 值没有任何规律，
--   用数学式近似不出来。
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

-- Kafka 源表必须建在 default_catalog（Paimon catalog 只接受 paimon 表）
USE CATALOG default_catalog;
CREATE TABLE IF NOT EXISTS ods_orders_skew (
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
    'properties.group.id'          = 'skew_reader',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

USE CATALOG paimon;
USE lake;

DROP TABLE IF EXISTS skew_out;
-- 用主键表：聚合结果按 bkt 更新，能顺带体现合并开销
CREATE TABLE skew_out (
    bkt INT,
    cnt BIGINT,
    gmv DECIMAL(18, 2),
    PRIMARY KEY (bkt) NOT ENFORCED
) WITH (
    'bucket'             = '1',
    'changelog-producer' = 'lookup'
);

INSERT INTO skew_out
SELECT bkt, COUNT(*) AS cnt, SUM(amt) AS gmv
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
        CAST(REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') AS DECIMAL(18, 2)) AS amt
    FROM default_catalog.default_database.ods_orders_skew
    WHERE product_id IS NOT NULL AND TRIM(product_id) <> ''
) t
GROUP BY bkt;
