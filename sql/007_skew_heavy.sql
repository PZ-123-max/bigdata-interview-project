-- 007 机制验证：把聚合本身算贵，观察倾斜是否变成延迟
--
-- ## 为什么要做这一组
--   sql/007_skew_stream.sql 跑出五组数据（不加盐 p=3/p=4、加盐 6/12/24），
--   负载分布从 2.40x 一路摊到 1.19x，但**端到端耗时全是 10.4~10.8s，没有差别**。
--   探针查明原因：源端 busyTime 944 ms/s、聚合端 1000 ms/s（满载），
--   而 COUNT(*)+SUM(DECIMAL) 在 200 万行上几乎不耗 CPU，
--   整条链路的瓶颈是 Kafka 读取 + JSON 反序列化，聚合层没有机会成为瓶颈。
--
--   所以「倾斜存在」和「倾斜有害」是两件事。要证明后者，得让聚合成本占主导。
--   做法：把 SUM(amt) 换成 10 个三角函数/对数的复合表达式，让每行都算更多 CPU。
--   预期：这组里不加盐会明显更慢，加盐才把时间拉回来。
--
-- ## 注意
--   gmv 列这一组没有业务含义（算的是个怪函数），只用来压 CPU。
--   对账不要用这张表。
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
CREATE TABLE IF NOT EXISTS ods_orders_heavy (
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
    'properties.group.id'          = 'heavy_reader',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

USE CATALOG paimon;
USE lake;

DROP TABLE IF EXISTS skew_heavy;
CREATE TABLE skew_heavy (
    bkt INT,
    cnt BIGINT,
    gmv DECIMAL(18, 2),
    PRIMARY KEY (bkt) NOT ENFORCED
) WITH (
    'bucket'             = '1',
    'changelog-producer' = 'lookup'
);

INSERT INTO skew_heavy
SELECT
    bkt,
    COUNT(*) AS cnt,
    CAST(SUM(
        SIN(amt) * COS(amt) + SQRT(ABS(amt)) + LN(ABS(amt) + 1)
        + SIN(amt * 0.5) * COS(amt * 0.25) + POWER(ABS(amt) + 1, 0.33)
        + SIN(amt * 0.1) * LN(ABS(amt) + 2) + COS(SQRT(ABS(amt)) + 1)
        + SIN(amt * 1.7) * COS(amt * 2.3) + POWER(ABS(amt) + 3, 0.5)
        + LN(ABS(amt) + 4) * SQRT(ABS(amt) + 5)
    ) AS DECIMAL(18, 2)) AS gmv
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
    FROM default_catalog.default_database.ods_orders_heavy
    WHERE product_id IS NOT NULL AND TRIM(product_id) <> ''
      AND REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') IS NOT NULL
) t
GROUP BY bkt;

-- 对照组：同样的重聚合，但加盐两阶段
