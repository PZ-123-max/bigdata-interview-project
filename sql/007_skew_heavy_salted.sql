-- 007 机制验证对照组：重聚合 + 加盐两阶段
--
-- 与 sql/007_skew_heavy.sql 唯一的差别是加了盐、拆成两阶段聚合。
-- 用来回答一个问题：当聚合成本占主导时，加盐能不能真的把时间拉回来？
--
-- 前置结论（已实测）：
--   轻聚合  不加盐 10.77s / 加盐 10.75s  → 没差别（瓶颈在 Kafka 读取）
--   重聚合  不加盐 21.15s / 加盐 ?       → 本文件要测的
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
CREATE TABLE IF NOT EXISTS ods_orders_heavy_salt (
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
    'properties.group.id'          = 'heavy_salt_reader',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

USE CATALOG paimon;
USE lake;

DROP TABLE IF EXISTS skew_heavy_salted;
CREATE TABLE skew_heavy_salted (
    bkt INT,
    cnt BIGINT,
    gmv DECIMAL(18, 2),
    PRIMARY KEY (bkt) NOT ENFORCED
) WITH (
    'bucket'             = '1',
    'changelog-producer' = 'lookup'
);

-- 两阶段：先按 (bkt, sk) 局部聚合（24 个盐，够把档 0 的 50% 摊到 3 个 subtask），
-- 再按 bkt 合并。盐用确定性 hash，保证重跑结果一致（见 docs/fixups/003）。
INSERT INTO skew_heavy_salted
SELECT bkt, SUM(cnt) AS cnt, SUM(gmv) AS gmv
FROM (
    SELECT
        bkt,
        sk,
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
            MOD(ABS(HASH_CODE(order_id)), 24) AS sk,
            CAST(REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') AS DECIMAL(18, 2)) AS amt
        FROM default_catalog.default_database.ods_orders_heavy_salt
        WHERE product_id IS NOT NULL AND TRIM(product_id) <> ''
          AND REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') IS NOT NULL
    ) t1
    GROUP BY bkt, sk
) t2
GROUP BY bkt;
