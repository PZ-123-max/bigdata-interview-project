-- Q1 第四行：Flink 流模式吞吐（消费 Kafka 增量 → Paimon append 表）
-- 这不是"总耗时"实验，是"每秒能吞多少条"实验。
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
-- checkpoint 间隔调到 2 秒：Paimon 的 snapshot 是在 checkpoint 时提交的，
-- 默认 30 秒会让"数据什么时候可见"这个观测点太粗，算不出准确的端到端吞吐。
SET 'execution.checkpointing.interval' = '2 s';

CREATE CATALOG IF NOT EXISTS paimon WITH (
    'type'                 = 'paimon',
    'warehouse'            = 's3://warehouse/',
    's3.endpoint'          = 'http://seaweedfs:8333',
    's3.access-key'        = 'admin',
    's3.secret-key'        = 'admin12345',
    's3.path.style.access' = 'true'
);

-- Kafka 源表必须建在 default_catalog（Paimon catalog 不接受非 paimon 表）
USE CATALOG default_catalog;
CREATE TABLE IF NOT EXISTS ods_orders_stream (
    order_id     STRING,
    user_id      STRING,
    product_id   STRING,
    quantity     STRING,
    amount       STRING,
    status       STRING,
    created_at   STRING,
    paid_at      STRING,
    ingest_time  STRING,
    source_system STRING,
    msg_seq      BIGINT
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'ods_orders_stream',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = 'q1_stream_reader',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

USE CATALOG paimon;
USE lake;

DROP TABLE IF EXISTS q1_stream_out;
CREATE TABLE q1_stream_out (
    order_id      STRING,
    dt            STRING,
    amount        DECIMAL(18, 2),
    msg_seq       BIGINT
) WITH (
    'bucket'                = '3',
    'bucket-key'            = 'order_id',
    'snapshot.time-retained' = '1 h'
);

INSERT INTO q1_stream_out
SELECT
    order_id,
    SUBSTRING(created_at, 1, 10) AS dt,
    CAST(REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') AS DECIMAL(18, 2)) AS amount,
    msg_seq
FROM default_catalog.default_database.ods_orders_stream;
