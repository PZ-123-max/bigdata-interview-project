-- ============================================================================
-- 006 exactly-once 实验：kill TaskManager 之后，数据到底会不会重复/丢失
-- ============================================================================
--
-- 这个文件故意**不复用 q1_stream.sql**，因为它要满足三条额外要求：
--
--   1. checkpoint 间隔压到 10 秒（默认 30s 太长，打断窗口不好掐）
--   2. sink 用 **append-only 表**，不带主键
--      这是关键：append 表没有任何去重能力，所以「ODS 多出来多少条」
--      能 1:1 反映「重复消费了多少条」。如果用主键表，sink 端自己就
--      把重复合并掉了，你根本看不见 at-least-once 的真相。
--
--   3. 输出表名带 eo_ 前缀，方便和 q1_stream_out 共存
--
-- 预期结论（跑之前先写下来，跑完对照，这才是实验该有的样子）：
--
--   - sink 端 count >= 2,006,000  （at-least-once 保证不丢）
--   - 如果 count > 2,006,000      （说明 checkpoint 之后的消息被重放，
--                                  多出来的部分 = 最后一次成功的 checkpoint
--                                  到 kill 时刻之间已读未提交的量）
--   - 如果 count == 2,006,000     （说明 kill 恰好落在 checkpoint 边界上，
--                                  或者 TM 重启后从 checkpoint 精确续跑）
--
--   **两种结果都是有效结论**。要讲的是「为什么会这样」，不是「怎样才对」。
-- ============================================================================

SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'table.local-time-zone' = 'Asia/Shanghai';

-- checkpoint：10 秒一次，EXACTLY_ONCE 语义
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.timeout' = '5 min';
SET 'execution.checkpointing.min-pause' = '5 s';

CREATE CATALOG paimon WITH (
    'type'                = 'paimon',
    'warehouse'           = 's3://warehouse/',
    's3.endpoint'         = 'http://seaweedfs:8333',
    's3.access-key'       = 'admin',
    's3.secret-key'       = 'admin12345',
    's3.path.style.access' = 'true'
);

USE CATALOG default_catalog;

DROP TABLE IF EXISTS eo_orders_kafka;

CREATE TABLE eo_orders_kafka (
    order_id      STRING,
    user_id       STRING,
    product_id    STRING,
    quantity      STRING,
    amount        STRING,
    `status`      STRING,
    created_at    STRING,
    paid_at       STRING,
    source_system STRING,
    ingest_time   STRING,
    msg_seq       BIGINT
) WITH (
    'connector'                     = 'kafka',
    'topic'                         = 'ods_orders',
    'properties.bootstrap.servers'  = 'kafka:9092',
    'properties.group.id'           = 'eo_reader',
    'scan.startup.mode'             = 'earliest-offset',
    'format'                        = 'json',
    'json.ignore-parse-errors'      = 'false',
    'json.fail-on-missing-field'    = 'false'
);

USE CATALOG paimon;
USE lake;

DROP TABLE IF EXISTS eo_stream_out;

-- append-only：没有主键、不做任何合并。
-- bucket-key 是 append 表带 bucket 时的强制要求
-- （否则报 "You should define a 'bucket-key' for bucketed append mode."）
CREATE TABLE eo_stream_out (
    order_id   STRING,
    dt         STRING,
    amount     DECIMAL(18, 2),
    msg_seq    BIGINT,
    loaded_at  TIMESTAMP(3)
) WITH (
    'bucket'                  = '2',
    'bucket-key'              = 'order_id',
    'snapshot.time-retained'  = '2 h',
    'sink.parallelism'        = '2'
);

INSERT INTO eo_stream_out
SELECT
    order_id,
    SUBSTRING(created_at, 1, 10)                                    AS dt,
    CAST(REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') AS DECIMAL(18, 2)) AS amount,
    msg_seq,
    CURRENT_TIMESTAMP                                               AS loaded_at
FROM default_catalog.default_database.eo_orders_kafka;
