-- =============================================================================
-- 01_ods.sql  ——  ODS 落地：Kafka 消息原样进 Paimon
-- =============================================================================
-- ODS 层只做三件事：接住、存下、不加工。
-- 这里唯一「加工」的是给每条消息盖一个入库时间戳，用于排查延迟。
--
-- 为什么 ODS 表是 append-only（无主键）：
--   因为你要能证明「重复确实发生了」。
--   如果 ODS 就是主键表，重复消息会被默默去重，你永远看不到重复率是多少，
--   也就无法回答面试官「你怎么知道上游有没有重复投递」。
--   重复的治理放在 DWD（主键表）。分层治理，逐层收敛。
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

-- ------------------------------------------------------------------- ODS 表
CREATE TABLE IF NOT EXISTS ods_orders (
    order_id       STRING,
    user_id        STRING,
    product_id     STRING,
    quantity       STRING,
    amount         STRING,
    `status`       STRING,
    created_at     STRING,
    paid_at        STRING,
    source_system  STRING,
    ingest_time    STRING,
    -- 我们自己的入库时间（处理时间），和上游的 ingest_time 不是一回事。
    -- 用处：算端到端延迟 = now() - created_at，能发现"堆积"。
    ods_load_time  TIMESTAMP(3)
) WITH (
    -- bucket 数 = 写入并行度 = 后续读取的最小并行单元。
    -- 3 个 bucket 配 parallelism 3，每个 slot 干一个。
    -- 坑：bucket 数定了之后一般不建议改（改要重写历史数据），
    --     所以一开始按「未来一年数据量 / 目标文件大小」估。
    'bucket'                 = '3',
    -- 快照只留 1 小时：ODS 只看最近的数据，留久了白占空间
    'snapshot.time-retained' = '1 h',
    'sink.parallelism'       = '3'
);

-- --------------------------------------------------------------- 落地作业
-- 这条 INSERT 是长跑作业。提交后：
--   看状态 → http://localhost:8081 → Running Jobs
--   停掉   → ./bin/flink cancel <jobId>   （在 flink-jobmanager 容器里）
INSERT INTO ods_orders
SELECT
    order_id, user_id, product_id, quantity, amount, `status`,
    created_at, paid_at, source_system, ingest_time,
    CURRENT_TIMESTAMP
FROM ods_orders_kafka;

-- =============================================================================
-- ODS 层自检 SQL（跑完上面之后，另开一个 sql-client 执行）
-- =============================================================================
-- -- 1) 总量是否和 Kafka 消息数一致
-- SELECT COUNT(*) AS ods_rows FROM ods_orders;
--
-- -- 2) 重复率（这就是你后面 DWD 要去掉的那 600 条）
-- SELECT COUNT(*) - COUNT(DISTINCT order_id) AS dup_rows FROM ods_orders;
-- -- 期望 600
--
-- -- 3) 脏数据分布 —— 这张表能直接拿去面试讲
-- SELECT
--     SUM(CASE WHEN user_id IS NULL OR user_id = '' THEN 1 ELSE 0 END)      AS null_user,
--     SUM(CASE WHEN amount LIKE '¥%' THEN 1 ELSE 0 END)                     AS yen_prefix,
--     SUM(CASE WHEN amount = '' THEN 1 ELSE 0 END)                          AS empty_amount,
--     SUM(CASE WHEN created_at LIKE '%+08:00%' THEN 1 ELSE 0 END)           AS iso_fmt,
--     SUM(CASE WHEN created_at LIKE '%/%' THEN 1 ELSE 0 END)                AS slash_fmt,
--     SUM(CASE WHEN `status`='PAID' AND (paid_at IS NULL OR paid_at='')
--              THEN 1 ELSE 0 END)                                           AS paid_no_time
-- FROM ods_orders;
-- -- 期望：null_user=2000  yen_prefix=4000  empty_amount=2000
-- --       iso_fmt≈184293  slash_fmt≈404  paid_no_time=5052
--
-- -- 4) 端到端延迟（发现堆积）
-- SELECT MAX(TIMESTAMPDIFF(SECOND, created_at_ts, ods_load_time)) / 60 AS max_delay_min
-- FROM (SELECT TO_TIMESTAMP(SUBSTRING(created_at,1,19), 'yyyy-MM-dd HH:mm:ss') AS created_at_ts,
--              ods_load_time
--       FROM ods_orders
--       WHERE created_at LIKE '%+08:00%' AND ods_load_time IS NOT NULL);
