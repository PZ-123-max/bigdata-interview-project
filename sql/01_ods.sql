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
--
-- 【必读】sql-client 每个 session 独立，上一个 .sql 里建的任何东西在这里都不存在。
--   所以本文件必须自足：catalog + database + Kafka 源表全部就地重建一遍。
--   这不是啰嗦，是 Flink SQL Client 的既定行为（没有跨 session 的元数据会话）。
-- =============================================================================

SET 'sql-client.execution.result-mode' = 'TABLEAU';

CREATE CATALOG IF NOT EXISTS paimon WITH (
    'type'                 = 'paimon',
    'warehouse'            = 's3://warehouse/',
    's3.endpoint'          = 'http://seaweedfs:8333',
    's3.access-key'        = 'admin',
    's3.secret-key'        = 'admin12345',
    's3.path.style.access' = 'true'
);
USE CATALOG paimon;
CREATE DATABASE IF NOT EXISTS lake;
USE lake;
SET 'table.local-time-zone' = 'Asia/Shanghai';

-- Kafka 源表必须建在 default_catalog（Paimon catalog 拒绝非 paimon 表），
-- 所以这里也要重建一份，和 00_init_catalog.sql 里的定义保持完全一致。
USE CATALOG default_catalog;
CREATE TABLE IF NOT EXISTS ods_orders_kafka (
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
    -- 上游消息版本号（生产上等价于 Kafka offset / 上游 binlog 位点 / 消息里的 version）。
    -- 它的存在是为了让「同一条订单的多个版本，谁胜出」变成确定性的，
    -- 而不是取决于哪条消息先到。见 02_dwd.sql 里的 'sequence.field'。
    msg_seq       BIGINT
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'ods_orders',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = 'ods_orders_reader',
    'scan.startup.mode'            = 'earliest-offset',
    -- 对账时用 bounded batch：读到当前 latest offset 就自己结束。
    -- 生产长跑把这行删掉（或换成 group-offsets），它就是常驻流作业。
    'scan.bounded.mode'            = 'latest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);
USE CATALOG paimon;
USE lake;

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
    msg_seq        BIGINT,
    -- 我们自己的入库时间（处理时间），和上游的 ingest_time 不是一回事。
    -- 用处：算端到端延迟 = now() - created_at，能发现"堆积"。
    ods_load_time  TIMESTAMP(3)
) WITH (
    -- bucket 数 = 写入并行度 = 后续读取的最小并行单元。
    -- 3 个 bucket 配 parallelism 3，每个 slot 干一个。
    -- 坑：bucket 数定了之后一般不建议改（改要重写历史数据），
    --     所以一开始按「未来一年数据量 / 目标文件大小」估。
    'bucket'                 = '3',
    -- 【坑】append 表一旦给了 bucket 就必须给 bucket-key，否则：
    --   java.lang.RuntimeException: You should define a 'bucket-key' for bucketed append mode.
    -- 主键表不用管（主键天然就是 bucket-key），append 表必须显式指定。
    -- 用 order_id：同一条订单的重复消息落进同一个 bucket，
    -- 这样后面按 order_id 去重时不用跨 bucket，读放大最小。
    'bucket-key'             = 'order_id',
    -- 快照只留 1 小时：ODS 只看最近的数据，留久了白占空间
    'snapshot.time-retained' = '1 h',
    'sink.parallelism'       = '3'
);

-- --------------------------------------------------------------- 落地作业
-- 这条 INSERT 是长跑作业。提交后：
--   看状态 → http://localhost:8081 → Running Jobs
--   停掉   → ./bin/flink cancel <jobId>   （在 flink-jobmanager 容器里）
--
-- 【第六个坑·刚刚踩到】源表用**全限定名**。
--   因为 INSERT 的当前 catalog 是 paimon（目标表在那儿），
--   而源表 ods_orders_kafka 建在 default_catalog 里。
--   直接写 FROM ods_orders_kafka 会报：
--     org.apache.calcite.sql.validate.SqlValidatorException: Object 'ods_orders_kafka' not found
--   Flink 不会自动跨 catalog 找表 —— 必须先 USE 过去，或者干脆写全名。
INSERT INTO ods_orders
SELECT
    order_id, user_id, product_id, quantity, amount, `status`,
    created_at, paid_at, source_system, ingest_time, msg_seq,
    CURRENT_TIMESTAMP
FROM default_catalog.default_database.ods_orders_kafka;

-- =============================================================================
-- ODS 层自检 SQL（跑完上面之后，另开一个 sql-client 执行）
-- =============================================================================
-- -- 1) 总量是否和 Kafka 消息数一致
-- SELECT COUNT(*) AS ods_rows FROM ods_orders;
--
-- -- 2) 重复率（这就是你后面 DWD 要去掉的那 575 条）
-- SELECT COUNT(*) - COUNT(DISTINCT order_id) AS dup_rows FROM ods_orders;
-- -- 期望 600（全表重复行数）；其中 25 条被拦到脏数据侧，真正去重 575 条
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
-- -- 4) msg_seq 是否完整（漏了会让 DWD 的 sequence.field 退化成乱序合并）
-- SELECT COUNT(*) AS total, COUNT(msg_seq) AS with_seq FROM ods_orders;
--
-- -- 5) 端到端延迟（发现堆积）
-- SELECT MAX(TIMESTAMPDIFF(SECOND, created_at_ts, ods_load_time)) / 60 AS max_delay_min
-- FROM (SELECT TO_TIMESTAMP(SUBSTRING(created_at,1,19), 'yyyy-MM-dd HH:mm:ss') AS created_at_ts,
--              ods_load_time
--       FROM ods_orders
--       WHERE created_at LIKE '%+08:00%' AND ods_load_time IS NOT NULL);
