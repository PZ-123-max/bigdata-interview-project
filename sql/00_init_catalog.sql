-- =============================================================================
-- 00_init_catalog.sql  ——  Paimon Catalog + Kafka Source 表
-- =============================================================================
-- 执行：
--   docker compose exec flink-jobmanager ./bin/sql-client.sh
--   然后在 sql-client 里：SOURCE /opt/sql/00_init_catalog.sql;
--
-- 【必读·最大的那个坑】
--   Flink SQL Client 每次启动是一个独立 session，CREATE CATALOG 只在这个 session
--   里有效，不会持久化。所以本目录下每个 .sql 文件开头都重复了建 catalog 的三行。
--   第一次踩这个坑，你会以为 catalog 建失败了，其实是「换了个 session 就没了」。
--
-- 【第二个坑】sql-client 里执行含 INSERT 的脚本，执行完不会自动退出，
--   因为 INSERT 是长跑作业。Ctrl+C 只是断开客户端，作业还在集群里跑。
--   看状态：http://localhost:8081 → Running Jobs
-- =============================================================================

CREATE CATALOG IF NOT EXISTS paimon WITH (
    'type'                 = 'paimon',
    'warehouse'            = 's3://warehouse/',
    's3.endpoint'          = 'http://minio:9000',
    's3.access-key'        = 'admin',
    's3.secret-key'        = 'admin12345',
    's3.path.style.access' = 'true',
    -- 本地单机：连接池开太大反而占内存，48 够用
    's3.connection.maximum' = '48'
);

USE CATALOG paimon;
CREATE DATABASE IF NOT EXISTS lake COMMENT '电商交易湖仓';
USE lake;

SET 'table.local-time-zone' = 'Asia/Shanghai';

-- ------------------------------------------------- 1. Kafka 源表（原始层入参）
-- 全部列声明成 STRING，一个字都不清洗。理由：
--   ODS 的职责是「忠实落地」。一旦在这里就做 TRY_CAST，你就永久失去了原始值，
--   后面想回溯「这条脏数据到底长啥样」就没数据了。
--   所以解析失败的行也必须能进 ODS —— 这是可追溯性的前提。
CREATE TABLE IF NOT EXISTS ods_orders_kafka (
    order_id      STRING  COMMENT '订单号，业务主键',
    user_id       STRING  COMMENT '可能为空（上游注册环节丢失）',
    product_id    STRING,
    quantity      STRING,
    amount        STRING  COMMENT '可能带 ¥ 前缀 / 空串 / 负数',
    `status`      STRING  COMMENT 'PAID / CREATED / CANCEL / REFUND',
    created_at    STRING  COMMENT '三种格式混用，见 02_dwd.sql',
    paid_at       STRING  COMMENT '未支付时为空串，不是 null',
    source_system STRING  COMMENT 'app_v1 存 UTC 裸串 / app_v2 存 +08:00',
    ingest_time   STRING  COMMENT '采集入库时间，可能比 created_at 晚几天'
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'ods_orders',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = 'ods_orders_reader',
    -- 从头读：第一次跑要能拿到全部历史消息
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    -- 【关键】关掉容错，解析失败就让作业挂掉。
    -- 开成 true 的话坏消息被静默跳过 —— 你会以为对上了账，其实丢了数。
    -- 生产上会用 true + 死信队列，但那需要额外一套东西。练手阶段宁可让它挂。
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

-- 验证连通性：这条能出数，说明 Kafka → Flink 通了
-- SELECT * FROM ods_orders_kafka LIMIT 5;
