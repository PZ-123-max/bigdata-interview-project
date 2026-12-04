SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'ckpt_probe_local';
-- 判决实验：checkpoint 写到容器本地磁盘而不是 S3。
-- 若耗时从 ~2045ms 掉到几十 ms，说明 2 秒全花在 S3 往返上；
-- 若仍是 ~2045ms，说明跟 S3 无关（是 Flink/JVM/GC/对齐）。
SET 'state.checkpoints.dir' = 'file:///tmp/ckpt_local';

CREATE CATALOG IF NOT EXISTS paimon WITH (
  'type' = 'paimon',
  'warehouse' = 's3://warehouse/',
  's3.endpoint' = 'http://seaweedfs:8333',
  's3.access-key' = 'admin',
  's3.secret-key' = 'admin12345',
  's3.path.style.access' = 'true'
);
USE CATALOG paimon;
CREATE DATABASE IF NOT EXISTS lake;
USE lake;

CREATE TEMPORARY TABLE probe_src (
  order_id   STRING,
  user_id    STRING,
  product_id STRING,
  quantity   STRING,
  amount     STRING,
  `status`   STRING,
  created_at STRING,
  paid_at    STRING,
  ingest_time STRING,
  source_system STRING,
  msg_seq    BIGINT,
  kafka_ts   TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector' = 'kafka',
  'topic' = 'pt_probe',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'ckpt_probe_local',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false',
  'json.fail-on-missing-field' = 'false'
);

DROP TABLE IF EXISTS ckpt_probe_sink;
CREATE TABLE ckpt_probe_sink (
  order_id STRING,
  amount   DECIMAL(18,2),
  msg_seq  BIGINT,
  sink_ts  TIMESTAMP(3)
) WITH (
  'bucket' = '3',
  'bucket-key' = 'order_id',
  'snapshot.time-retained' = '1 h',
  'sink.parallelism' = '3'
);

-- 注意：TEMPORARY TABLE 建在「当前 catalog.db」下（这里是 paimon.lake），
-- 所以 INSERT 里只能用裸名 probe_src 引用；写全限定名
-- default_catalog.default_database.probe_src 会报
-- SqlValidatorException: Object 'probe_src' not found within 'default_catalog.default_database'
INSERT INTO ckpt_probe_sink
SELECT order_id,
       CAST(REGEXP_REPLACE(NULLIF(TRIM(amount),''), '[¥￥,]', '') AS DECIMAL(18,2)),
       msg_seq,
       CURRENT_TIMESTAMP
FROM probe_src;
