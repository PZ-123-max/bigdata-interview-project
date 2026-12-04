SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'ckpt_probe_r';
SET 'state.checkpoints.dir' = 'file:///tmp/ckpt_r';

-- 对照实验六：bucket=3 + sink.parallelism=3（最坏那组），但把 commit 重试的退避时间压小。
-- 若 checkpoint 从 ~2045ms 掉到几十 ms，说明 1000ms 是可配的重试退避，
-- 生产上真正的解法不是降并行度，而是「并行度与 bucket 数对齐 + 压小退避」。
-- 若建表直接报 Unsupported options，那就是这个版本没有这些参数，只能靠对齐 bucket。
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

CREATE TEMPORARY TABLE r_src (
  order_id   STRING,
  amount     STRING,
  msg_seq    BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'pt_probe',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'ckpt_probe_r',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false',
  'json.fail-on-missing-field' = 'false'
);

DROP TABLE IF EXISTS ckpt_r_sink;
CREATE TABLE ckpt_r_sink (
  order_id STRING,
  amount   DECIMAL(18,2),
  msg_seq  BIGINT,
  sink_ts  TIMESTAMP(3)
) WITH (
  'bucket' = '3',
  'bucket-key' = 'order_id',
  'snapshot.time-retained' = '1 h',
  'sink.parallelism' = '3',
  'commit.retry.num-retries' = '10',
  'commit.retry.min-wait' = '50 ms',
  'commit.retry.max-wait' = '200 ms'
);

INSERT INTO ckpt_r_sink
SELECT order_id,
       CAST(REGEXP_REPLACE(NULLIF(TRIM(amount),''), '[¥￥,]', '') AS DECIMAL(18,2)),
       msg_seq,
       CURRENT_TIMESTAMP
FROM r_src;
