SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'ckpt_probe_p1';
SET 'state.checkpoints.dir' = 'file:///tmp/ckpt_p1';

-- 判决实验三：sink 并行度从 3 降到 1，其它一切不变。
-- 假设：2045ms = 2×1000ms 的 commit 冲突重试退避。
-- 3 个 sink subtask 同时 commit 同一张表 → 冲突 → sleep(1000) 重试。
-- 若降到 1 后 checkpoint 掉到几十 ms，假设成立；
-- 若仍是 ~2000ms，则与并发 commit 无关。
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

CREATE TEMPORARY TABLE p1_src (
  order_id   STRING,
  amount     STRING,
  msg_seq    BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'pt_probe',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'ckpt_probe_p1',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false',
  'json.fail-on-missing-field' = 'false'
);

DROP TABLE IF EXISTS ckpt_p1_sink;
CREATE TABLE ckpt_p1_sink (
  order_id STRING,
  amount   DECIMAL(18,2),
  msg_seq  BIGINT,
  sink_ts  TIMESTAMP(3)
) WITH (
  'bucket' = '3',
  'bucket-key' = 'order_id',
  'snapshot.time-retained' = '1 h',
  'sink.parallelism' = '1'
);

INSERT INTO ckpt_p1_sink
SELECT order_id,
       CAST(REGEXP_REPLACE(NULLIF(TRIM(amount),''), '[¥￥,]', '') AS DECIMAL(18,2)),
       msg_seq,
       CURRENT_TIMESTAMP
FROM p1_src;
