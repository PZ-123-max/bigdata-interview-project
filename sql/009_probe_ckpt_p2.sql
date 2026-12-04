SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'ckpt_probe_p2';
SET 'state.checkpoints.dir' = 'file:///tmp/ckpt_p2';

-- 对照实验四：sink.parallelism = 2。
-- p=1 → 72ms，p=3 → 2045ms。补 p=2 判断是线性还是阈值效应：
--   若 p=2 ≈ 1043ms（1×1000+43），说明每次并发冲突退避 1 秒、退避次数 = 并行度-1；
--   若 p=2 ≈ 72ms，说明 p=2 还能一次抢到，p=3 才冲突。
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

CREATE TEMPORARY TABLE p2_src (
  order_id   STRING,
  amount     STRING,
  msg_seq    BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'pt_probe',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'ckpt_probe_p2',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false',
  'json.fail-on-missing-field' = 'false'
);

DROP TABLE IF EXISTS ckpt_p2_sink;
CREATE TABLE ckpt_p2_sink (
  order_id STRING,
  amount   DECIMAL(18,2),
  msg_seq  BIGINT,
  sink_ts  TIMESTAMP(3)
) WITH (
  'bucket' = '3',
  'bucket-key' = 'order_id',
  'snapshot.time-retained' = '1 h',
  'sink.parallelism' = '2'
);

INSERT INTO ckpt_p2_sink
SELECT order_id,
       CAST(REGEXP_REPLACE(NULLIF(TRIM(amount),''), '[¥￥,]', '') AS DECIMAL(18,2)),
       msg_seq,
       CURRENT_TIMESTAMP
FROM p2_src;
