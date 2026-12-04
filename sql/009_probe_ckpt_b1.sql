SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'ckpt_probe_b1';
SET 'state.checkpoints.dir' = 'file:///tmp/ckpt_b1';

-- 对照实验五：bucket 从 3 降到 1，sink.parallelism 保持 3。
-- p=1→72ms / p=2→1040ms / p=3→2045ms，退避次数 = 并行度-1，每次整 1000ms。
-- 现在要区分冲突粒度：
--   A 若是「表级锁」：3 个 subtask 抢一张表的 commit 锁，bucket 数无关 → 仍是 ~2045ms。
--   B 若是「per-bucket 锁」：只剩 1 个 bucket → 只有 1 个 subtask 真正持有 bucket，
--      其余空转不 commit → checkpoint 掉回几十 ms。
-- 这个区别决定治理手段：表级锁只能降并行度，per-bucket 锁可以靠 bucket 数与并行度对齐。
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

CREATE TEMPORARY TABLE b1_src (
  order_id   STRING,
  amount     STRING,
  msg_seq    BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'pt_probe',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'ckpt_probe_b1',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false',
  'json.fail-on-missing-field' = 'false'
);

DROP TABLE IF EXISTS ckpt_b1_sink;
CREATE TABLE ckpt_b1_sink (
  order_id STRING,
  amount   DECIMAL(18,2),
  msg_seq  BIGINT,
  sink_ts  TIMESTAMP(3)
) WITH (
  'bucket' = '1',
  'bucket-key' = 'order_id',
  'snapshot.time-retained' = '1 h',
  'sink.parallelism' = '3'
);

INSERT INTO ckpt_b1_sink
SELECT order_id,
       CAST(REGEXP_REPLACE(NULLIF(TRIM(amount),''), '[¥￥,]', '') AS DECIMAL(18,2)),
       msg_seq,
       CURRENT_TIMESTAMP
FROM b1_src;
