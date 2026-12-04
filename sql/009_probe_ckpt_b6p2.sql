SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'ckpt_probe_b6p2';
SET 'state.checkpoints.dir' = 'file:///tmp/ckpt_b6p2';

-- 对照实验七：bucket=6，sink.parallelism=2。
-- 已有四组：b3p1→72ms / b3p2→1040ms / b3p3→2045ms / b1p3→38ms
-- 两个竞争模型都能解释上面四组：
--   模型 A「按写入者算」：代价 = 1000ms × (真的持有数据要 commit 的 subtask 数 - 1)
--   模型 B「按 bucket 算」：代价 = 1000ms × (bucket 数占用的锁 - 1)
-- b6p2 可判决：模型 A 预测 2 个写入者 → ~1040ms；
--             模型 B 预测 6 个 bucket 更拥挤 → 明显高于 1040ms。
-- 治理含义不同：A 意味着「并行度 == 实际写入者数」就够；
--              B 意味着「bucket 数也必须压下来」，小表就该 bucket=并行度。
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

CREATE TEMPORARY TABLE b6_src (
  order_id   STRING,
  amount     STRING,
  msg_seq    BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'pt_probe',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'ckpt_probe_b6p2',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false',
  'json.fail-on-missing-field' = 'false'
);

DROP TABLE IF EXISTS ckpt_b6p2_sink;
CREATE TABLE ckpt_b6p2_sink (
  order_id STRING,
  amount   DECIMAL(18,2),
  msg_seq  BIGINT,
  sink_ts  TIMESTAMP(3)
) WITH (
  'bucket' = '6',
  'bucket-key' = 'order_id',
  'snapshot.time-retained' = '1 h',
  'sink.parallelism' = '2'
);

INSERT INTO ckpt_b6p2_sink
SELECT order_id,
       CAST(REGEXP_REPLACE(NULLIF(TRIM(amount),''), '[¥￥,]', '') AS DECIMAL(18,2)),
       msg_seq,
       CURRENT_TIMESTAMP
FROM b6_src;
