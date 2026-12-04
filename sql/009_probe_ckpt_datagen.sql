SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'ckpt_probe_datagen';
SET 'state.checkpoints.dir' = 'file:///tmp/ckpt_dg';

-- 判决实验：源换成 datagen（不碰 Kafka），sink 仍是 Paimon(SeaweedFS)。
-- 若 checkpoint 耗时仍 ~2000ms → 跟 Kafka 源无关，问题在 Paimon sink 或框架本身。
-- 若掉到几十 ms → 2 秒是 Kafka 源（SourceCoordinator / offset 提交）贡献的。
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

CREATE TEMPORARY TABLE dg_src (
  order_id STRING,
  amount   STRING,
  msg_seq  BIGINT
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '5000',
  'number-of-rows' = '100000000',
  'fields.order_id.length' = '15',
  'fields.amount.length' = '6',
  'fields.msg_seq.kind' = 'sequence',
  'fields.msg_seq.start' = '1',
  'fields.msg_seq.end' = '100000000'
);

DROP TABLE IF EXISTS ckpt_dg_sink;
CREATE TABLE ckpt_dg_sink (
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

INSERT INTO ckpt_dg_sink
SELECT order_id,
       CAST(amount AS DECIMAL(18,2)),
       msg_seq,
       CURRENT_TIMESTAMP
FROM dg_src;
