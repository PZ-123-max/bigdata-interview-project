-- 008 小文件实验（自动生成，别手改——改 scripts/008_gen_sql.py）
--
-- 这个文件对应「写入方式」这一个变量，数据总量与另一份完全相同。
-- 生成命令见文件末尾。
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'table.dml-sync' = 'true';
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '2';

CREATE CATALOG paimon WITH (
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

-- 先清掉上一轮的产物，保证可重复跑
DROP TABLE IF EXISTS s008_few;

-- datagen 源表：sequence 模式精确产出 rows 行，id 从 1 到 rows
-- 必须是 TEMPORARY：Paimon catalog 只收 paimon 表，建非 paimon 表会报
-- CatalogException: Paimon Catalog only supports paimon tables, but you specify 'connector'= 'datagen'
CREATE TEMPORARY TABLE dg_all (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '200600',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '1',
  'fields.id.end' = '200600'
);

CREATE TABLE s008_few (
  id  INT,
  amt DECIMAL(18,2),
  tag STRING
) WITH (
  'bucket' = '2',
  'bucket-key' = 'id',
  'snapshot.time-retained' = '3 h'
);

-- 一次提交：理想情况下只有 bucket 数 × 并行度 个文件
INSERT INTO s008_few
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'few' AS tag
FROM dg_all;

-- 自洽校验：行数与金额，两条写入路径必须给出同一个数
SELECT COUNT(*) AS cnt, SUM(amt) AS total FROM s008_few;
