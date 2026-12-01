SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '3';
CREATE CATALOG paimon WITH (
  'type' = 'paimon',
  'warehouse' = 's3://warehouse/',
  's3.endpoint' = 'http://seaweedfs:8333',
  's3.access-key' = 'admin',
  's3.secret-key' = 'admin12345',
  's3.path.style.access' = 'true'
);
USE CATALOG paimon;
USE lake;
DROP TABLE IF EXISTS probe_skew_t;
CREATE TABLE probe_skew_t (bkt INT, cnt BIGINT) WITH ('bucket' = '1', 'bucket-key' = 'bkt');
INSERT INTO probe_skew_t
SELECT CASE WHEN product_id % 6 = 0 THEN 0 ELSE 1 END AS bkt, COUNT(*) AS cnt
FROM dwd_orders GROUP BY CASE WHEN product_id % 6 = 0 THEN 0 ELSE 1 END;
