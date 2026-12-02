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

-- 240 次独立提交，模拟流作业连续 240 次 checkpoint。
-- Paimon 每次提交都会落一批新文件，这就是小文件的产生机制。
-- 开了 table.dml-sync，否则 240 个作业同时提交会把 4 个 slot 挤爆。
DROP TABLE IF EXISTS s008_b240;

CREATE TABLE s008_b240 (
  id  INT,
  amt DECIMAL(18,2),
  tag STRING
) WITH (
  'bucket' = '2',
  'bucket-key' = 'id',
  'snapshot.time-retained' = '3 h'
);

-- 第 1/240 次提交：id 1..836（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_000 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '1',
  'fields.id.end' = '836'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_000;

-- 第 2/240 次提交：id 837..1672（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_001 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '837',
  'fields.id.end' = '1672'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_001;

-- 第 3/240 次提交：id 1673..2508（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_002 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '1673',
  'fields.id.end' = '2508'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_002;

-- 第 4/240 次提交：id 2509..3344（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_003 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '2509',
  'fields.id.end' = '3344'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_003;

-- 第 5/240 次提交：id 3345..4180（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_004 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '3345',
  'fields.id.end' = '4180'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_004;

-- 第 6/240 次提交：id 4181..5016（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_005 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '4181',
  'fields.id.end' = '5016'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_005;

-- 第 7/240 次提交：id 5017..5852（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_006 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '5017',
  'fields.id.end' = '5852'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_006;

-- 第 8/240 次提交：id 5853..6688（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_007 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '5853',
  'fields.id.end' = '6688'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_007;

-- 第 9/240 次提交：id 6689..7524（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_008 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '6689',
  'fields.id.end' = '7524'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_008;

-- 第 10/240 次提交：id 7525..8360（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_009 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '7525',
  'fields.id.end' = '8360'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_009;

-- 第 11/240 次提交：id 8361..9196（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_010 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '8361',
  'fields.id.end' = '9196'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_010;

-- 第 12/240 次提交：id 9197..10032（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_011 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '9197',
  'fields.id.end' = '10032'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_011;

-- 第 13/240 次提交：id 10033..10868（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_012 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '10033',
  'fields.id.end' = '10868'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_012;

-- 第 14/240 次提交：id 10869..11704（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_013 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '10869',
  'fields.id.end' = '11704'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_013;

-- 第 15/240 次提交：id 11705..12540（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_014 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '11705',
  'fields.id.end' = '12540'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_014;

-- 第 16/240 次提交：id 12541..13376（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_015 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '12541',
  'fields.id.end' = '13376'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_015;

-- 第 17/240 次提交：id 13377..14212（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_016 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '13377',
  'fields.id.end' = '14212'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_016;

-- 第 18/240 次提交：id 14213..15048（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_017 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '14213',
  'fields.id.end' = '15048'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_017;

-- 第 19/240 次提交：id 15049..15884（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_018 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '15049',
  'fields.id.end' = '15884'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_018;

-- 第 20/240 次提交：id 15885..16720（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_019 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '15885',
  'fields.id.end' = '16720'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_019;

-- 第 21/240 次提交：id 16721..17556（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_020 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '16721',
  'fields.id.end' = '17556'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_020;

-- 第 22/240 次提交：id 17557..18392（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_021 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '17557',
  'fields.id.end' = '18392'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_021;

-- 第 23/240 次提交：id 18393..19228（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_022 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '18393',
  'fields.id.end' = '19228'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_022;

-- 第 24/240 次提交：id 19229..20064（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_023 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '19229',
  'fields.id.end' = '20064'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_023;

-- 第 25/240 次提交：id 20065..20900（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_024 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '20065',
  'fields.id.end' = '20900'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_024;

-- 第 26/240 次提交：id 20901..21736（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_025 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '20901',
  'fields.id.end' = '21736'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_025;

-- 第 27/240 次提交：id 21737..22572（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_026 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '21737',
  'fields.id.end' = '22572'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_026;

-- 第 28/240 次提交：id 22573..23408（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_027 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '22573',
  'fields.id.end' = '23408'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_027;

-- 第 29/240 次提交：id 23409..24244（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_028 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '23409',
  'fields.id.end' = '24244'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_028;

-- 第 30/240 次提交：id 24245..25080（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_029 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '24245',
  'fields.id.end' = '25080'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_029;

-- 第 31/240 次提交：id 25081..25916（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_030 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '25081',
  'fields.id.end' = '25916'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_030;

-- 第 32/240 次提交：id 25917..26752（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_031 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '25917',
  'fields.id.end' = '26752'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_031;

-- 第 33/240 次提交：id 26753..27588（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_032 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '26753',
  'fields.id.end' = '27588'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_032;

-- 第 34/240 次提交：id 27589..28424（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_033 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '27589',
  'fields.id.end' = '28424'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_033;

-- 第 35/240 次提交：id 28425..29260（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_034 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '28425',
  'fields.id.end' = '29260'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_034;

-- 第 36/240 次提交：id 29261..30096（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_035 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '29261',
  'fields.id.end' = '30096'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_035;

-- 第 37/240 次提交：id 30097..30932（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_036 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '30097',
  'fields.id.end' = '30932'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_036;

-- 第 38/240 次提交：id 30933..31768（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_037 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '30933',
  'fields.id.end' = '31768'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_037;

-- 第 39/240 次提交：id 31769..32604（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_038 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '31769',
  'fields.id.end' = '32604'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_038;

-- 第 40/240 次提交：id 32605..33440（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_039 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '32605',
  'fields.id.end' = '33440'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_039;

-- 第 41/240 次提交：id 33441..34276（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_040 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '33441',
  'fields.id.end' = '34276'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_040;

-- 第 42/240 次提交：id 34277..35112（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_041 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '34277',
  'fields.id.end' = '35112'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_041;

-- 第 43/240 次提交：id 35113..35948（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_042 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '35113',
  'fields.id.end' = '35948'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_042;

-- 第 44/240 次提交：id 35949..36784（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_043 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '35949',
  'fields.id.end' = '36784'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_043;

-- 第 45/240 次提交：id 36785..37620（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_044 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '36785',
  'fields.id.end' = '37620'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_044;

-- 第 46/240 次提交：id 37621..38456（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_045 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '37621',
  'fields.id.end' = '38456'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_045;

-- 第 47/240 次提交：id 38457..39292（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_046 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '38457',
  'fields.id.end' = '39292'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_046;

-- 第 48/240 次提交：id 39293..40128（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_047 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '39293',
  'fields.id.end' = '40128'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_047;

-- 第 49/240 次提交：id 40129..40964（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_048 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '40129',
  'fields.id.end' = '40964'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_048;

-- 第 50/240 次提交：id 40965..41800（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_049 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '40965',
  'fields.id.end' = '41800'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_049;

-- 第 51/240 次提交：id 41801..42636（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_050 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '41801',
  'fields.id.end' = '42636'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_050;

-- 第 52/240 次提交：id 42637..43472（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_051 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '42637',
  'fields.id.end' = '43472'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_051;

-- 第 53/240 次提交：id 43473..44308（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_052 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '43473',
  'fields.id.end' = '44308'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_052;

-- 第 54/240 次提交：id 44309..45144（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_053 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '44309',
  'fields.id.end' = '45144'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_053;

-- 第 55/240 次提交：id 45145..45980（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_054 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '45145',
  'fields.id.end' = '45980'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_054;

-- 第 56/240 次提交：id 45981..46816（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_055 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '45981',
  'fields.id.end' = '46816'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_055;

-- 第 57/240 次提交：id 46817..47652（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_056 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '46817',
  'fields.id.end' = '47652'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_056;

-- 第 58/240 次提交：id 47653..48488（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_057 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '47653',
  'fields.id.end' = '48488'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_057;

-- 第 59/240 次提交：id 48489..49324（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_058 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '48489',
  'fields.id.end' = '49324'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_058;

-- 第 60/240 次提交：id 49325..50160（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_059 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '49325',
  'fields.id.end' = '50160'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_059;

-- 第 61/240 次提交：id 50161..50996（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_060 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '50161',
  'fields.id.end' = '50996'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_060;

-- 第 62/240 次提交：id 50997..51832（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_061 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '50997',
  'fields.id.end' = '51832'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_061;

-- 第 63/240 次提交：id 51833..52668（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_062 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '51833',
  'fields.id.end' = '52668'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_062;

-- 第 64/240 次提交：id 52669..53504（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_063 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '52669',
  'fields.id.end' = '53504'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_063;

-- 第 65/240 次提交：id 53505..54340（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_064 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '53505',
  'fields.id.end' = '54340'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_064;

-- 第 66/240 次提交：id 54341..55176（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_065 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '54341',
  'fields.id.end' = '55176'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_065;

-- 第 67/240 次提交：id 55177..56012（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_066 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '55177',
  'fields.id.end' = '56012'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_066;

-- 第 68/240 次提交：id 56013..56848（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_067 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '56013',
  'fields.id.end' = '56848'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_067;

-- 第 69/240 次提交：id 56849..57684（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_068 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '56849',
  'fields.id.end' = '57684'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_068;

-- 第 70/240 次提交：id 57685..58520（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_069 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '57685',
  'fields.id.end' = '58520'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_069;

-- 第 71/240 次提交：id 58521..59356（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_070 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '58521',
  'fields.id.end' = '59356'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_070;

-- 第 72/240 次提交：id 59357..60192（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_071 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '59357',
  'fields.id.end' = '60192'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_071;

-- 第 73/240 次提交：id 60193..61028（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_072 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '60193',
  'fields.id.end' = '61028'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_072;

-- 第 74/240 次提交：id 61029..61864（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_073 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '61029',
  'fields.id.end' = '61864'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_073;

-- 第 75/240 次提交：id 61865..62700（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_074 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '61865',
  'fields.id.end' = '62700'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_074;

-- 第 76/240 次提交：id 62701..63536（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_075 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '62701',
  'fields.id.end' = '63536'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_075;

-- 第 77/240 次提交：id 63537..64372（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_076 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '63537',
  'fields.id.end' = '64372'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_076;

-- 第 78/240 次提交：id 64373..65208（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_077 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '64373',
  'fields.id.end' = '65208'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_077;

-- 第 79/240 次提交：id 65209..66044（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_078 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '65209',
  'fields.id.end' = '66044'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_078;

-- 第 80/240 次提交：id 66045..66880（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_079 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '66045',
  'fields.id.end' = '66880'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_079;

-- 第 81/240 次提交：id 66881..67716（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_080 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '66881',
  'fields.id.end' = '67716'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_080;

-- 第 82/240 次提交：id 67717..68552（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_081 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '67717',
  'fields.id.end' = '68552'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_081;

-- 第 83/240 次提交：id 68553..69388（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_082 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '68553',
  'fields.id.end' = '69388'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_082;

-- 第 84/240 次提交：id 69389..70224（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_083 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '69389',
  'fields.id.end' = '70224'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_083;

-- 第 85/240 次提交：id 70225..71060（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_084 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '70225',
  'fields.id.end' = '71060'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_084;

-- 第 86/240 次提交：id 71061..71896（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_085 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '71061',
  'fields.id.end' = '71896'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_085;

-- 第 87/240 次提交：id 71897..72732（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_086 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '71897',
  'fields.id.end' = '72732'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_086;

-- 第 88/240 次提交：id 72733..73568（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_087 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '72733',
  'fields.id.end' = '73568'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_087;

-- 第 89/240 次提交：id 73569..74404（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_088 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '73569',
  'fields.id.end' = '74404'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_088;

-- 第 90/240 次提交：id 74405..75240（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_089 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '74405',
  'fields.id.end' = '75240'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_089;

-- 第 91/240 次提交：id 75241..76076（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_090 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '75241',
  'fields.id.end' = '76076'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_090;

-- 第 92/240 次提交：id 76077..76912（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_091 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '76077',
  'fields.id.end' = '76912'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_091;

-- 第 93/240 次提交：id 76913..77748（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_092 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '76913',
  'fields.id.end' = '77748'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_092;

-- 第 94/240 次提交：id 77749..78584（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_093 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '77749',
  'fields.id.end' = '78584'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_093;

-- 第 95/240 次提交：id 78585..79420（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_094 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '78585',
  'fields.id.end' = '79420'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_094;

-- 第 96/240 次提交：id 79421..80256（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_095 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '79421',
  'fields.id.end' = '80256'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_095;

-- 第 97/240 次提交：id 80257..81092（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_096 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '80257',
  'fields.id.end' = '81092'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_096;

-- 第 98/240 次提交：id 81093..81928（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_097 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '81093',
  'fields.id.end' = '81928'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_097;

-- 第 99/240 次提交：id 81929..82764（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_098 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '81929',
  'fields.id.end' = '82764'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_098;

-- 第 100/240 次提交：id 82765..83600（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_099 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '82765',
  'fields.id.end' = '83600'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_099;

-- 第 101/240 次提交：id 83601..84436（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_100 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '83601',
  'fields.id.end' = '84436'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_100;

-- 第 102/240 次提交：id 84437..85272（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_101 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '84437',
  'fields.id.end' = '85272'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_101;

-- 第 103/240 次提交：id 85273..86108（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_102 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '85273',
  'fields.id.end' = '86108'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_102;

-- 第 104/240 次提交：id 86109..86944（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_103 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '86109',
  'fields.id.end' = '86944'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_103;

-- 第 105/240 次提交：id 86945..87780（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_104 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '86945',
  'fields.id.end' = '87780'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_104;

-- 第 106/240 次提交：id 87781..88616（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_105 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '87781',
  'fields.id.end' = '88616'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_105;

-- 第 107/240 次提交：id 88617..89452（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_106 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '88617',
  'fields.id.end' = '89452'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_106;

-- 第 108/240 次提交：id 89453..90288（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_107 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '89453',
  'fields.id.end' = '90288'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_107;

-- 第 109/240 次提交：id 90289..91124（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_108 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '90289',
  'fields.id.end' = '91124'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_108;

-- 第 110/240 次提交：id 91125..91960（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_109 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '91125',
  'fields.id.end' = '91960'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_109;

-- 第 111/240 次提交：id 91961..92796（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_110 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '91961',
  'fields.id.end' = '92796'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_110;

-- 第 112/240 次提交：id 92797..93632（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_111 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '92797',
  'fields.id.end' = '93632'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_111;

-- 第 113/240 次提交：id 93633..94468（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_112 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '93633',
  'fields.id.end' = '94468'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_112;

-- 第 114/240 次提交：id 94469..95304（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_113 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '94469',
  'fields.id.end' = '95304'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_113;

-- 第 115/240 次提交：id 95305..96140（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_114 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '95305',
  'fields.id.end' = '96140'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_114;

-- 第 116/240 次提交：id 96141..96976（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_115 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '96141',
  'fields.id.end' = '96976'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_115;

-- 第 117/240 次提交：id 96977..97812（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_116 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '96977',
  'fields.id.end' = '97812'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_116;

-- 第 118/240 次提交：id 97813..98648（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_117 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '97813',
  'fields.id.end' = '98648'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_117;

-- 第 119/240 次提交：id 98649..99484（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_118 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '98649',
  'fields.id.end' = '99484'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_118;

-- 第 120/240 次提交：id 99485..100320（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_119 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '99485',
  'fields.id.end' = '100320'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_119;

-- 第 121/240 次提交：id 100321..101156（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_120 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '100321',
  'fields.id.end' = '101156'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_120;

-- 第 122/240 次提交：id 101157..101992（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_121 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '101157',
  'fields.id.end' = '101992'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_121;

-- 第 123/240 次提交：id 101993..102828（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_122 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '101993',
  'fields.id.end' = '102828'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_122;

-- 第 124/240 次提交：id 102829..103664（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_123 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '102829',
  'fields.id.end' = '103664'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_123;

-- 第 125/240 次提交：id 103665..104500（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_124 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '103665',
  'fields.id.end' = '104500'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_124;

-- 第 126/240 次提交：id 104501..105336（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_125 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '104501',
  'fields.id.end' = '105336'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_125;

-- 第 127/240 次提交：id 105337..106172（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_126 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '105337',
  'fields.id.end' = '106172'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_126;

-- 第 128/240 次提交：id 106173..107008（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_127 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '106173',
  'fields.id.end' = '107008'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_127;

-- 第 129/240 次提交：id 107009..107844（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_128 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '107009',
  'fields.id.end' = '107844'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_128;

-- 第 130/240 次提交：id 107845..108680（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_129 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '107845',
  'fields.id.end' = '108680'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_129;

-- 第 131/240 次提交：id 108681..109516（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_130 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '108681',
  'fields.id.end' = '109516'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_130;

-- 第 132/240 次提交：id 109517..110352（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_131 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '109517',
  'fields.id.end' = '110352'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_131;

-- 第 133/240 次提交：id 110353..111188（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_132 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '110353',
  'fields.id.end' = '111188'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_132;

-- 第 134/240 次提交：id 111189..112024（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_133 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '111189',
  'fields.id.end' = '112024'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_133;

-- 第 135/240 次提交：id 112025..112860（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_134 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '112025',
  'fields.id.end' = '112860'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_134;

-- 第 136/240 次提交：id 112861..113696（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_135 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '112861',
  'fields.id.end' = '113696'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_135;

-- 第 137/240 次提交：id 113697..114532（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_136 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '113697',
  'fields.id.end' = '114532'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_136;

-- 第 138/240 次提交：id 114533..115368（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_137 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '114533',
  'fields.id.end' = '115368'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_137;

-- 第 139/240 次提交：id 115369..116204（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_138 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '115369',
  'fields.id.end' = '116204'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_138;

-- 第 140/240 次提交：id 116205..117040（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_139 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '116205',
  'fields.id.end' = '117040'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_139;

-- 第 141/240 次提交：id 117041..117876（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_140 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '117041',
  'fields.id.end' = '117876'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_140;

-- 第 142/240 次提交：id 117877..118712（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_141 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '117877',
  'fields.id.end' = '118712'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_141;

-- 第 143/240 次提交：id 118713..119548（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_142 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '118713',
  'fields.id.end' = '119548'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_142;

-- 第 144/240 次提交：id 119549..120384（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_143 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '119549',
  'fields.id.end' = '120384'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_143;

-- 第 145/240 次提交：id 120385..121220（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_144 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '120385',
  'fields.id.end' = '121220'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_144;

-- 第 146/240 次提交：id 121221..122056（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_145 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '121221',
  'fields.id.end' = '122056'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_145;

-- 第 147/240 次提交：id 122057..122892（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_146 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '122057',
  'fields.id.end' = '122892'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_146;

-- 第 148/240 次提交：id 122893..123728（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_147 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '122893',
  'fields.id.end' = '123728'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_147;

-- 第 149/240 次提交：id 123729..124564（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_148 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '123729',
  'fields.id.end' = '124564'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_148;

-- 第 150/240 次提交：id 124565..125400（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_149 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '124565',
  'fields.id.end' = '125400'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_149;

-- 第 151/240 次提交：id 125401..126236（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_150 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '125401',
  'fields.id.end' = '126236'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_150;

-- 第 152/240 次提交：id 126237..127072（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_151 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '126237',
  'fields.id.end' = '127072'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_151;

-- 第 153/240 次提交：id 127073..127908（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_152 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '127073',
  'fields.id.end' = '127908'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_152;

-- 第 154/240 次提交：id 127909..128744（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_153 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '127909',
  'fields.id.end' = '128744'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_153;

-- 第 155/240 次提交：id 128745..129580（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_154 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '128745',
  'fields.id.end' = '129580'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_154;

-- 第 156/240 次提交：id 129581..130416（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_155 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '129581',
  'fields.id.end' = '130416'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_155;

-- 第 157/240 次提交：id 130417..131252（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_156 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '130417',
  'fields.id.end' = '131252'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_156;

-- 第 158/240 次提交：id 131253..132088（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_157 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '131253',
  'fields.id.end' = '132088'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_157;

-- 第 159/240 次提交：id 132089..132924（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_158 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '132089',
  'fields.id.end' = '132924'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_158;

-- 第 160/240 次提交：id 132925..133760（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_159 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '132925',
  'fields.id.end' = '133760'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_159;

-- 第 161/240 次提交：id 133761..134596（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_160 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '133761',
  'fields.id.end' = '134596'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_160;

-- 第 162/240 次提交：id 134597..135432（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_161 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '134597',
  'fields.id.end' = '135432'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_161;

-- 第 163/240 次提交：id 135433..136268（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_162 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '135433',
  'fields.id.end' = '136268'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_162;

-- 第 164/240 次提交：id 136269..137104（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_163 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '136269',
  'fields.id.end' = '137104'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_163;

-- 第 165/240 次提交：id 137105..137940（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_164 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '137105',
  'fields.id.end' = '137940'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_164;

-- 第 166/240 次提交：id 137941..138776（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_165 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '137941',
  'fields.id.end' = '138776'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_165;

-- 第 167/240 次提交：id 138777..139612（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_166 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '138777',
  'fields.id.end' = '139612'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_166;

-- 第 168/240 次提交：id 139613..140448（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_167 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '139613',
  'fields.id.end' = '140448'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_167;

-- 第 169/240 次提交：id 140449..141284（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_168 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '140449',
  'fields.id.end' = '141284'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_168;

-- 第 170/240 次提交：id 141285..142120（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_169 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '141285',
  'fields.id.end' = '142120'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_169;

-- 第 171/240 次提交：id 142121..142956（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_170 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '142121',
  'fields.id.end' = '142956'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_170;

-- 第 172/240 次提交：id 142957..143792（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_171 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '142957',
  'fields.id.end' = '143792'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_171;

-- 第 173/240 次提交：id 143793..144628（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_172 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '143793',
  'fields.id.end' = '144628'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_172;

-- 第 174/240 次提交：id 144629..145464（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_173 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '144629',
  'fields.id.end' = '145464'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_173;

-- 第 175/240 次提交：id 145465..146300（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_174 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '145465',
  'fields.id.end' = '146300'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_174;

-- 第 176/240 次提交：id 146301..147136（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_175 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '146301',
  'fields.id.end' = '147136'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_175;

-- 第 177/240 次提交：id 147137..147972（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_176 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '147137',
  'fields.id.end' = '147972'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_176;

-- 第 178/240 次提交：id 147973..148808（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_177 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '147973',
  'fields.id.end' = '148808'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_177;

-- 第 179/240 次提交：id 148809..149644（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_178 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '148809',
  'fields.id.end' = '149644'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_178;

-- 第 180/240 次提交：id 149645..150480（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_179 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '149645',
  'fields.id.end' = '150480'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_179;

-- 第 181/240 次提交：id 150481..151316（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_180 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '150481',
  'fields.id.end' = '151316'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_180;

-- 第 182/240 次提交：id 151317..152152（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_181 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '151317',
  'fields.id.end' = '152152'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_181;

-- 第 183/240 次提交：id 152153..152988（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_182 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '152153',
  'fields.id.end' = '152988'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_182;

-- 第 184/240 次提交：id 152989..153824（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_183 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '152989',
  'fields.id.end' = '153824'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_183;

-- 第 185/240 次提交：id 153825..154660（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_184 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '153825',
  'fields.id.end' = '154660'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_184;

-- 第 186/240 次提交：id 154661..155496（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_185 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '154661',
  'fields.id.end' = '155496'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_185;

-- 第 187/240 次提交：id 155497..156332（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_186 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '155497',
  'fields.id.end' = '156332'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_186;

-- 第 188/240 次提交：id 156333..157168（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_187 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '156333',
  'fields.id.end' = '157168'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_187;

-- 第 189/240 次提交：id 157169..158004（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_188 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '157169',
  'fields.id.end' = '158004'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_188;

-- 第 190/240 次提交：id 158005..158840（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_189 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '158005',
  'fields.id.end' = '158840'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_189;

-- 第 191/240 次提交：id 158841..159676（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_190 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '158841',
  'fields.id.end' = '159676'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_190;

-- 第 192/240 次提交：id 159677..160512（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_191 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '159677',
  'fields.id.end' = '160512'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_191;

-- 第 193/240 次提交：id 160513..161348（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_192 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '160513',
  'fields.id.end' = '161348'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_192;

-- 第 194/240 次提交：id 161349..162184（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_193 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '161349',
  'fields.id.end' = '162184'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_193;

-- 第 195/240 次提交：id 162185..163020（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_194 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '162185',
  'fields.id.end' = '163020'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_194;

-- 第 196/240 次提交：id 163021..163856（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_195 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '163021',
  'fields.id.end' = '163856'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_195;

-- 第 197/240 次提交：id 163857..164692（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_196 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '163857',
  'fields.id.end' = '164692'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_196;

-- 第 198/240 次提交：id 164693..165528（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_197 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '164693',
  'fields.id.end' = '165528'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_197;

-- 第 199/240 次提交：id 165529..166364（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_198 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '165529',
  'fields.id.end' = '166364'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_198;

-- 第 200/240 次提交：id 166365..167200（836 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_199 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '836',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '166365',
  'fields.id.end' = '167200'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_199;

-- 第 201/240 次提交：id 167201..168035（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_200 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '167201',
  'fields.id.end' = '168035'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_200;

-- 第 202/240 次提交：id 168036..168870（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_201 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '168036',
  'fields.id.end' = '168870'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_201;

-- 第 203/240 次提交：id 168871..169705（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_202 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '168871',
  'fields.id.end' = '169705'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_202;

-- 第 204/240 次提交：id 169706..170540（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_203 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '169706',
  'fields.id.end' = '170540'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_203;

-- 第 205/240 次提交：id 170541..171375（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_204 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '170541',
  'fields.id.end' = '171375'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_204;

-- 第 206/240 次提交：id 171376..172210（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_205 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '171376',
  'fields.id.end' = '172210'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_205;

-- 第 207/240 次提交：id 172211..173045（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_206 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '172211',
  'fields.id.end' = '173045'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_206;

-- 第 208/240 次提交：id 173046..173880（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_207 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '173046',
  'fields.id.end' = '173880'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_207;

-- 第 209/240 次提交：id 173881..174715（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_208 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '173881',
  'fields.id.end' = '174715'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_208;

-- 第 210/240 次提交：id 174716..175550（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_209 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '174716',
  'fields.id.end' = '175550'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_209;

-- 第 211/240 次提交：id 175551..176385（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_210 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '175551',
  'fields.id.end' = '176385'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_210;

-- 第 212/240 次提交：id 176386..177220（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_211 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '176386',
  'fields.id.end' = '177220'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_211;

-- 第 213/240 次提交：id 177221..178055（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_212 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '177221',
  'fields.id.end' = '178055'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_212;

-- 第 214/240 次提交：id 178056..178890（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_213 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '178056',
  'fields.id.end' = '178890'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_213;

-- 第 215/240 次提交：id 178891..179725（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_214 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '178891',
  'fields.id.end' = '179725'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_214;

-- 第 216/240 次提交：id 179726..180560（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_215 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '179726',
  'fields.id.end' = '180560'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_215;

-- 第 217/240 次提交：id 180561..181395（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_216 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '180561',
  'fields.id.end' = '181395'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_216;

-- 第 218/240 次提交：id 181396..182230（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_217 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '181396',
  'fields.id.end' = '182230'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_217;

-- 第 219/240 次提交：id 182231..183065（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_218 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '182231',
  'fields.id.end' = '183065'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_218;

-- 第 220/240 次提交：id 183066..183900（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_219 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '183066',
  'fields.id.end' = '183900'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_219;

-- 第 221/240 次提交：id 183901..184735（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_220 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '183901',
  'fields.id.end' = '184735'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_220;

-- 第 222/240 次提交：id 184736..185570（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_221 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '184736',
  'fields.id.end' = '185570'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_221;

-- 第 223/240 次提交：id 185571..186405（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_222 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '185571',
  'fields.id.end' = '186405'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_222;

-- 第 224/240 次提交：id 186406..187240（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_223 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '186406',
  'fields.id.end' = '187240'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_223;

-- 第 225/240 次提交：id 187241..188075（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_224 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '187241',
  'fields.id.end' = '188075'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_224;

-- 第 226/240 次提交：id 188076..188910（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_225 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '188076',
  'fields.id.end' = '188910'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_225;

-- 第 227/240 次提交：id 188911..189745（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_226 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '188911',
  'fields.id.end' = '189745'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_226;

-- 第 228/240 次提交：id 189746..190580（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_227 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '189746',
  'fields.id.end' = '190580'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_227;

-- 第 229/240 次提交：id 190581..191415（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_228 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '190581',
  'fields.id.end' = '191415'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_228;

-- 第 230/240 次提交：id 191416..192250（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_229 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '191416',
  'fields.id.end' = '192250'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_229;

-- 第 231/240 次提交：id 192251..193085（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_230 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '192251',
  'fields.id.end' = '193085'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_230;

-- 第 232/240 次提交：id 193086..193920（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_231 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '193086',
  'fields.id.end' = '193920'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_231;

-- 第 233/240 次提交：id 193921..194755（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_232 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '193921',
  'fields.id.end' = '194755'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_232;

-- 第 234/240 次提交：id 194756..195590（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_233 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '194756',
  'fields.id.end' = '195590'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_233;

-- 第 235/240 次提交：id 195591..196425（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_234 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '195591',
  'fields.id.end' = '196425'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_234;

-- 第 236/240 次提交：id 196426..197260（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_235 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '196426',
  'fields.id.end' = '197260'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_235;

-- 第 237/240 次提交：id 197261..198095（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_236 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '197261',
  'fields.id.end' = '198095'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_236;

-- 第 238/240 次提交：id 198096..198930（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_237 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '198096',
  'fields.id.end' = '198930'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_237;

-- 第 239/240 次提交：id 198931..199765（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_238 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '198931',
  'fields.id.end' = '199765'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_238;

-- 第 240/240 次提交：id 199766..200600（835 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_b240_239 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '835',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '199766',
  'fields.id.end' = '200600'
);
INSERT INTO s008_b240
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_b240_239;

-- 自洽校验：必须和 s008_few 给出完全相同的 cnt / total
SELECT COUNT(*) AS cnt, SUM(amt) AS total FROM s008_b240;
