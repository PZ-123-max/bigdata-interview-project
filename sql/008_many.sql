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

-- 60 次独立提交，模拟流作业连续 60 次 checkpoint。
-- Paimon 每次提交都会落一批新文件，这就是小文件的产生机制。
-- 开了 table.dml-sync，否则 60 个作业同时提交会把 4 个 slot 挤爆。
DROP TABLE IF EXISTS s008_many;

CREATE TABLE s008_many (
  id  INT,
  amt DECIMAL(18,2),
  tag STRING
) WITH (
  'bucket' = '2',
  'bucket-key' = 'id',
  'snapshot.time-retained' = '3 h'
);

-- 第 1/60 次提交：id 1..3344（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_000 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '1',
  'fields.id.end' = '3344'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_000;

-- 第 2/60 次提交：id 3345..6688（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_001 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '3345',
  'fields.id.end' = '6688'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_001;

-- 第 3/60 次提交：id 6689..10032（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_002 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '6689',
  'fields.id.end' = '10032'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_002;

-- 第 4/60 次提交：id 10033..13376（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_003 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '10033',
  'fields.id.end' = '13376'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_003;

-- 第 5/60 次提交：id 13377..16720（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_004 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '13377',
  'fields.id.end' = '16720'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_004;

-- 第 6/60 次提交：id 16721..20064（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_005 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '16721',
  'fields.id.end' = '20064'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_005;

-- 第 7/60 次提交：id 20065..23408（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_006 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '20065',
  'fields.id.end' = '23408'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_006;

-- 第 8/60 次提交：id 23409..26752（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_007 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '23409',
  'fields.id.end' = '26752'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_007;

-- 第 9/60 次提交：id 26753..30096（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_008 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '26753',
  'fields.id.end' = '30096'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_008;

-- 第 10/60 次提交：id 30097..33440（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_009 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '30097',
  'fields.id.end' = '33440'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_009;

-- 第 11/60 次提交：id 33441..36784（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_010 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '33441',
  'fields.id.end' = '36784'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_010;

-- 第 12/60 次提交：id 36785..40128（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_011 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '36785',
  'fields.id.end' = '40128'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_011;

-- 第 13/60 次提交：id 40129..43472（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_012 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '40129',
  'fields.id.end' = '43472'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_012;

-- 第 14/60 次提交：id 43473..46816（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_013 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '43473',
  'fields.id.end' = '46816'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_013;

-- 第 15/60 次提交：id 46817..50160（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_014 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '46817',
  'fields.id.end' = '50160'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_014;

-- 第 16/60 次提交：id 50161..53504（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_015 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '50161',
  'fields.id.end' = '53504'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_015;

-- 第 17/60 次提交：id 53505..56848（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_016 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '53505',
  'fields.id.end' = '56848'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_016;

-- 第 18/60 次提交：id 56849..60192（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_017 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '56849',
  'fields.id.end' = '60192'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_017;

-- 第 19/60 次提交：id 60193..63536（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_018 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '60193',
  'fields.id.end' = '63536'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_018;

-- 第 20/60 次提交：id 63537..66880（3344 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_019 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3344',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '63537',
  'fields.id.end' = '66880'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_019;

-- 第 21/60 次提交：id 66881..70223（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_020 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '66881',
  'fields.id.end' = '70223'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_020;

-- 第 22/60 次提交：id 70224..73566（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_021 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '70224',
  'fields.id.end' = '73566'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_021;

-- 第 23/60 次提交：id 73567..76909（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_022 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '73567',
  'fields.id.end' = '76909'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_022;

-- 第 24/60 次提交：id 76910..80252（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_023 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '76910',
  'fields.id.end' = '80252'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_023;

-- 第 25/60 次提交：id 80253..83595（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_024 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '80253',
  'fields.id.end' = '83595'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_024;

-- 第 26/60 次提交：id 83596..86938（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_025 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '83596',
  'fields.id.end' = '86938'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_025;

-- 第 27/60 次提交：id 86939..90281（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_026 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '86939',
  'fields.id.end' = '90281'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_026;

-- 第 28/60 次提交：id 90282..93624（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_027 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '90282',
  'fields.id.end' = '93624'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_027;

-- 第 29/60 次提交：id 93625..96967（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_028 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '93625',
  'fields.id.end' = '96967'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_028;

-- 第 30/60 次提交：id 96968..100310（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_029 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '96968',
  'fields.id.end' = '100310'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_029;

-- 第 31/60 次提交：id 100311..103653（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_030 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '100311',
  'fields.id.end' = '103653'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_030;

-- 第 32/60 次提交：id 103654..106996（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_031 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '103654',
  'fields.id.end' = '106996'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_031;

-- 第 33/60 次提交：id 106997..110339（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_032 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '106997',
  'fields.id.end' = '110339'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_032;

-- 第 34/60 次提交：id 110340..113682（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_033 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '110340',
  'fields.id.end' = '113682'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_033;

-- 第 35/60 次提交：id 113683..117025（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_034 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '113683',
  'fields.id.end' = '117025'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_034;

-- 第 36/60 次提交：id 117026..120368（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_035 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '117026',
  'fields.id.end' = '120368'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_035;

-- 第 37/60 次提交：id 120369..123711（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_036 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '120369',
  'fields.id.end' = '123711'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_036;

-- 第 38/60 次提交：id 123712..127054（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_037 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '123712',
  'fields.id.end' = '127054'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_037;

-- 第 39/60 次提交：id 127055..130397（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_038 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '127055',
  'fields.id.end' = '130397'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_038;

-- 第 40/60 次提交：id 130398..133740（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_039 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '130398',
  'fields.id.end' = '133740'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_039;

-- 第 41/60 次提交：id 133741..137083（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_040 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '133741',
  'fields.id.end' = '137083'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_040;

-- 第 42/60 次提交：id 137084..140426（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_041 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '137084',
  'fields.id.end' = '140426'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_041;

-- 第 43/60 次提交：id 140427..143769（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_042 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '140427',
  'fields.id.end' = '143769'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_042;

-- 第 44/60 次提交：id 143770..147112（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_043 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '143770',
  'fields.id.end' = '147112'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_043;

-- 第 45/60 次提交：id 147113..150455（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_044 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '147113',
  'fields.id.end' = '150455'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_044;

-- 第 46/60 次提交：id 150456..153798（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_045 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '150456',
  'fields.id.end' = '153798'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_045;

-- 第 47/60 次提交：id 153799..157141（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_046 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '153799',
  'fields.id.end' = '157141'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_046;

-- 第 48/60 次提交：id 157142..160484（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_047 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '157142',
  'fields.id.end' = '160484'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_047;

-- 第 49/60 次提交：id 160485..163827（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_048 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '160485',
  'fields.id.end' = '163827'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_048;

-- 第 50/60 次提交：id 163828..167170（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_049 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '163828',
  'fields.id.end' = '167170'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_049;

-- 第 51/60 次提交：id 167171..170513（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_050 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '167171',
  'fields.id.end' = '170513'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_050;

-- 第 52/60 次提交：id 170514..173856（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_051 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '170514',
  'fields.id.end' = '173856'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_051;

-- 第 53/60 次提交：id 173857..177199（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_052 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '173857',
  'fields.id.end' = '177199'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_052;

-- 第 54/60 次提交：id 177200..180542（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_053 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '177200',
  'fields.id.end' = '180542'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_053;

-- 第 55/60 次提交：id 180543..183885（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_054 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '180543',
  'fields.id.end' = '183885'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_054;

-- 第 56/60 次提交：id 183886..187228（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_055 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '183886',
  'fields.id.end' = '187228'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_055;

-- 第 57/60 次提交：id 187229..190571（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_056 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '187229',
  'fields.id.end' = '190571'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_056;

-- 第 58/60 次提交：id 190572..193914（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_057 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '190572',
  'fields.id.end' = '193914'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_057;

-- 第 59/60 次提交：id 193915..197257（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_058 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '193915',
  'fields.id.end' = '197257'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_058;

-- 第 60/60 次提交：id 197258..200600（3343 行）
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE dg_s008_many_059 (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '3343',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '197258',
  'fields.id.end' = '200600'
);
INSERT INTO s008_many
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'many' AS tag
FROM dg_s008_many_059;

-- 自洽校验：必须和 s008_few 给出完全相同的 cnt / total
SELECT COUNT(*) AS cnt, SUM(amt) AS total FROM s008_many;
