#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
008 小文件实验 —— 生成两套对照 SQL。

设计：同一个数据集（200,600 行），两种写入方式：
  A. s008_few  —— 一次 INSERT 写入全部 200,600 行
  B. s008_many —— 拆成 60 次 INSERT，每次 ~3,343 行（模拟 60 次 checkpoint）

数据总量完全相同，唯一的变量是「提交次数」，也就是文件数。
这样读取代价的差异只能来自文件数，不会被数据量混淆。

为什么用 datagen 而不是 Kafka：
  datagen 的 sequence 字段能精确控制行数，速率也能控，还不用写生产者循环。
  数据由 id 确定性派生（amt = id % 1000 / 7），所以两张表内容严格一致，
  可以拿 SUM(amt) 交叉验证——这点很关键，不然「变慢了」可能只是数据不同。

产出：
  sql/008_few.sql   一次写入
  sql/008_many.sql  60 次写入

用法：
  python scripts/008_gen_sql.py
  python scripts/008_gen_sql.py --rows 200600 --batches 60
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "sql"

# ---- 两张表必须完全一样的 DDL，只有表名不同 --------------------------------
TABLE_TMPL = """\
CREATE TABLE {name} (
  id  INT,
  amt DECIMAL(18,2),
  tag STRING
) WITH (
  'bucket' = '2',
  'bucket-key' = 'id',
  'snapshot.time-retained' = '3 h'
);"""

# ---- 一次写入版：一个 datagen 源，覆盖 [1, rows] ----------------------------
FEW_INSERT = """\
INSERT INTO {dest}
SELECT id, CAST(MOD(id, 100000) AS DECIMAL(18,2)) AS amt, 'few' AS tag
FROM dg_all;"""


def header(parallelism: int, dml_sync: bool = False) -> str:
    """每个 .sql 必须自足（sql-client 每次 session 都是新的）。

    dml_sync=True 时加 table.dml-sync，让每条 INSERT 同步执行完再走下一条。
    不加的话 60 条 INSERT 会同时提交 60 个作业，4 个 slot 直接挤爆，
    而且文件产生的先后顺序也不可控——测出来的文件数没有意义。
    """
    sync_line = "SET 'table.dml-sync' = 'true';\n" if dml_sync else ""
    return f"""\
-- 008 小文件实验（自动生成，别手改——改 scripts/008_gen_sql.py）
--
-- 这个文件对应「写入方式」这一个变量，数据总量与另一份完全相同。
-- 生成命令见文件末尾。
SET 'sql-client.execution.result-mode' = 'TABLEAU';
{sync_line}SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '{parallelism}';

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
"""


def gen_few(rows: int, parallelism: int) -> str:
    parts = [header(parallelism, dml_sync=True)]
    parts.append("-- 先清掉上一轮的产物，保证可重复跑")
    parts.append("DROP TABLE IF EXISTS s008_few;")
    parts.append("")
    parts.append("-- datagen 源表：sequence 模式精确产出 rows 行，id 从 1 到 rows")
    parts.append(f"""\
-- 必须是 TEMPORARY：Paimon catalog 只收 paimon 表，建非 paimon 表会报
-- CatalogException: Paimon Catalog only supports paimon tables, but you specify 'connector'= 'datagen'
CREATE TEMPORARY TABLE dg_all (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '{rows}',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '1',
  'fields.id.end' = '{rows}'
);""")
    parts.append("")
    parts.append(TABLE_TMPL.format(name="s008_few"))
    parts.append("")
    parts.append("-- 一次提交：理想情况下只有 bucket 数 × 并行度 个文件")
    parts.append(FEW_INSERT.format(dest="s008_few"))
    parts.append("")
    parts.append("-- 自洽校验：行数与金额，两条写入路径必须给出同一个数")
    parts.append("SELECT COUNT(*) AS cnt, SUM(amt) AS total FROM s008_few;")
    return "\n".join(parts) + "\n"


def gen_many(rows: int, batches: int, parallelism: int, table: str = "s008_many") -> str:
    """生成「拆成 batches 次提交」的 SQL。table 名可改，以便同一数据量下做多档对照。"""
    base, extra = divmod(rows, batches)
    parts = [header(parallelism, dml_sync=True)]
    parts.append(f"""\
-- {batches} 次独立提交，模拟流作业连续 {batches} 次 checkpoint。
-- Paimon 每次提交都会落一批新文件，这就是小文件的产生机制。
-- 开了 table.dml-sync，否则 {batches} 个作业同时提交会把 4 个 slot 挤爆。""")
    parts.append(f"DROP TABLE IF EXISTS {table};")
    parts.append("")
    parts.append(TABLE_TMPL.format(name=table))
    parts.append("")

    cur = 1
    for i in range(batches):
        n = base + (1 if i < extra else 0)
        lo, hi = cur, cur + n - 1
        cur = hi + 1
        src = f"dg_{table}_{i:03d}"
        parts.append(f"-- 第 {i + 1}/{batches} 次提交：id {lo}..{hi}（{n} 行）")
        parts.append(f"""\
-- TEMPORARY：理由同 dg_all，Paimon catalog 不收非 paimon 表
CREATE TEMPORARY TABLE {src} (
  id INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '{n}',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '{lo}',
  'fields.id.end' = '{hi}'
);""")
        parts.append(FEW_INSERT.replace("'few'", "'many'").format(dest=table)
                     .replace("FROM dg_all;", f"FROM {src};"))
        parts.append("")

    parts.append(f"-- 自洽校验：必须和 s008_few 给出完全相同的 cnt / total")
    parts.append(f"SELECT COUNT(*) AS cnt, SUM(amt) AS total FROM {table};")
    return "\n".join(parts) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=200600, help="总行数，默认 200600（= dwd_orders）")
    ap.add_argument("--batches", type=int, default=60, help="主对照拆成几次提交，默认 60")
    ap.add_argument("--extra-batches", default="240",
                    help="额外的批次数，逗号分隔（同一数据量下多档对照），默认 240")
    ap.add_argument("--parallelism", type=int, default=2, help="并行度，默认 2（TM 只有 4 slot）")
    args = ap.parse_args()

    if args.batches < 1:
        print("[FATAL] --batches 必须 >= 1", file=sys.stderr)
        return 2
    if args.rows < args.batches:
        print("[FATAL] --rows 必须 >= --batches，否则有一批是空提交", file=sys.stderr)
        return 2

    SQL_DIR.mkdir(parents=True, exist_ok=True)
    made: list[tuple[str, int, int]] = []   # (文件名, 批次, 行数)

    few = SQL_DIR / "008_few.sql"
    few.write_text(gen_few(args.rows, args.parallelism), encoding="utf-8", newline="\n")
    made.append((few.name, 1, args.rows))

    many = SQL_DIR / "008_many.sql"
    many.write_text(gen_many(args.rows, args.batches, args.parallelism),
                    encoding="utf-8", newline="\n")
    made.append((many.name, args.batches, args.rows))

    # 额外档位：表名带批次数，避免互相覆盖
    for token in str(args.extra_batches).split(","):
        token = token.strip()
        if not token:
            continue
        n = int(token)
        if n < 1 or args.rows < n:
            print(f"[WARN] 跳过 --extra-batches {n}（非法或行数不够）", file=sys.stderr)
            continue
        tbl = f"s008_b{n}"
        f = SQL_DIR / f"008_b{n}.sql"
        f.write_text(gen_many(args.rows, n, args.parallelism, table=tbl),
                     encoding="utf-8", newline="\n")
        made.append((f.name, n, args.rows))

    print(f"{'文件':<16} {'提交次数':>8} {'无文件数下界':>14}  说明")
    print("-" * 66)
    for name, n, rows in made:
        # 每次提交每个 bucket 至少 1 个 data 文件，所以下界 = 提交次数 × bucket 数
        lower = n * 2
        print(f"{name:<16} {n:>8} {lower:>14}  {rows:,} 行")
    print()
    print(f"  总行数 {args.rows:,}，所有档位的数据内容完全相同（amt 由 id 派生）")
    print(f"  并行度 {args.parallelism}，bucket 2 → 每次提交至少 2 个 data 文件")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
