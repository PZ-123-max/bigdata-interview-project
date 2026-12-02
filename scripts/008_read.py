#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
008 小文件实验 —— 测读取代价。

对比 s008_few（2 个 data 文件）与 s008_many（148 个），
数据总量、内容完全相同，唯一变量是文件数。

三条查询，分别看不同的代价：
  Q1 全表 COUNT(*)      —— 只读元数据 + 文件 footer
  Q2 全表 SUM(amt)      —— 要读所有数据列，IO 总量相同
  Q3 按 id 过滤 + 小聚合（单行输出）—— 看文件多是否影响裁剪

## 三个时间，爬梳一下为什么只信中间那个

- **墙钟**：用户体验，但含 sql-client 的 JVM 启动（实测约 6.5 秒）。
  200,600 行这种量级下会把真实差异淹掉（两个表都在 6.7~7.7 秒）。
- **`row in set (X.XX seconds)`**：sql-client 自己打印的执行耗时，含作业提交 +
  执行 + 拉结果，但不含 JVM 启动。**这是主指标。**
- **Flink REST 的 `duration`**：只含作业执行。但 sql-client 的 batch SELECT
  不会打印 Job ID（只有 INSERT 会），拿不到。所以这一格留空，不编数。

Q3 实验（`docs/引擎对比.md` §4bis）已经踩过一次「只看墙钟得出无差别结论」，
这次一开始就把「执行耗时」单独抠出来。

产出：scripts/008_read_result.json
用法：
    python scripts/008_read.py --repeat 3
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "scripts" / "008_read_result.json"
JM = "lake-flink-jm"
REST = "http://localhost:8081"

HEADER = """\
SET 'sql-client.execution.result-mode' = 'TABLEAU';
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
USE lake;
"""

# 每条查询都保证输出很小（1 行或几行），避免结果集被 sql-client 截断
QUERIES = {
    "q1_count": "SELECT COUNT(*) AS v FROM {tbl};",
    "q2_sum": "SELECT SUM(amt) AS v FROM {tbl};",
    "q3_point": "SELECT COUNT(*) AS c, SUM(amt) AS s FROM {tbl} WHERE id BETWEEN 1000 AND 1100;",
}

JOB_ID_RE = re.compile(r"Job ID:\s*([0-9a-f]{32})")
# sql-client 打印的 "1 row in set (1.24 seconds)"，这才是服务端执行耗时
ELAPSED_RE = re.compile(r"row(?:s)? in set \(([\d.]+) seconds?\)")


def dexec(args: list[str], timeout: int = 600) -> tuple[int, str]:
    p = subprocess.run(["docker", "exec", *args], capture_output=True,
                       text=True, encoding="utf-8", errors="replace", timeout=timeout)
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def job_duration(jid: str, settle: float = 1.0) -> float | None:
    """从 Flink REST 取作业时长（毫秒）。等它进 FINISHED 再读。"""
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{REST}/jobs/{jid}", timeout=5) as r:
                d = json.loads(r.read())
        except Exception:
            time.sleep(settle)
            continue
        if d.get("state") in ("FINISHED", "CANCELED", "FAILED"):
            return d.get("duration")
        time.sleep(settle)
    return None


def run_query(tbl: str, sql_body: str) -> tuple[float, float | None]:
    """跑一条查询，返回 (墙钟秒, 服务端执行秒或None)。"""
    sql = HEADER + "\n" + sql_body.format(tbl=tbl) + "\n"
    tmp = ROOT / "_008_q.sql"
    tmp.write_text(sql, encoding="utf-8", newline="\n")
    try:
        subprocess.run(["docker", "cp", str(tmp), f"{JM}:/tmp/q.sql"],
                       check=True, capture_output=True)
        t0 = time.perf_counter()
        rc, out = dexec([JM, "/opt/flink/bin/sql-client.sh", "-f", "/tmp/q.sql"])
        wall = time.perf_counter() - t0
    finally:
        tmp.unlink(missing_ok=True)

    if "Exception" in out or "[ERROR]" in out:
        raise RuntimeError(out[-1200:])

    # 多行结果会有多个 "row in set"，取最大的那个（整条语句的总耗时）
    elapsed = [float(x) for x in ELAPSED_RE.findall(out)]
    server = max(elapsed) if elapsed else None
    return wall, server


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--tables", default="s008_few,s008_many")
    ap.add_argument("--queries", default=",".join(QUERIES))
    args = ap.parse_args()

    tables = [t for t in args.tables.split(",") if t]
    qnames = [q for q in args.queries.split(",") if q]
    for q in qnames:
        if q not in QUERIES:
            print(f"[FATAL] 未知查询 {q}，可选 {list(QUERIES)}", file=sys.stderr)
            return 2

    result: dict = {
        "repeat": args.repeat,
        "note": "wall 含 sql-client JVM 启动(约6.5s)；job_ms 来自 Flink REST，只含作业执行",
        "queries": {},
    }

    # 预热：让 S3 连接池、类加载热起来，这一轮不进统计
    try:
        run_query(tables[0], QUERIES[qnames[0]])
        print("（预热完成）\n")
    except Exception as e:
        print(f"[WARN] 预热失败：{str(e)[:300]}", file=sys.stderr)

    hdr = f"{'表':<12} {'查询':<10} {'墙钟中位':>9} {'执行中位':>9}  样本(执行s)"
    print(hdr)
    print("-" * len(hdr) + "------")

    for tbl in tables:
        result["queries"][tbl] = {}
        for q in qnames:
            walls, srv = [], []
            ok = True
            for _ in range(args.repeat):
                try:
                    w, d = run_query(tbl, QUERIES[q])
                    walls.append(round(w, 3))
                    if d is not None:
                        srv.append(d)
                except Exception as e:
                    print(f"{tbl:<12} {q:<10} FAILED: {str(e)[:180]}", file=sys.stderr)
                    ok = False
                    break
            if not ok or not walls:
                result["queries"][tbl][q] = {"error": "all runs failed"}
                continue
            rec = {"wall_median_s": round(statistics.median(walls), 3),
                   "wall_samples": walls}
            if srv:
                rec["server_median_s"] = round(statistics.median(srv), 3)
                rec["server_samples_s"] = srv
            result["queries"][tbl][q] = rec
            sv = rec.get("server_median_s")
            print(f"{tbl:<12} {q:<10} {rec['wall_median_s']:>9.3f} "
                  f"{(str(sv) if sv else '-'):>9}  {srv}")
        print()

    # 倍数
    if len(tables) == 2:
        a, b = tables
        result["ratios"] = {}
        print("=" * 70)
        print(f"{'查询':<10} {'墙钟倍数':>9} {'执行倍数':>9}   {a} → {b}")
        print("-" * 70)
        for q in qnames:
            ra = result["queries"][a].get(q, {})
            rb = result["queries"][b].get(q, {})
            if "wall_median_s" not in ra or "wall_median_s" not in rb:
                continue
            rw = round(rb["wall_median_s"] / ra["wall_median_s"], 2)
            entry = {"wall_ratio": rw}
            if ra.get("server_median_s") and rb.get("server_median_s"):
                rj = round(rb["server_median_s"] / ra["server_median_s"], 2)
                entry["server_ratio"] = rj
                print(f"{q:<10} {rw:>8.2f}× {rj:>8.2f}×")
            else:
                print(f"{q:<10} {rw:>8.2f}×      -")
            result["ratios"][q] = entry
        result["tables"] = tables

    # newline="\n" 是必需的：Windows 下 write_text 默认写 \r\n，
    # 而 .gitattributes 要求 *.json 用 LF，否则每次提交都蹦 CRLF 警告。
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(result, ensure_ascii=False, indent=2))
    print(f"\n[JSON] {OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
