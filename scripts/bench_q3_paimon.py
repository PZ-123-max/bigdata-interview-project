"""
Q3 对比实验 —— Paimon 侧（Flink SQL 批模式）。

每条查询单独起一次 sql-client.sh，测两个数：
  wall   = docker exec + JVM 启动 + catalog 建 + 作业提交 + 执行 + 退出（端到端）
  job_ms = Flink REST API 里这个作业的 duration（纯执行）

为什么要两个：sql-client 每次都要起 JVM（约 5 秒），小数据量下它会把真实查询时间淹没。
只报 wall 会得出「Paimon 比 ClickHouse 慢 2000 倍」这种没意义的结论。
只报 job_ms 又丢掉了「用户真的等了多久」。两个都给，讲清楚差别。

用法：
    python scripts/bench_q3_paimon.py --repeat 3
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
OUT_JSON = ROOT / "scripts" / "q3_paimon_result.json"
JM = "lake-flink-jm"

# 头部：catalog + session 设置
HEADER = """SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '3';

CREATE CATALOG IF NOT EXISTS paimon WITH (
    'type'                 = 'paimon',
    'warehouse'            = 's3://warehouse/',
    's3.endpoint'          = 'http://seaweedfs:8333',
    's3.access-key'        = 'admin',
    's3.secret-key'        = 'admin12345',
    's3.path.style.access' = 'true'
);
USE CATALOG paimon;
USE lake;
"""

# 每条查询的 SELECT 主体。都往一个两列的 sink 里塞：k=分组键，v1=计数，v2=金额。
QUERIES = {
    "q1_daily_gmv": """
        SELECT CAST(dt AS STRING) AS k, COUNT(*) AS v1, CAST(SUM(amount) AS DECIMAL(20,2)) AS v2
        FROM dwd_orders GROUP BY dt
    """,
    "q2_gmv_three": """
        SELECT 'all' AS k, COUNT(*) AS v1, CAST(SUM(amount) AS DECIMAL(20,2)) AS v2 FROM dwd_orders
    """,
    # 注意 dt 在 Paimon 里是 STRING（它是分区键，故意存字符串）。
    # Flink 1.20 的 Calcite 不支持 `DATE + INTEGER`，必须写 `+ INTERVAL '1' DAY`：
    #   报错原文：Cannot apply '+' to arguments of type '<DATE> + <INTEGER>'.
    # ClickHouse 那边 `dt + 1` 能直接跑（Date + Int 是它的语法糖），
    # 所以这条查询两边写法不同 —— 这正是"跨引擎迁移 SQL 不是复制粘贴"的活例子。
    "q3_retention": """
        WITH first AS (
            SELECT user_id, MIN(dt) AS first_dt FROM dwd_orders
            WHERE status = 'PAID' AND paid_at IS NOT NULL GROUP BY user_id
        ), act AS (
            SELECT DISTINCT user_id, dt FROM dwd_orders
            WHERE status = 'PAID' AND paid_at IS NOT NULL
        )
        SELECT f.first_dt AS k,
               COUNT(DISTINCT f.user_id) AS v1,
               CAST(COUNT(DISTINCT a.user_id) AS DECIMAL(20,2)) AS v2
        FROM first AS f
        LEFT JOIN act AS a
               ON f.user_id = a.user_id
              AND a.dt = CAST(CAST(f.first_dt AS DATE) + INTERVAL '1' DAY AS STRING)
        GROUP BY f.first_dt
    """,
    "q4_top10_product": """
        SELECT CAST(product_id AS STRING) AS k, COUNT(*) AS v1, CAST(SUM(amount) AS DECIMAL(20,2)) AS v2
        FROM dwd_orders GROUP BY product_id
        ORDER BY COUNT(*) DESC LIMIT 10
    """,
    "q5_skew": """
        SELECT CAST(product_id AS STRING) AS k, COUNT(*) AS v1, CAST(SUM(amount) AS DECIMAL(20,2)) AS v2
        FROM dwd_orders GROUP BY product_id
    """,
}

JOB_ID_RE = re.compile(r"Job ID:\s*([0-9a-f]{32})")


def docker(*args: str, timeout: int = 900) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=timeout)


def run_one(name: str, sql: str) -> dict:
    """跑一条：DROP+CREATE sink → INSERT → 从 REST 取 job duration。"""
    sink = f"q3_{name}_out"
    script = HEADER + f"""
DROP TABLE IF EXISTS {sink};
CREATE TABLE {sink} (k STRING, v1 BIGINT, v2 DECIMAL(20,2))
WITH ('bucket' = '1', 'bucket-key' = 'k');

INSERT INTO {sink}
{sql};
"""
    with tempfile.TemporaryDirectory() as td:
        local = Path(td) / "q.sql"
        local.write_text(script, encoding="utf-8")
        docker("cp", str(local), f"{JM}:/tmp/q.sql")
        t0 = time.perf_counter()
        p = docker("exec", JM, "/opt/flink/bin/sql-client.sh", "-f", "/tmp/q.sql")
        wall = time.perf_counter() - t0

    out = (p.stdout or "") + (p.stderr or "")
    jm = JOB_ID_RE.search(out)
    job_id = jm.group(1) if jm else None

    job_ms = None
    if job_id:
        r = docker("exec", JM, "curl", "-s", f"http://localhost:8081/jobs/{job_id}")
        try:
            info = json.loads(r.stdout)
            job_ms = info.get("duration")
        except Exception:
            job_ms = None

    ok = "Execute statement succeeded" in out or "successfully" in out.lower() or job_id is not None
    return {"wall_s": round(wall, 3), "job_ms": job_ms, "job_id": job_id, "ok": ok}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()

    results: dict[str, dict] = {}
    for name, sql in QUERIES.items():
        walls, jobs = [], []
        for i in range(args.repeat):
            r = run_one(name, sql)
            walls.append(r["wall_s"])
            if r["job_ms"]:
                jobs.append(r["job_ms"])
            print(f"  {name} #{i+1}: wall={r['wall_s']}s job={r['job_ms']}ms ok={r['ok']}")
        results[name] = {
            "wall_samples_s": walls,
            "wall_median_s": round(statistics.median(walls), 3),
            "job_ms_samples": jobs,
            "job_median_ms": int(statistics.median(jobs)) if jobs else None,
        }
        print(f"{name:20s} 作业中位={results[name]['job_median_ms']}ms  "
              f"墙钟中位={results[name]['wall_median_s']:.3f}s")

    OUT_JSON.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n写出 {OUT_JSON}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
