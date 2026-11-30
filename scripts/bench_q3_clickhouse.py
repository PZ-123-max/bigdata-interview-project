"""
Q3 对比实验：ClickHouse vs Paimon（Flink SQL），5 条典型 OLAP 查询。

用法：
    python scripts/bench_q3_clickhouse.py             # 默认 3 次
    python scripts/bench_q3_clickhouse.py --repeat 5

为什么要两个时间：
    墙钟（wall）= docker exec 创建进程 + clickhouse-client 启动 + 网络 + 查询 + 退出。
                  docker exec 本身就要 100~200ms，对毫秒级查询完全是噪声。
    服务端（server）= `clickhouse-client --time` 打到 stderr 的那个数，纯查询执行时间。
    结论用服务端时间；墙钟保留作参考（用户真实体感含客户端开销）。

踩过的坑（别再走一遍）：
    本来想从 system.query_log 捞 query_duration_ms，结果五条查询全返回同一个数
    —— 客户端连接是独立的，按时间倒序取会拿到别的查询；加注释标签过滤也不稳
    （query_log 有 flush 延迟，而且查 query_log 这个动作本身也会被记进去）。
    `--time` 最直接：客户端自己计时，不落盘、无延迟、无歧义。
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
OUT_JSON = ROOT / "scripts" / "q3_clickhouse_result.json"
CONTAINER = "lake-clickhouse"

QUERIES = {
    "q1_daily_gmv": """
        SELECT dt, count() AS orders, sum(amount) AS gmv
        FROM ads.dwd_orders GROUP BY dt ORDER BY dt
    """,
    "q2_gmv_three": """
        SELECT sum(amount) AS gmv_all,
               sumIf(amount, status='PAID') AS gmv_paid,
               sumIf(amount, status='PAID' AND paid_at IS NOT NULL) AS gmv_confirmed
        FROM ads.dwd_orders
    """,
    # ⚠️ 这里有一个 ClickHouse 专属陷阱，写错不会报错，只会多算 1 个人。
    #
    # dt / user_id 都是**非 Nullable** 类型（UInt32 / Date），LEFT JOIN 匹配不上时
    # ClickHouse 补的是**类型默认值**（0 / 1970-01-01），不是 NULL。
    # 所以 `uniqExact(a.user_id)` 会把那个 0 当成一个真实用户数进去：
    #     2026-09-01 cohort: 正确 545，写成 uniqExact 会得到 546。
    # 这也是它和 Flink SQL / pandas 对不上的唯一原因（本鱼用 pandas 仲裁过，545 是对的）。
    # 修法有两种，这里用第一种（显式 If 过滤）：
    #     uniqExactIf(a.user_id, a.user_id > 0)
    # 另一种是把表列改成 Nullable，但那会让整个表多 10~20% 的存储和读取代价，不值得。
    # 同理，判断"有没有匹配上"不能写 a.user_id IS NOT NULL（永远为真），
    # 要写 a.dt > toDate('1970-01-01') 或者干脆用 INNER JOIN + 单独算分母。
    "q3_retention": """
        WITH first AS (
            SELECT user_id, min(dt) AS first_dt FROM ads.dwd_orders
            WHERE status='PAID' AND paid_at IS NOT NULL GROUP BY user_id
        ), act AS (
            SELECT DISTINCT user_id, dt FROM ads.dwd_orders
            WHERE status='PAID' AND paid_at IS NOT NULL
        )
        SELECT f.first_dt AS cohort_dt,
               uniqExact(f.user_id) AS new_users,
               uniqExactIf(a.user_id, a.user_id > 0) AS d1_retained
        FROM first AS f
        LEFT JOIN act AS a ON f.user_id = a.user_id AND a.dt = f.first_dt + 1
        GROUP BY f.first_dt ORDER BY cohort_dt
    """,
    "q4_top10_product": """
        SELECT product_id, count() AS orders, sum(amount) AS gmv
        FROM ads.dwd_orders GROUP BY product_id ORDER BY orders DESC LIMIT 10
    """,
    "q5_skew": """
        SELECT sum(cnt) AS total_orders, max(cnt) AS top1_cnt,
               round(max(cnt) / sum(cnt), 4) AS top1_ratio
        FROM (SELECT product_id, count() AS cnt FROM ads.dwd_orders GROUP BY product_id)
    """,
}

# `clickhouse-client --time` 往 stderr 打一行纯数字（秒，三位小数）
_TIME_RE = re.compile(r"^\s*(\d+\.\d+)\s*$", re.M)


def run_query(sql: str) -> tuple[str, float, float | None]:
    """跑一条查询，返回 (输出, 墙钟秒, 服务端秒)。"""
    one_line = " ".join(sql.split())
    t0 = time.perf_counter()
    p = subprocess.run(
        ["docker", "exec", CONTAINER, "clickhouse-client",
         "--time", "--query", one_line, "--format", "TSVRaw"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
    )
    wall = time.perf_counter() - t0
    if p.returncode != 0:
        raise RuntimeError(f"clickhouse-client 失败：{p.stderr[:500]}")
    m = _TIME_RE.search(p.stderr or "")
    server = float(m.group(1)) if m else None
    return p.stdout.strip(), wall, server


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=3, help="每条查询跑几次取中位数")
    args = ap.parse_args()

    run_query("SELECT 1")  # 预热连接

    results: dict[str, dict] = {}
    for name, sql in QUERIES.items():
        walls: list[float] = []
        servers: list[float] = []
        preview = ""
        for i in range(args.repeat):
            out, w, s = run_query(sql)
            walls.append(w)
            if s is not None:
                servers.append(s)
            if i == 0:
                lines = out.splitlines()
                preview = " / ".join(lines[:3]) + (" ..." if len(lines) > 3 else "")
        results[name] = {
            "wall_samples_s": [round(x, 3) for x in walls],
            "wall_median_s": round(statistics.median(walls), 3),
            "server_samples_s": [round(x, 3) for x in servers],
            "server_median_s": round(statistics.median(servers), 3) if servers else None,
            "preview": preview,
        }
        r = results[name]
        print(f"{name:20s} 服务端中位={r['server_median_s']}s  "
              f"墙钟中位={r['wall_median_s']:.3f}s   {preview[:56]}")

    OUT_JSON.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n写出 {OUT_JSON}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
