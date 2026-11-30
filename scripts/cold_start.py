"""
cold_start.py —— 在**全新 python 进程**里测 Spark 端到端启动开销

为什么单独一个文件：
    bench_local.py 里连续 stop()/getOrCreate() 会复用 py4j gateway，
    测出来的 "session 0.08s" 是假的 —— JVM 根本没重启。
    真正的冷启动必须每次开新进程，本脚本用 subprocess 保证这一点。

用法：
    python scripts/cold_start.py            # 默认 3 次
    python scripts/cold_start.py --repeat 5
"""
from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
PARQUET = ROOT / "datagen" / "out" / "dwd_orders.parquet"

# 子进程里跑这一小段：从 import 到出结果，全程计时
CHILD = r'''
import sys, time, json
t0 = time.perf_counter()
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
spark = (SparkSession.builder.master("local[2]").appName("cold")
         .config("spark.ui.enabled","false")
         .config("spark.sql.shuffle.partitions","8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
t_session = time.perf_counter() - t0
t1 = time.perf_counter()
g = (spark.read.parquet(sys.argv[1])
     .groupBy("dt").agg(F.sum("amount").alias("gmv"), F.count("order_id").alias("c")))
rows = g.collect()
t_first = time.perf_counter() - t1
total = time.perf_counter() - t0
spark.stop()
print("RESULT " + json.dumps({
    "session_s": round(t_session, 2),
    "first_query_s": round(t_first, 2),
    "total_s": round(total, 2),
    "gmv": round(sum(r["gmv"] for r in rows), 2),
}))
'''


def run_once() -> dict:
    node = sys.executable
    p = subprocess.run(
        [node, "-c", CHILD, str(PARQUET)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=300,
    )
    for line in (p.stdout or "").splitlines():
        if line.startswith("RESULT "):
            return json.loads(line[7:])
    raise RuntimeError(f"子进程没有输出 RESULT。\nstdout tail:\n{(p.stdout or '')[-800:]}\n"
                       f"stderr tail:\n{(p.stderr or '')[-800:]}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()

    if not PARQUET.exists():
        print(f"[X] 找不到 {PARQUET}，先跑 python scripts/local_check.py")
        return 1

    print("每次都在全新 python 进程里跑（JVM 真正重启），这才是冷启动。\n")
    results = []
    for i in range(args.repeat):
        r = run_once()
        results.append(r)
        print(f"  第 {i+1} 次: JVM+context {r['session_s']:>5.2f}s  "
              f"首次查询 {r['first_query_s']:>5.2f}s  合计 {r['total_s']:>5.2f}s  "
              f"GMV {r['gmv']:,.2f}")

    med = statistics.median(r["total_s"] for r in results)
    print(f"\n冷启动端到端中位数: {med:.2f}s")
    print("这一行才是面试里该说的『Spark 启动要几秒』，")
    print("不是 UI 上那个 0.2s 的算子耗时。")

    out = ROOT / "scripts" / "cold_start_result.json"
    out.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n已写入 {out.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
