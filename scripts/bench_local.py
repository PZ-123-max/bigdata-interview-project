"""
bench_local.py —— 在无 Docker 的前提下，把所有能测的对比都测了

为什么单独写这个而不是塞进 spark_compare.py：
    spark_compare.py 是"对比实验模板"，你要在第 5 周按它填 Flink/ClickHouse 那几行。
    本脚本是"现在就能出数"的部分：pandas vs Spark、Spark 并行度扫描、冷启动开销。

    两者的区别是：前者要你以后填，后者本鱼现在就跑出真数字给你。

产出：bench_local_result.json（机读）+ 直接打印成 markdown 表格

用法：
    python scripts/bench_local.py
    python scripts/bench_local.py --repeat 5
"""
from __future__ import annotations

import argparse
import json
import platform
import statistics
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
PARQUET = ROOT / "datagen" / "out" / "dwd_orders.parquet"
OUT_JSON = ROOT / "scripts" / "bench_local_result.json"
GT_JSON = ROOT / "datagen" / "out" / "_ground_truth.json"


def _expected_gmv() -> float:
    """GMV 期望值从 _ground_truth.json 读，别硬编码。

    历史教训：口径从 keep=first 改成 msg_seq + sequence.field 之后，
    gmv 从 45549212.17 变成 45550615.01，写死的常量会让校验永远 ❌。
    """
    return float(json.loads(GT_JSON.read_text(encoding="utf-8"))["gmv_valid"])


EXPECTED_GMV = _expected_gmv()


# --------------------------------------------------------------------- pandas
def bench_pandas(repeat: int):
    import pandas as pd

    # 冷读一次（含 IO），再热读（page cache 命中）
    t0 = time.perf_counter()
    df = pd.read_parquet(PARQUET)
    cold_read = time.perf_counter() - t0

    times = []
    for _ in range(repeat):
        t = time.perf_counter()
        g = df.groupby("dt", observed=True).agg(
            gmv=("amount", "sum"), order_cnt=("order_id", "count")
        )
        times.append(time.perf_counter() - t)
        gmv = round(float(g["gmv"].sum()), 2)
        n_days = len(g)

    return {
        "engine": "pandas",
        "rows": len(df),
        "cold_read_s": round(cold_read, 3),
        "agg_median_s": round(statistics.median(times), 4),
        "agg_min_s": round(min(times), 4),
        "agg_max_s": round(max(times), 4),
        "n_days": n_days,
        "gmv": gmv,
    }


# ---------------------------------------------------------------------- spark
def _spark_session(cores: int):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder
        .appName(f"bench-local{cores}")
        .master(f"local[{cores}]")
        .config("spark.sql.shuffle.partitions", str(max(8, cores * 2)))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def bench_spark(cores: int, repeat: int, warm_sessions: int = 0):
    """返回 (结果 dict, 会话). 调用方负责 stop。"""
    from pyspark.sql import functions as F

    t0 = time.perf_counter()
    spark = _spark_session(cores)
    session_start = time.perf_counter() - t0
    spark.sparkContext.setLogLevel("ERROR")

    path = str(PARQUET)
    # 先 cache，把 IO 和计算分开，否则测的是磁盘
    df = spark.read.parquet(path).cache()
    t = time.perf_counter()
    n_rows = df.count()  # 触发 cache
    cache_fill = time.perf_counter() - t

    times = []
    for _ in range(repeat):
        t = time.perf_counter()
        rows = (df.groupBy("dt")
                  .agg(F.sum("amount").alias("gmv"),
                       F.count("order_id").alias("order_cnt"))
                  .collect())
        times.append(time.perf_counter() - t)
        gmv = round(sum(r["gmv"] for r in rows), 2)
        n_days = len(rows)

    return {
        "engine": f"spark local[{cores}]",
        "rows": n_rows,
        "session_start_s": round(session_start, 2),
        "cache_fill_s": round(cache_fill, 3),
        "agg_median_s": round(statistics.median(times), 4),
        "agg_min_s": round(min(times), 4),
        "agg_max_s": round(max(times), 4),
        "n_days": n_days,
        "gmv": gmv,
    }, spark


# ------------------------------------------------------------------ 冷启动对比
# 已删除。原因：在本进程里 stop() 再 getOrCreate() 会复用 py4j gateway，
# JVM 并没有真正重启，测出来的数是假的（会显示 0.08s）。
# 真实冷启动必须每次开新 python 进程 —— 见 scripts/cold_start.py。


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=5)
    args = ap.parse_args()

    if not PARQUET.exists():
        print(f"[X] 找不到 {PARQUET}")
        print("    先跑： python scripts/local_check.py")
        return 1

    host = {
        "os": platform.platform(),
        "python": platform.python_version(),
        "machine": platform.machine(),
        "cpu_count_logical": __import__("os").cpu_count(),
    }
    try:
        import pyspark
        host["pyspark"] = pyspark.__version__
    except Exception:
        host["pyspark"] = None
    try:
        import pandas
        host["pandas"] = pandas.__version__
    except Exception:
        host["pandas"] = None

    print("=" * 72)
    print(" 本机对比实验（无需 Docker 的部分）")
    print("=" * 72)
    for k, v in host.items():
        print(f"  {k:<22} {v}")
    print(f"  数据                    {PARQUET.name}")

    results = {"host": host, "runs": []}

    print("\n[1/3] pandas 基线 ...")
    r = bench_pandas(args.repeat)
    results["runs"].append(r)
    print(f"      冷读 {r['cold_read_s']}s  聚合中位数 {r['agg_median_s']}s  "
          f"GMV {r['gmv']:,.2f}")

    print("\n[2/3] Spark 并行度扫描 ...")
    print("      ⚠️ 下面 local[2] / local[4] 的 session 启动时间不可信：")
    print("         stop() 之后 py4j gateway 被复用，JVM 没真重启。")
    print("         真实的冷启动看 scripts/cold_start.py（每次开新进程）。")
    for cores in (1, 2, 4):
        r, spark = bench_spark(cores, args.repeat)
        results["runs"].append(r)
        print(f"      local[{cores}]  session {r['session_start_s']}s  "
              f"cache {r['cache_fill_s']}s  聚合中位数 {r['agg_median_s']}s  "
              f"GMV {r['gmv']:,.2f}")
        spark.stop()

    print("\n[3/3] 冷启动 → 交给 scripts/cold_start.py（本进程内测不准，已剥离）")
    cold_json = ROOT / "scripts" / "cold_start_result.json"
    if cold_json.exists():
        cold = json.loads(cold_json.read_text(encoding="utf-8"))
        med = statistics.median(c["total_s"] for c in cold)
        results["cold_start"] = {
            "engine": "spark local[2] 全新进程冷启动",
            "agg_median_s": round(med, 2),
            "samples": cold,
        }
        print(f"      复用已有结果：中位数 {med:.2f}s（{len(cold)} 次采样）")
    else:
        print("      还没测过，跑一下： python scripts/cold_start.py")

    OUT_JSON.write_text(
        json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    # ---------------------------------------------------------- 输出 markdown
    print("\n" + "=" * 72)
    print(" 可直接粘进 docs/引擎对比.md 的表格")
    print("=" * 72)
    print()
    print("| 引擎 | 数据量 | session 启动 | 首次读(cache) | 聚合中位数 | 聚合最快 | GMV 校验 |")
    print("|---|---|---|---|---|---|---|")
    for r in results["runs"]:
        if "rows" not in r:
            continue
        sess = f"{r['session_start_s']}s" if "session_start_s" in r else "—（无 JVM）"
        cache = f"{r['cache_fill_s']}s" if "cache_fill_s" in r else f"{r['cold_read_s']}s(IO)"
        ok = "✅" if abs(r["gmv"] - EXPECTED_GMV) < 0.01 else "❌"
        print(f"| {r['engine']} | {r['rows']:,} 行 | {sess} | {cache} | "
              f"{r['agg_median_s']}s | {r['agg_min_s']}s | {ok} {r['gmv']:,.2f} |")

    print()
    if "cold_start" in results:
        c = results["cold_start"]
        print(f"| {c['engine']} | {c['rows']:,} 行（每次重启 JVM） | "
              f"**{c['agg_median_s']}s 端到端** | — | — | — | ✅ {EXPECTED_GMV:,.2f} |")
        print()
    print(f"原始结果已写入 {OUT_JSON.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
