"""
Q1 计时：Spark SQL 批模式，读本地 Parquet，跑与文档 §2 完全相同的聚合。

    SELECT dt, COUNT(*) AS order_cnt, SUM(amount) AS gmv
    FROM dwd_orders GROUP BY dt

为什么要拆成 read_s / agg_s / total_s：
    只报一个总数，面试官问「时间花在哪」就答不上来。
    读 parquet 是 IO，groupBy 是计算，两个分开记才知道瓶颈在哪，
    也才能解释「为什么 Spark 在 20 万行上打不过 pandas」。

用法：
    python scripts/spark_q1_timed.py --cores 4 --repeat 3
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "datagen" / "out" / "dwd_orders.parquet"
OUT_JSON = ROOT / "scripts" / "q1_spark_result.json"
GT_JSON = ROOT / "datagen" / "out" / "_ground_truth.json"


def expected_gmv() -> Decimal:
    """期望 GMV 从 ground truth 读，不硬编码（口径改过一次，硬编码必然过期）。"""
    if GT_JSON.exists():
        return Decimal(str(json.load(GT_JSON.open(encoding="utf-8"))["gmv_valid"]))
    return Decimal("45550615.01")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cores", type=int, default=4)
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()

    if not SRC.exists():
        print(f"[ERR] 找不到 {SRC}，先跑 python scripts/local_check.py")
        return 1

    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder.appName("q1_timed")
        .master(f"local[{args.cores}]")
        .config("spark.sql.shuffle.partitions", str(max(8, args.cores * 4)))
        .config("spark.driver.memory", "4g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 注意：不能用 Path.as_uri()。项目路径里有中文（deepseek工作区），
    # as_uri() 会把它百分号编码成 file:/D:/deepseek%E5%B7%A5... ，
    # Spark 拿它去查 HDFS-like 的 FileSystem 会报
    #   AnalysisException: [PATH_NOT_FOUND] Path does not exist: file:/D:/deepseek%E5%B7%A5...
    # 直接给正斜杠的本地路径就行，Spark 在 Windows 下认这个。
    path = str(SRC).replace("\\", "/")
    exp = expected_gmv()

    # 预热：让 JVM 里的 codegen / parquet reader 都热起来，不计入结果
    _ = spark.read.parquet(path).limit(10).count()

    reads: list[float] = []
    aggs: list[float] = []
    totals: list[float] = []
    gmv_seen = None

    for i in range(args.repeat):
        t0 = time.perf_counter()
        df = spark.read.parquet(path)
        n = df.count()          # 触发实际读取（Spark 是惰性的，不 count 就没读）
        t1 = time.perf_counter()
        rows = (
            df.groupBy("dt")
            .agg(F.count("*").alias("order_cnt"), F.sum("amount").alias("gmv"))
            .collect()
        )
        t2 = time.perf_counter()

        reads.append(t1 - t0)
        aggs.append(t2 - t1)
        totals.append(t2 - t0)
        gmv_seen = Decimal(str(round(sum(float(r["gmv"]) for r in rows), 2)))
        print(f"  #{i+1}: read={t1-t0:.3f}s agg={t2-t1:.3f}s total={t2-t0:.3f}s "
              f"rows={n:,} groups={len(rows)}")

    ok = abs(gmv_seen - exp) < Decimal("0.01")
    result = {
        "cores": args.cores,
        "source": "local parquet (S3A 未打通)",
        "read_median_s": round(statistics.median(reads), 3),
        "agg_median_s": round(statistics.median(aggs), 3),
        "total_median_s": round(statistics.median(totals), 3),
        "gmv": str(gmv_seen),
        "expected_gmv": str(exp),
        "gmv_ok": ok,
    }
    OUT_JSON.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\nlocal[{args.cores}] 读中位={result['read_median_s']}s  "
          f"聚合中位={result['agg_median_s']}s  合计中位={result['total_median_s']}s")
    print(f"GMV = {gmv_seen}  期望 {exp}  {'✅' if ok else '❌'}")
    print(f"写出 {OUT_JSON}")

    spark.stop()
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
