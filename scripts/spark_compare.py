"""
spark_compare.py —— Spark vs Flink 对比实验用的最小脚本

配套文档：docs/引擎对比.md 的 §5

为什么单独写这个：
    对比实验最怕"随手在 spark-shell 里敲两行，数字没记下来"。
    所有跑过的实验都应该是可复现的脚本，这样面试时你能说
    "跑 python scripts/spark_compare.py --source local" 就得到那个数。

两种数据源：
    --source local  读本机 Parquet（先 docker cp 出来），不需要外网
    --source s3     读 SeaweedFS 上的 Paimon 目录，需要 hadoop-aws 依赖
                    ⚠️ 本机实测未打通：pyspark 4.1.2 自带 hadoop 3.4.2，
                    hadoop-aws 3.4.x 要 AWS SDK v2（370MB+），3.3.4 又和
                    hadoop 3.4 的 fs.s3a.connection.timeout 解析不兼容。
                    见 docs/引擎对比.md 的「已知坑」。

用法：
    # 最省事：先准备本地数据
    python scripts/local_check.py                       # 产出 dwd_orders.parquet
    python scripts/spark_compare.py --source local --repeat 3

    # 想读 SeaweedFS（需要能联网下 hadoop-aws jar）
    python scripts/spark_compare.py --source s3 --repeat 3

第一次跑会下载 hadoop-aws 的 jar（约 200MB），要联网。
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LOCAL = ROOT / "datagen" / "out" / "dwd_orders.parquet"
GT_JSON = ROOT / "datagen" / "out" / "_ground_truth.json"


def _expected_gmv() -> float:
    """GMV 期望值只从 _ground_truth.json 读，不在代码里写死。

    写死过两次都栽了：口径一变（keep=first → msg_seq sequence.field），
    常量就过期，脚本开始误报 ❌。
    """
    return float(json.loads(GT_JSON.read_text(encoding="utf-8"))["gmv_valid"])


EXPECTED_GMV = _expected_gmv()

S3_PACKAGES = (
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)


def build_spark(source: str):
    from pyspark.sql import SparkSession

    b = (
        SparkSession.builder
        .appName("bigdata-interview-compare")
        .master("local[4]")
        # 小数据量下别让 Spark 用默认的 200 个 shuffle 分区，
        # 那会起 200 个 task 处理 20 万行，光调度就比计算久。
        # 这是"对比实验做不公平"的典型陷阱，写在这里当注解。
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "2g")
    )

    if source == "s3":
        b = (
            b.config("spark.jars.packages", S3_PACKAGES)
            .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
            .config("spark.hadoop.fs.s3a.access.key", "admin")
            .config("spark.hadoop.fs.s3a.secret.key", "admin12345")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl",
                    "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    return b.getOrCreate()


def run_once(spark, path: str):
    """跑一次 Q1 聚合，返回 (耗时秒, 结果行数, GMV 合计)。"""
    t0 = time.perf_counter()
    rows = (
        spark.read.parquet(path)
        .groupBy("dt")
        .agg({"amount": "sum", "order_id": "count"})
        .collect()
    )
    elapsed = time.perf_counter() - t0
    gmv = round(sum(r["sum(amount)"] for r in rows), 2)
    return elapsed, len(rows), gmv


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["local", "s3"], default="local")
    ap.add_argument("--path", default=None, help="覆盖默认数据路径")
    ap.add_argument("--repeat", type=int, default=3)
    args = ap.parse_args()

    if args.source == "local":
        path = args.path or str(DEFAULT_LOCAL)
        if not Path(path).exists():
            print(f"[X] 找不到 {path}")
            print("    先跑： python scripts/local_check.py")
            return 1
    else:
        path = args.path or "s3a://warehouse/lake.db/dwd_orders"

    print(f"数据源: {path}")
    print(f"重复次数: {args.repeat}（取中位数，第一次通常偏慢）\n")

    spark = build_spark(args.source)
    spark.sparkContext.setLogLevel("WARN")

    # 预热一次，不计入统计。JIT + 类加载 + 元数据读取都在这一步。
    print("预热中 ...")
    run_once(spark, path)

    times = []
    for i in range(args.repeat):
        elapsed, n, gmv = run_once(spark, path)
        times.append(elapsed)
        print(f"  第 {i + 1} 次: {elapsed:6.2f}s  天数={n:3d}  GMV={gmv:,.2f}")

    med = statistics.median(times)
    print(f"\n中位数: {med:.2f}s   最快: {min(times):.2f}s   最慢: {max(times):.2f}s")

    # 这个 GMV 是"按月"还是"按天"？这里按 dt 分组，sum 后总合计
    # 应该等于 _ground_truth.json 里的 gmv_valid（当前 45,550,615.01 / 196,046 行）。
    # 对不上说明读到的数据不全，或者 parquet 里的 amount 类型被读成了别的。
    expected_gmv = EXPECTED_GMV
    delta = abs(gmv - expected_gmv)
    if delta < 0.01:
        print(f"[PASS] GMV 与 _ground_truth.json 一致")
    else:
        print(f"[!] GMV 偏差 {delta:,.2f}（期望 {expected_gmv:,.2f}）")
        print("    检查：分区是否全读到了？amount 列是不是被当成字符串了？")

    spark.stop()
    print("\n把中位数填进 docs/引擎对比.md 的表格。")
    print("别忘了同时记录机器配置和 parallelism，否则数字没有可比性。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
