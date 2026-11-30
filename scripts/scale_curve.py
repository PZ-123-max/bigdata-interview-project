"""
scale_curve.py —— 测「数据量涨到多少，Spark 才开始赢过 pandas」

为什么要做这个实验：
    面试官问「你为什么用 Spark 而不是 pandas」，
    99% 的人答「因为数据量大 Spark 才扛得住」——然后被追问「多大算大」就哑了。
    这个脚本给你一条真实的曲线和那个交叉点。

方法：
    把 196,034 行按整数倍复制（duplicate），得到 1x / 5x / 20x / 60x 的数据，
    每个量级分别用 pandas 和 Spark 跑同一个聚合，取中位数。

    ⚠️ 诚实说明：复制行只放大了"数据量"，没有放大"数据的多样性"。
    分组数仍是 61 天，所以这是**偏乐观的 pandas 测试**（真实大数据分组更多、
    shuffle 更难）。这一点必须写进结论，不能装看不见。

用法：
    python scripts/scale_curve.py                    # 默认 1x 5x 20x
    python scripts/scale_curve.py --scales 1,5,20,60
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
SRC = ROOT / "datagen" / "out" / "dwd_orders.parquet"
SCALED_DIR = ROOT / "datagen" / "out" / "scaled"
OUT_JSON = ROOT / "scripts" / "scale_curve_result.json"
GT_JSON = ROOT / "datagen" / "out" / "_ground_truth.json"


def _read_expected_gmv() -> float:
    """从 _ground_truth.json 读 GMV，避免硬编码跟着口径漂移。

    历史教训：msg_seq + sequence.field 上线后 gmv 从 45549212.17 变成 45550615.01，
    而这里曾经写死常量，导致基准脚本一直报 ❌。口径文件才是唯一真相。
    """
    try:
        return float(json.loads(GT_JSON.read_text(encoding="utf-8"))["gmv_valid"])
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(f"读不到 {GT_JSON} 的 gmv_valid：{exc}") from exc


EXPECTED_GMV = _read_expected_gmv()


def make_scaled(scale: int) -> Path:
    """把源数据复制 scale 倍，落成新 parquet（已存在就复用）。"""
    import pandas as pd

    SCALED_DIR.mkdir(parents=True, exist_ok=True)
    dst = SCALED_DIR / f"dwd_orders_x{scale}.parquet"
    if dst.exists():
        return dst

    base = pd.read_parquet(SRC)
    if scale == 1:
        base.to_parquet(dst, index=False)
        return dst

    frames = []
    for i in range(scale):
        # order_id 是字符串（形如 SO202609045249），复制时加后缀而不是做加法，
        # 避免"完全相同的行"被 parquet 字典编码吃掉，
        # 这样文件大小和真实放大的比例更接近。
        f = base.copy()
        f["order_id"] = f["order_id"].astype(str) + f"_x{i}"
        frames.append(f)
    pd.concat(frames, ignore_index=True).to_parquet(dst, index=False)
    return dst


def bench_pandas(path: Path, repeat: int):
    import pandas as pd

    t0 = time.perf_counter()
    df = pd.read_parquet(path)
    io_s = time.perf_counter() - t0

    times = []
    for _ in range(repeat):
        t = time.perf_counter()
        g = df.groupby("dt", observed=True).agg(
            gmv=("amount", "sum"), c=("order_id", "count")
        )
        times.append(time.perf_counter() - t)
        gmv = round(float(g["gmv"].sum()), 2)

    n = len(df)
    del df  # 尽早释放，否则下一个量级会内存翻倍
    return {
        "engine": "pandas",
        "rows": n,
        "io_s": round(io_s, 2),
        "agg_median_s": round(statistics.median(times), 3),
        "gmv": gmv,
    }


def bench_spark(path: Path, repeat: int, cores: int = 4):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    t0 = time.perf_counter()
    spark = (SparkSession.builder
             .master(f"local[{cores}]")
             .appName("scale")
             .config("spark.sql.shuffle.partitions", str(cores * 4))
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.driver.memory", "8g")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    startup_s = time.perf_counter() - t0

    # 不做 cache：端到端就该是「读 parquet + 聚合」，这样才和 pandas 的
    # 读+聚合同口径。cache 版本在 200x（1.1GB）会直接把 driver 内存打爆
    # （SparkOutOfMemoryError: UNABLE_TO_ACQUIRE_MEMORY）。
    times = []
    for _ in range(repeat):
        t = time.perf_counter()
        rows = (spark.read.parquet(str(path))
                     .groupBy("dt")
                     .agg(F.sum("amount").alias("gmv"), F.count("order_id").alias("c"))
                     .collect())
        times.append(time.perf_counter() - t)
        n = sum(r["c"] for r in rows)
        gmv = round(sum(r["gmv"] for r in rows), 2)

    med = statistics.median(times)
    # 端到端 = 启动 + 一次「读+聚合」中位数。
    e2e = startup_s + med
    spark.stop()

    return {
        "engine": f"spark local[{cores}]",
        "cores": cores,
        "rows": n,
        "startup_s": round(startup_s, 2),
        "read_agg_median_s": round(med, 3),
        "e2e_s": round(e2e, 2),
        "gmv": gmv,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scales", default="1,5,20")
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--cores", default="4",
                    help="Spark local[N] 的核数，可用逗号给多个做扫描")
    args = ap.parse_args()

    if not SRC.exists():
        print(f"[X] 找不到 {SRC}，先跑 python scripts/local_check.py")
        return 1

    scales = [int(s) for s in args.scales.split(",")]
    core_list = [int(c) for c in args.cores.split(",")]
    rows = []
    results = {"source": str(SRC), "cores": core_list, "scales": [], "runs": []}

    print("=" * 78)
    print(" 数据量 → 引擎性能曲线")
    print("=" * 78)

    for scale in scales:
        print(f"\n--- {scale}x ---")
        path = make_scaled(scale)
        size_mb = path.stat().st_size / (1 << 20)
        print(f"  文件 {path.name}  {size_mb:.1f} MB")

        rp = bench_pandas(path, args.repeat)
        print(f"  pandas     : {rp['rows']:>10,} 行  读 {rp['io_s']:>6.2f}s  "
              f"聚合 {rp['agg_median_s']:>7.3f}s  合计 {rp['io_s']+rp['agg_median_s']:>7.2f}s")
        results["runs"].append({**rp, "scale": scale})

        spark_runs = {}
        for cores in core_list:
            rs = bench_spark(path, args.repeat, cores)
            spark_runs[cores] = rs
            print(f"  spark[{cores:>2}]  : {rs['rows']:>10,} 行  启动 {rs['startup_s']:>6.2f}s  "
                  f"读+聚合 {rs['read_agg_median_s']:>7.3f}s  "
                  f"端到端 {rs['e2e_s']:>7.2f}s")
            results["runs"].append({**rs, "scale": scale})

        # 校验：倍数放大后 GMV 应该是原值的整数倍
        exp = EXPECTED_GMV * scale
        all_ok = abs(rp["gmv"] - exp) < 0.05 * scale
        for rs in spark_runs.values():
            all_ok = all_ok and abs(rs["gmv"] - exp) < 0.05 * scale

        best = min(spark_runs.values(), key=lambda r: r["e2e_s"])
        rows.append({
            "scale": scale,
            "rows": rp["rows"],
            "mb": round(size_mb, 1),
            "pandas_s": round(rp["io_s"] + rp["agg_median_s"], 2),
            "spark_best_cores": best["cores"],
            "spark_e2e_s": best["e2e_s"],
            "spark_agg_s": best["read_agg_median_s"],
            "ok": all_ok,
        })
        results["scales"].append(rows[-1])

    # ------------------------------------------------------------- 交叉点
    print("\n" + "=" * 78)
    print(" 结论表（两个引擎都算「读 parquet + 按 dt 聚合」一次，含 Spark 启动）")
    print("=" * 78)
    print()
    print("| 倍数 | 行数 | 文件大小 | pandas 读+聚合 | Spark 读+聚合 | Spark 端到端 | 核数 | 谁快 | 校验 |")
    print("|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        if r["pandas_s"] < r["spark_e2e_s"]:
            winner = f"pandas 快 {r['spark_e2e_s']/r['pandas_s']:.1f}×"
        else:
            winner = f"**Spark 快 {r['pandas_s']/r['spark_e2e_s']:.1f}×**"
        if r["pandas_s"] < r["spark_agg_s"]:
            pure = f"pandas 快 {r['spark_agg_s']/r['pandas_s']:.1f}×"
        else:
            pure = f"Spark 快 {r['pandas_s']/r['spark_agg_s']:.1f}×"
        print(f"| {r['scale']}x | {r['rows']:,} | {r['mb']} MB | {r['pandas_s']}s | "
              f"{r['spark_agg_s']}s | {r['spark_e2e_s']}s | {r['spark_best_cores']} | "
              f"{winner} | {'✅' if r['ok'] else '❌'} |")

    # 找交叉点
    cross = None
    for a, b in zip(rows, rows[1:]):
        if a["pandas_s"] < a["spark_e2e_s"] and b["pandas_s"] >= b["spark_e2e_s"]:
            cross = (a["rows"], b["rows"])
            break
    print()
    if cross:
        print(f"交叉点：数据量在 {cross[0]:,} ~ {cross[1]:,} 行之间，Spark 端到端开始压过 pandas。")
    elif all(r["pandas_s"] < r["spark_e2e_s"] for r in rows):
        print("本次测试范围内 pandas 全程更快 —— 说明数据量还没到 Spark 的拐点。")
        print("这本身就是有效结论：**Spark 的启动开销在小数据上是纯亏的**。")
    else:
        print("本次测试范围内 Spark 全程更快。")

    print("\n⚠️ 实验局限（必须写进文档）：")
    print("  1. 复制行只放大数据量，没放大分组基数（仍是 61 个 dt），pandas 被优待了。")
    print(f"  2. 单机 local[{core_list[-1]}]，没有网络传输，真实集群的 shuffle 代价更高。")
    print("  3. 两个引擎都只跑一次「读 parquet + 聚合」，不含 JVM 冷启动到首个可用的等待。")
    print("     真实作业还要加上集群启动/资源申请的分钟级等待，那是另一个量级的差距。")

    OUT_JSON.write_text(json.dumps(results, ensure_ascii=False, indent=2),
                        encoding="utf-8")
    print(f"\n原始结果已写入 {OUT_JSON.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
