"""试：pyspark 4.1.2 + paimon-spark-4.1_2.13-2.1.1 读 Paimon 的 dwd_orders

如果能读通，就把「Spark 批，读 Paimon」这一格补上。
如果读不通，把确切的报错记下来 —— 也算一种交付（知道卡在哪）。
"""
import sys
import time
import json
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(r"D:\deepseek工作区\bigdata-interview-project")
PAIMON_JAR = Path(r"D:\docker-install\jars\paimon-spark-4.1_2.13-2.1.1.jar")
# Paimon 的 S3 FileIO 是个 plugin 包（真类在 paimon-plugin-s3/ 前缀下）。
# 光有 paimon-spark 会在建 catalog 时抛：
#   UnsupportedSchemeException: Could not find a file io implementation for scheme 's3' in the classpath.
S3_JAR = Path(r"D:\docker-install\jars\paimon-s3-2.1.1.jar")
OUT = ROOT / "scripts" / "q1_spark_paimon_result.json"

print(f"[info] pyspark 尝试读 Paimon")
print(f"[info] connector = {PAIMON_JAR}  存在={PAIMON_JAR.exists()}")
print(f"[info] s3 plugin = {S3_JAR}  存在={S3_JAR.exists()}")

jars = [str(p) for p in (PAIMON_JAR, S3_JAR) if p.exists()]

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("q1-paimon")
    .master("local[4]")
    .config("spark.jars", ",".join(jars))
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.driver.memory", "4g")
    # Paimon 2.x 强制要求注册 SparkSessionExtensions，否则 SparkCatalog.initialize 直接抛
    # "When using Paimon, it is necessary to configure `spark.sql.extensions`..."
    .config(
        "spark.sql.extensions",
        "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions",
    )
    .config("spark.sql.catalog.paimon", "org.apache.paimon.spark.SparkCatalog")
    .config("spark.sql.catalog.paimon.warehouse", "s3://warehouse/")
    .config("spark.sql.catalog.paimon.s3.endpoint", "http://localhost:9000")
    .config("spark.sql.catalog.paimon.s3.access-key", "admin")
    .config("spark.sql.catalog.paimon.s3.secret-key", "admin12345")
    .config("spark.sql.catalog.paimon.s3.path.style.access", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

result = {"ok": False, "error": None, "runs": [], "rows": None, "gmv": None, "repeats": 3}

SQL = (
    "SELECT dt, COUNT(*) AS cnt, SUM(amount) AS gmv "
    "FROM paimon.lake.dwd_orders GROUP BY dt ORDER BY dt"
)

try:
    # 第一次是预热（Paimon 要初始化 FileIO、读 snapshot、建 task 本地缓存），不计入
    spark.sql(SQL).collect()
    print("[info] 预热完成，开始计时")

    for i in range(result["repeats"]):
        t0 = time.time()
        r = spark.sql(SQL).collect()
        elapsed = time.time() - t0
        cnt = sum(row["cnt"] for row in r)
        gmv = sum(float(row["gmv"]) for row in r)
        result["runs"].append({"wall_s": round(elapsed, 3), "rows": cnt, "gmv": round(gmv, 2)})
        print(f"[run {i+1}/{result['repeats']}] {len(r)} 个 dt, {cnt:,} 行, GMV={gmv:,.2f}, {elapsed:.3f}s")

    walls = sorted(x["wall_s"] for x in result["runs"])
    result["median_s"] = walls[len(walls) // 2]
    result["best_s"] = walls[0]
    result["rows"] = result["runs"][-1]["rows"]
    result["gmv"] = result["runs"][-1]["gmv"]
    result["ok"] = True

    with open(ROOT / "datagen" / "out" / "_ground_truth.json", encoding="utf-8") as f:
        expected = json.load(f)["gmv_valid"]
    result["expected_gmv"] = expected
    result["gmv_ok"] = all(abs(x["gmv"] - expected) < 0.01 for x in result["runs"])
    print(f"[OK] 中位 {result['median_s']:.3f}s / 最快 {result['best_s']:.3f}s")
    print(f"[check] 期望 GMV={expected:,.2f}  {'✅ 三次全部一致' if result['gmv_ok'] else '❌ 有不一致'}")
except Exception as exc:  # noqa: BLE001
    result["error"] = f"{type(exc).__name__}: {exc}"
    print(f"[FAIL] {type(exc).__name__}")
    print(str(exc)[:2000])
finally:
    spark.stop()
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[info] 结果写入 {OUT}")
