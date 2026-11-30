"""
把 dwd_orders.parquet 转成与 ClickHouse ads.dwd_orders 列顺序完全一致的 parquet，
然后 docker cp 进去 INSERT ... FORMAT Parquet。

为什么不能直接灌：ClickHouse 的 `INSERT ... FORMAT Parquet` 是**按列位置映射**，
不是按列名。而且底层表比 parquet 多两列（is_contradiction / is_late），
直接灌会报列数不匹配。

用法：
    python scripts/prep_clickhouse_parquet.py
然后按脚本最后打印的命令做。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "datagen" / "out" / "dwd_orders.parquet"
DST = ROOT / "datagen" / "out" / "dwd_orders_for_ch.parquet"

# 必须与 docker/clickhouse/init/01_schema.sql 里 ads.dwd_orders 的列顺序一致
CH_COLUMNS = [
    "order_id", "user_id", "product_id", "quantity", "amount",
    "status", "source_system", "dt", "created_at", "paid_at",
    "is_contradiction", "is_late",
]


def main() -> int:
    if not SRC.exists():
        print(f"[ERR] 找不到 {SRC}，先跑 python scripts/local_check.py")
        return 1

    df = pd.read_parquet(SRC)
    print(f"读入 {len(df):,} 行，列：{list(df.columns)}")

    # 两个派生列：口径与 Flink 侧 sql/02_dwd.sql 完全一致
    df["is_contradiction"] = (
        (df["status"] == "PAID") & (df["paid_at"].isna())
    ).astype("uint8")
    # is_late：入库时间晚于下单时间 24 小时以上。
    # local_check 已经算过 late_records=3882，这里用同一个口径复算一遍做交叉验证。
    if "ingest_time" in df.columns:
        created = pd.to_datetime(df["created_at"], errors="coerce")
        ingest = pd.to_datetime(df["ingest_time"], errors="coerce")
        df["is_late"] = ((ingest - created).dt.total_seconds() > 86400).astype("uint8")
        late = int(df["is_late"].sum())
        print(f"is_late 复算 = {late:,}（ground truth 的 late_records 应为 3,882）")
    else:
        # 没有 ingest_time 就置 0 并在输出里提示 —— 宁可标 0 也不要瞎猜
        df["is_late"] = 0
        print("[WARN] parquet 里没有 ingest_time，is_late 全部置 0")

    # 按 ClickHouse 的列顺序重排，并固定类型
    df["user_id"] = df["user_id"].astype("uint32")
    df["product_id"] = df["product_id"].astype("uint32")
    df["quantity"] = df["quantity"].astype("uint16")

    # ⚠️ 金额必须先把 float64 转成「两位小数的十进制字符串」，再交给 ClickHouse。
    #
    # 为什么不能直接灌 float64：
    #   ClickHouse 把 Float64 收窄成 Decimal(18,2) 时是**截断**，不是四舍五入。
    #   实测（ClickHouse 24.8）：
    #     toDecimal128(toFloat64(9.37), 2)  -> 9.36
    #     toDecimal128(toFloat64(2.675), 2) -> 2.67
    #     toDecimal128(toFloat64(1.005), 2) -> 1.00
    #   因为 9.37 这个 double 的真实值是 9.3699999999999992184...，截断后就少一分钱。
    #   19.6 万行累积下来合计少 66.03 元（45550548.98 vs 45550615.01），
    #   而且每天的数字都偏、但订单数完全正确 —— 是最难发现的那类错。
    #
    # 为什么用 repr(float(x)) 而不是 format(x, '.2f')：
    #   repr 给的是「最短能round-trip回同一个 double」的字符串，即人写在 CSV 里的那个值；
    #   format 会引入新的二进制舍入。用 repr 再 quantize 到 2 位，等价于把原始十进制值原样搬过去。
    from decimal import Decimal, ROUND_HALF_UP

    def _to_decimal(x) -> Decimal:
        if pd.isna(x):
            return Decimal("0.00")
        return Decimal(repr(float(x))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    df["amount"] = df["amount"].map(_to_decimal)
    df["status"] = df["status"].astype(str)
    df["source_system"] = df["source_system"].astype(str)
    df["dt"] = df["dt"].astype(str)
    df["created_at"] = df["created_at"].astype(str)
    # paid_at 保持 NaT/None，ClickHouse Nullable 接得住
    df["paid_at"] = pd.to_datetime(df["paid_at"], errors="coerce")

    missing = [c for c in CH_COLUMNS if c not in df.columns]
    if missing:
        print(f"[ERR] 缺列：{missing}")
        return 1

    out = df[CH_COLUMNS].copy()
    out.to_parquet(DST, index=False, compression="snappy")
    size_mb = DST.stat().st_size / (1 << 20)
    print(f"写出 {DST}  ({len(out):,} 行 / {size_mb:.2f} MB)")

    print("\n下一步：")
    print(f"  docker cp {DST} lake-clickhouse:/tmp/dwd_orders_for_ch.parquet")
    print("  docker exec lake-clickhouse clickhouse-client --query "
          "\"INSERT INTO ads.dwd_orders FORMAT Parquet\" "
          "< 不能这样重定向，要用 docker cp + 容器内 cat 管道")
    print("\n正确写法（在 PowerShell 里）：")
    print("  docker exec lake-clickhouse sh -c "
          "\"cat /tmp/dwd_orders_for_ch.parquet | clickhouse-client "
          "--query 'INSERT INTO ads.dwd_orders FORMAT Parquet'\"")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
