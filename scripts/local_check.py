#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
本地对账（不需要 Docker、不需要 Kafka、不需要 Flink）
=====================================================

作用：在搭链路之前，先用 pandas 把「正确的清洗结果」跑出来。
等你后面用 Flink SQL 实现同样的逻辑时，两边结果必须一致 —— 这就叫对账。

用法：
    cd datagen && python ../scripts/local_check.py
    # 或者直接在本目录：python local_check.py

它会输出：
    1. 脏数据的真实分布（每一类脏了多少条）
    2. 清洗后的指标
    3. 与 _ground_truth.json 的比对结果（PASS / FAIL）
    4. 生成 datagen/out/dwd_orders.parquet —— 后面可以直接灌 ClickHouse
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "datagen"))
from clean_lib import clean_orders  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "datagen" / "out"


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

    print("=" * 68)
    print("读取脏数据 ...")
    dirty = pd.read_csv(OUT / "orders.csv", dtype=str, keep_default_na=False)
    print(f"  原始行数: {len(dirty):,}")

    # ---------- 脏数据画像 ----------
    print("\n" + "=" * 68)
    print("脏数据分布（面试时这张表要能说出来）")
    print("=" * 68)

    n = len(dirty)
    dup = n - dirty["order_id"].nunique()
    null_user = dirty["user_id"].isin(["", "nan", "None"]).sum()
    yen = dirty["amount"].str.startswith("¥").sum()
    empty_amt = dirty["amount"].eq("").sum()
    neg = pd.to_numeric(dirty["amount"].str.replace("¥", "", regex=False),
                        errors="coerce").lt(0).sum()
    slash_fmt = dirty["created_at"].str.contains("/", regex=False).sum()
    iso_fmt = dirty["created_at"].str.contains("+08:00", regex=False).sum()
    paid_no_time = (dirty["status"].eq("PAID") & dirty["paid_at"].eq("")).sum()

    rows = [
        ("整行重复", dup, "上游重投 / 补数"),
        ("user_id 为空", null_user, "注册环节丢失"),
        ("amount 带 ¥ 前缀", yen, "第三个系统导出"),
        ("amount 空值", empty_amt, "-"),
        ("amount 为负", neg, "退款冲正（不是脏数据）"),
        ("created_at 斜杠格式", slash_fmt, "老系统导出"),
        ("created_at 带 +08:00", iso_fmt, "app_v2 新格式"),
        ("PAID 但 paid_at 为空", paid_no_time, "状态机 bug"),
    ]
    for name, cnt, why in rows:
        pct = cnt / n * 100
        print(f"  {name:<24} {cnt:>8,}  ({pct:5.2f}%)   {why}")

    # ---------- 清洗 ----------
    print("\n" + "=" * 68)
    print("执行清洗 ...")
    print("=" * 68)
    dwd, dirty_side, stats = clean_orders(dirty)

    print(f"  原始重复行（全表）  {dup:>8,}")
    print(f"  解析后行数          {stats['parsed_ok_rows']:>8,}")
    print(f"  去重丢弃            {stats['dedup_after_clean']:>8,}")
    print(f"  拦截进脏数据侧分区   {stats['rejected_rows']:>8,}")
    print(f"  进入 DWD            {stats['valid_orders']:>8,}")
    print(f"  GMV                 {stats['gmv_valid']:>14,.2f}")
    print(f"  已支付订单          {stats['paid_orders']:>8,}")
    print(f"  已支付 GMV          {stats['paid_gmv']:>14,.2f}")
    print(f"  状态矛盾（单列）    {stats['status_contradiction']:>8,}")

    # ---------- 对账 ----------
    print("\n" + "=" * 68)
    print("对账（与 _ground_truth.json 比对）")
    print("=" * 68)
    gt = json.loads((OUT / "_ground_truth.json").read_text(encoding="utf-8"))
    checks = [
        ("valid_orders", stats["valid_orders"], gt["valid_orders"]),
        ("gmv_valid", round(stats["gmv_valid"], 2), round(gt["gmv_valid"], 2)),
        ("paid_orders", stats["paid_orders"], gt["paid_orders"]),
        ("rejected_rows", stats["rejected_rows"], gt["rejected_rows"]),
        ("dedup_after_clean", stats["dedup_after_clean"], gt["dedup_after_clean"]),
    ]
    ok = True
    for name, got, want in checks:
        flag = "PASS" if got == want else "FAIL"
        if got != want:
            ok = False
        print(f"  [{flag}] {name:<18} 实际={got:>14,}  期望={want:>14,}")

    # ---------- 落盘 ----------
    out_cols = ["order_id", "user_id", "product_id", "quantity", "amount_num",
                "status", "created_at_ts", "paid_at_ts", "source_system", "dt"]
    dwd_out = dwd[out_cols].rename(columns={"amount_num": "amount"})
    dwd_out["created_at"] = dwd_out["created_at_ts"].dt.strftime("%Y-%m-%d %H:%M:%S")
    dwd_out["paid_at"] = dwd_out["paid_at_ts"].dt.strftime("%Y-%m-%d %H:%M:%S")
    dwd_out = dwd_out.drop(columns=["created_at_ts", "paid_at_ts"])

    # 关键：pandas 因为原始列里有 NaN，把整数列推成了 float64。
    # 不转回来的话，灌进 ClickHouse 的 UInt32 会报类型不匹配。
    # 索引类型（int64）和度量类型（float64）在这里必须分开对待 —— 这也是面试点：
    # 度量用 float/Decimal 都行，但索引一定要整数，否则 join 会静默失败。
    dwd_out["user_id"] = dwd_out["user_id"].astype("int64")
    dwd_out["product_id"] = dwd_out["product_id"].astype("int64")
    dwd_out["quantity"] = dwd_out["quantity"].astype("int64")
    dwd_out["amount"] = dwd_out["amount"].astype("float64")

    # 列顺序固定下来，ClickHouse 的 INSERT ... FORMAT Parquet 是按位置映射的
    dwd_out = dwd_out[["order_id", "user_id", "product_id", "quantity", "amount",
                       "status", "source_system", "dt", "created_at", "paid_at"]]
    dwd_out.to_parquet(OUT / "dwd_orders.parquet", index=False)

    dirty_side[["order_id", "user_id", "amount", "created_at", "status",
                "reject_reason"]].to_parquet(OUT / "dirty_orders.parquet", index=False)

    print("\n" + "=" * 68)
    print(f"产出: {OUT / 'dwd_orders.parquet'}  ({len(dwd_out):,} 行)")
    print(f"      {OUT / 'dirty_orders.parquet'}  ({len(dirty_side):,} 行)")
    print("=" * 68)
    print("\n结论: " + ("全部通过，可以开始搭 Flink 链路了。" if ok else "有偏差，先查清再往下走。"))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
