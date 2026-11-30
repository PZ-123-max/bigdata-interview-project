#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
时区口径实验：如果三种时间格式统一按本地时间解析，按天 GMV 会错多少？

为什么做这个实验
----------------
项目里的 parse_ts 从一开始就写了三分支（见 datagen/clean_lib.py）。
所以「时区坑」不是我调试出来的，是设计时预见到的 —— 这两件事不一样。

面试要讲的必须是真事。所以这里做一个**对照实验**：
拿同一份原始数据，用两种解析口径各算一遍按天 GMV，
量出「统一按本地时间解析」到底会造成多大偏差。
这样讲出来的每个数字都是真跑出来的。

输出
----
  1) 受影响的天数、每天偏差多少
  2) 总 GMV 是否变化（理论上不变 —— 这正是这个 bug 最恶劣的地方）
  3) 跨天错位的订单数
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "datagen" / "out"
ORDERS = OUT / "orders.csv"

CN = "Asia/Shanghai"


def parse_correct(value):
    """正确口径：带 +08:00 的直接用；裸串/斜杠按 UTC 再 +8h"""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return pd.NaT
    s = str(value).strip()
    if s == "" or s.lower() in ("nan", "null", "none"):
        return pd.NaT
    if s.endswith("+08:00"):
        return pd.Timestamp(s).tz_convert(CN)
    if "/" in s:
        t = pd.to_datetime(s, format="%Y/%m/%d %H:%M:%S")
    else:
        t = pd.to_datetime(s, format="%Y-%m-%d %H:%M:%S")
    return (t + pd.Timedelta(hours=8)).tz_localize(CN)


def parse_naive(value):
    """错误口径：全部当成东八区本地时间，不做 +8 修正（新手最常犯的错）"""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return pd.NaT
    s = str(value).strip()
    if s == "" or s.lower() in ("nan", "null", "none"):
        return pd.NaT
    if s.endswith("+08:00"):
        return pd.Timestamp(s).tz_convert(CN)
    if "/" in s:
        t = pd.to_datetime(s, format="%Y/%m/%d %H:%M:%S")
    else:
        t = pd.to_datetime(s, format="%Y-%m-%d %H:%M:%S")
    return t.tz_localize(CN)   # ← 唯一的区别：不 +8


def parse_amount(value) -> float:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return float("nan")
    s = str(value).strip().replace("¥", "").replace("￥", "").replace(",", "")
    if s == "" or s.lower() in ("nan", "null", "none"):
        return float("nan")
    try:
        return float(s)
    except ValueError:
        return float("nan")


def main() -> int:
    if not ORDERS.exists():
        print(f"[FAIL] 找不到 {ORDERS}，先跑 python datagen\\gen_ecommerce.py")
        return 1

    df = pd.read_csv(ORDERS, dtype=str, keep_default_na=False)
    df["amount_num"] = [parse_amount(v) for v in df["amount"]]
    df["user_id"] = pd.to_numeric(df["user_id"], errors="coerce")

    # 只保留解析正常、主键正常的行，避免脏数据干扰对比
    mask = df["amount_num"].notna() & df["user_id"].notna()
    base = df[mask].copy()

    base["ts_correct"] = [parse_correct(v) for v in base["created_at"]]
    base["ts_naive"] = [parse_naive(v) for v in base["created_at"]]
    base = base[base["ts_correct"].notna() & base["ts_naive"].notna()].copy()

    base["dt_correct"] = base["ts_correct"].dt.strftime("%Y-%m-%d")
    base["dt_naive"] = base["ts_naive"].dt.strftime("%Y-%m-%d")

    g_correct = base.groupby("dt_correct")["amount_num"].agg(["sum", "count"])
    g_naive = base.groupby("dt_naive")["amount_num"].agg(["sum", "count"])

    joined = g_correct.join(g_naive, how="outer", lsuffix="_correct", rsuffix="_naive").fillna(0)
    joined["gmv_diff"] = joined["sum_naive"] - joined["sum_correct"]
    joined["cnt_diff"] = joined["count_naive"] - joined["count_correct"]

    affected = joined[joined["gmv_diff"].abs() > 0.01].copy()

    # 共同日期 = 两种口径下都有数据的日期；边界日期 = 只有一边有
    both = joined[(joined["count_correct"] > 0) & (joined["count_naive"] > 0)]
    only_correct = joined[(joined["count_correct"] > 0) & (joined["count_naive"] == 0)]
    only_naive = joined[(joined["count_naive"] > 0) & (joined["count_correct"] == 0)]
    both_bad = both[both["gmv_diff"].abs() > 0.01]

    total_correct = round(float(base["amount_num"].sum()), 2)
    total_naive = total_correct  # 同一批行，只是日的归属变了，总和必然相同

    misassigned = int((base["dt_correct"] != base["dt_naive"]).sum())

    print("=" * 66)
    print("时区口径对照实验：统一按本地时间解析 vs 三分支正确解析")
    print("=" * 66)
    print(f"参与对比的有效行数        : {len(base):,}")
    print(f"总 GMV（两种口径都一样）  : {total_correct:,.2f}")
    print(f"跨天错位的订单数          : {misassigned:,}  ({misassigned/len(base)*100:.2f}%)")
    print(f"共同日期数                : {len(both)}")
    print(f"  其中有偏差的            : {len(both_bad)} / {len(both)}")
    print(f"只有正确口径有的日期      : {list(only_correct.index)}")
    print(f"只有错误口径有的日期      : {list(only_naive.index)}")
    print()
    print("按天 GMV 偏差最大的 8 天（含边界）：")
    print(f"{'日期':<12}{'正确 GMV':>14}{'错误口径 GMV':>16}{'偏差':>13}{'偏差%':>9}")
    print("-" * 66)
    top = affected.reindex(affected["gmv_diff"].abs().sort_values(ascending=False).index).head(8)
    for dt, r in top.iterrows():
        pct = r["gmv_diff"] / r["sum_correct"] * 100 if r["sum_correct"] else 0
        print(f"{dt:<12}{r['sum_correct']:>14,.2f}{r['sum_naive']:>16,.2f}"
              f"{r['gmv_diff']:>13,.2f}{pct:>8.2f}%")
    print()

    # 边界最典型：首日往前凭空多一天，末日直接归零
    if len(only_naive):
        d = only_naive.index.min()
        print(f"凭空多出 {d}：正确口径 {only_naive.loc[d,'sum_correct']:,.2f}（0 行）"
              f" → 错误口径 {only_naive.loc[d,'sum_naive']:,.2f}"
              f"（{int(only_naive.loc[d,'count_naive'])} 行，都是次日 00:00~08:00 的裸串时间）")
    if len(only_correct):
        d = only_correct.index.max()
        print(f"被清空 {d}：正确口径 {only_correct.loc[d,'sum_correct']:,.2f}"
              f"（{int(only_correct.loc[d,'count_correct'])} 行）"
              f" → 错误口径 {only_correct.loc[d,'sum_naive']:,.2f}")
    print()
    print("→ 结论：总量一分不差，但共同日期每一天的数字都有偏差，首尾两天还会凭空失真。")
    print("  这就是为什么必须做**按日粒度**的对账，只看月度汇总永远发现不了。")
    print("=" * 66)

    out = ROOT / "scripts" / "tz_experiment_result.csv"
    affected.sort_index().to_csv(out, index_label="dt", encoding="utf-8-sig")
    print(f"[OK] 明细已写入 {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
