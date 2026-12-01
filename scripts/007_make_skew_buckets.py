"""007 数据倾斜实验：设计一个 key 基数接近并行度的分组，让倾斜显形。

## 为什么不能直接用 product_id 分组
    1,904 个键 / 并行度 3 = 每 task 约 635 个键。
    TOP1 商品占 8.63%，但它只是 635 个键里的一个，其余 634 个键把
    task 的总量摊平了 —— 大数定律会抹掉倾斜。这是本鱼第一次
    直接按 product_id 分组、观察不到任何倾斜的原因。

## 怎么造出真倾斜
    把 1,904 个商品按订单量切成 6 档（0~5），让 key 基数（6）≈ 并行度（3）：
      - 档 0：累计订单量前 50% 的商品（30 个）→ 独占约一半数据
      - 档 1~5：剩下的商品按订单量均分
    这样每个 subtask 拿 2 个档，档 0 所在的 task 必然负重。
    这才是生产里真实的倾斜形态：**少数热 key 撑起大半流量**。

## 本脚本只做数据侧准备与预测，实测在 007_skew_stream.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "datagen" / "out" / "dwd_orders.parquet"
OUT = ROOT / "datagen" / "out" / "dwd_orders_bkt.parquet"
META = ROOT / "scripts" / "007_bucket_meta.json"

N_BUCKETS = 6

df = pd.read_parquet(SRC)
n = len(df)
print(f"源表 {n:,} 行，{df['product_id'].nunique():,} 个商品\n")

# ---- 按商品订单量排序，前 50% 订单对应的商品全进档 0 ----
vc = df["product_id"].value_counts()          # 已按订单量降序
cum = vc.cumsum() / vc.sum()
hot = cum[cum <= 0.50].index                  # 累计到 50% 为止的商品
rest = vc.drop(index=hot)

# 剩下的均分成 5 档（按订单量顺序切，保证每档订单量接近）
rest_edges = [int(len(rest) * i / (N_BUCKETS - 1)) for i in range(1, N_BUCKETS - 1)]
rest_chunks = [rest.iloc[a:b] for a, b in zip([0] + rest_edges, rest_edges + [len(rest)])]

bucket_of: dict[int, int] = {}
for pid in hot:
    bucket_of[int(pid)] = 0
for bi, chunk in enumerate(rest_chunks, start=1):
    for pid in chunk.index:
        bucket_of[int(pid)] = bi

df["bkt"] = df["product_id"].map(bucket_of).astype("int32")
assert df["bkt"].notna().all(), "有商品没分到档"

print("=" * 72)
print(f"分档结果（{N_BUCKETS} 档，让 key 基数 ≈ 并行度）")
print("=" * 72)
rows = []
for b in range(N_BUCKETS):
    sub = df[df["bkt"] == b]
    rows.append({
        "bkt": b,
        "商品数": sub["product_id"].nunique(),
        "订单数": len(sub),
        "占比": round(len(sub) / n, 4),
        "GMV": round(float(sub["amount"].sum()), 2),
    })
tab = pd.DataFrame(rows)
print(tab.to_string(index=False))
print()
print(f"  最大档 / 最小档 订单数比 : {tab['订单数'].max() / tab['订单数'].min():.2f}×")
print(f"  最大档占比               : {tab['占比'].max():.2%}")
print(f"  理想均匀（6 档）每档占比 : {1/N_BUCKETS:.2%}")
print()

# ---- 预测 Flink 会把每个 bkt 分到哪个 subtask ----
# Flink 的 KeyGroup 分配：keyHash = MathUtils.murmurHash(key.hashCode())
# 然后 keyGroup = keyHash % maxParallelism，subtask = keyGroup * P / maxParallelism
# 这里只做粗略预测（按 value % P），真实分配以实测为准
print("=" * 72)
print("粗略预测：bkt 值 % 并行度（真实分配以实测 numRecordsIn 为准）")
print("=" * 72)
for p in (3, 4, 6):
    assign: dict[int, list[int]] = {s: [] for s in range(p)}
    for b in range(N_BUCKETS):
        assign[b % p].append(b)
    print(f"  parallelism={p}:")
    for s, bs in assign.items():
        load = tab[tab["bkt"].isin(bs)]["订单数"].sum()
        print(f"    subtask {s} <- bkt {bs}  负载 {load:>7,} ({load/n:6.2%})")
    loads = [tab[tab["bkt"].isin(bs)]["订单数"].sum() for bs in assign.values()]
    print(f"    → 最大/最小负载比 {max(loads)/max(min(loads),1):.2f}×")
    print()

df.drop(columns=["bkt"]).assign(bkt=df["bkt"]).to_parquet(OUT, index=False)
print(f"写出 {OUT}  ({OUT.stat().st_size/1e6:.2f} MB)")

META.write_text(json.dumps({
    "n_buckets": N_BUCKETS,
    "rows": int(n),
    "buckets": rows,
    "hot_products": len(hot),
    "max_min_ratio": round(float(tab["订单数"].max() / tab["订单数"].min()), 2),
    "design_note": "档 0 吃掉累计前 50% 订单的商品；key 基数 6 ≈ 并行度，倾斜才能显形",
}, ensure_ascii=False, indent=2), encoding="utf-8")
print(f"写出 {META}")
