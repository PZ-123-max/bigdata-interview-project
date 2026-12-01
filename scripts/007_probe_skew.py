"""007 数据倾斜实验：先摸清现有维度字段的分布，决定怎么造出真倾斜。"""
import sys, json
from pathlib import Path
import pandas as pd

sys.stdout.reconfigure(encoding="utf-8")

SRC = Path(r"D:\deepseek工作区\bigdata-interview-project\datagen\out\dwd_orders.parquet")
df = pd.read_parquet(SRC)
n = len(df)
print(f"dwd_orders: {n:,} 行\n")


def skew_report(col, topk=10):
    vc = df[col].value_counts()
    total = vc.sum()
    print(f"--- {col} ---")
    print(f"  distinct       : {len(vc):,}")
    print(f"  TOP1 key       : {vc.index[0]} = {vc.iloc[0]:,} ({vc.iloc[0]/total:.2%})")
    print(f"  TOP10 合计     : {vc.head(topk).sum():,} ({vc.head(topk).sum()/total:.2%})")
    print(f"  理论均匀基线   : {total/len(vc):,.0f} ({1/len(vc):.2%})")
    print(f"  TOP1 / 理论均匀 : {vc.iloc[0]/(total/len(vc)):.2f}×")
    print(f"  中位数 key 量  : {int(vc.median()):,}")
    print(f"  MIN key 量     : {vc.iloc[-1]:,}")
    print(f"  MAX/MIN        : {vc.iloc[0]/max(vc.iloc[-1],1):.1f}×")
    print(f"  TOP5 明细      : {list(zip(vc.head(5).index.tolist(), vc.head(5).tolist()))}")
    print()
    return vc


for c in ["product_id", "user_id", "dt", "status"]:
    skew_report(c)

# 关键：并行度 3 时，每个 task 会拿到多少 key、多少行？
# Flink/Spark 按 key 的 hash 分到 subtask，key 数远大于并行度时，大数定律会把倾斜摊平
print("=" * 70)
print("关键判断：key 基数 vs 并行度")
print("=" * 70)
for c in ["product_id", "user_id", "dt"]:
    k = df[c].nunique()
    for p in [1, 2, 3, 4, 8]:
        print(f"  {c:12s} keys={k:6,}  parallelism={p}  → 每 task 平均 {k/p:8.1f} 个 key")
    print()

# 现有数据能造出的最大倾斜：把 key 压到接近并行度
print("=" * 70)
print("用现有数据造倾斜：按商品订单量切「热/温/冷」三档 + 4 个散列桶 = 共分档")
print("=" * 70)
vc = df["product_id"].value_counts()
cum = vc.cumsum() / vc.sum()
hot = cum[cum <= 0.50].index          # 累计 50% 订单的商品
warm = cum[(cum > 0.50) & (cum <= 0.80)].index
cold = cum[cum > 0.80].index
print(f"  热档商品数 {len(hot):4,} → {vc[hot].sum():7,} 单 ({vc[hot].sum()/n:.2%})")
print(f"  温档商品数 {len(warm):4,} → {vc[warm].sum():7,} 单 ({vc[warm].sum()/n:.2%})")
print(f"  冷档商品数 {len(cold):4,} → {vc[cold].sum():7,} 单 ({vc[cold].sum()/n:.2%})")
print()
print("  → 若按 product_id 单字段分组（1,904 键 / 并行度 3），每 task 拿 ~635 键，")
print("    50% 的热单会被大数定律摊到 3 个 task 上，倾斜被抹平。")
print("  → 要观察到真倾斜，必须让 key 基数接近并行度：用 CASE WHEN 把商品压成 4~6 个桶。")
