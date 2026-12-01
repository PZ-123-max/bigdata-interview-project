"""校验 007 实验：SQL 里的分档规则与 parquet 里的分档规则不是同一套。

## 为什么要单独校验
    scripts/007_make_skew_buckets.py 按「商品订单量」分档（档 0 = 累计前 50% 订单
    的 30 个商品，1~5 档按订单量等分）。
    sql/007_skew_stream.sql 为了让 SQL 自足，1~5 档改成按 product_id 数值区间近似
    （`1 + product_id * 5 / 2000`），只有档 0 是同一份硬编码清单。

    两者**不等价**。实测出来的 [402790, 0, 1603210] 必须用 SQL 那套规则解释，
    否则会得出「档 0 只有 50% 却压了 80% 负载」这种错误结论。

## 这个脚本做两件事
    1. 用 pandas 复现 SQL 的分档规则，算出每个 bkt 的真实行数
    2. 用与 Flink 相同的 murmur hash 复现 bkt → subtask 的映射，
       验证「subtask 1 拿到 0 条」是 hash 的结果还是分档的问题
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "datagen" / "out" / "dwd_orders.parquet"

HOT = {712, 269, 952, 531, 1750, 526, 1361, 369, 1173, 314,
       142, 1288, 1028, 920, 619, 1297, 282, 523, 1829, 1970,
       118, 493, 1646, 136, 1300, 812, 169, 1688, 1474, 247}

df = pd.read_parquet(SRC, columns=["product_id"])
df = df[df["product_id"].notna()]
n = len(df)


def sql_bkt(pid: int) -> int:
    """复现 sql/007_skew_stream.sql 里的 CASE 表达式。"""
    if pid in HOT:
        return 0
    return min(5, 1 + (pid * 5) // 2000)


df["bkt"] = df["product_id"].astype(int).map(sql_bkt)
vc = df["bkt"].value_counts().sort_index()

print("=" * 72)
print("SQL 分档规则的真实分布（单份 196,046 行）")
print("=" * 72)
for k, v in vc.items():
    print(f"  bkt {k}: {v:>7,}  {v/n:6.2%}")
print(f"  合计  : {vc.sum():>7,}  {vc.sum()/n:6.2%}")
print()

# ---- murmur3 复现：Flink 的 KeyGroup 分配 ----
def murmurhash(data: bytes, seed: int = 0) -> int:
    """Flink 的 MathUtils.murmurHash 是 murmur3 32-bit x86。"""
    c1, c2 = 0xCC9E2D51, 0x1B873593
    length = len(data)
    h1 = seed
    rounded_end = (length & 0xFFFFFFFC)
    for i in range(0, rounded_end, 4):
        k1 = (data[i] & 0xFF) | ((data[i + 1] & 0xFF) << 8) | \
             ((data[i + 2] & 0xFF) << 16) | (data[i + 3] << 24)
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1
        h1 = ((h1 << 13) | (h1 >> 19)) & 0xFFFFFFFF
        h1 = (h1 * 5 + 0xE6546B64) & 0xFFFFFFFF
    k1 = 0
    tail = length & 3
    if tail == 3:
        k1 ^= data[rounded_end + 2] << 16
    if tail >= 2:
        k1 ^= data[rounded_end + 1] << 8
    if tail >= 1:
        k1 ^= data[rounded_end]
        k1 = (k1 * c1) & 0xFFFFFFFF
        k1 = ((k1 << 15) | (k1 >> 17)) & 0xFFFFFFFF
        k1 = (k1 * c2) & 0xFFFFFFFF
        h1 ^= k1
    h1 ^= length
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & 0xFFFFFFFF
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & 0xFFFFFFFF
    h1 ^= h1 >> 16
    return h1


def java_int_hash(v: int) -> int:
    """Java 的 Integer.hashCode 就是值本身（对 INT 列）。"""
    return v


print("=" * 72)
print("bkt → subtask 的 hash 映射（Flink: keyGroup = hash % maxParallelism）")
print("=" * 72)
MAX_PAR = 128          # Flink 默认 max parallelism
for par in (3, 4, 6):
    assign: dict[int, list[int]] = {s: [] for s in range(par)}
    for b in range(6):
        h = java_int_hash(b)
        # Flink 对 INT key 用 murmurhash 再取模
        h = murmurhash(h.to_bytes(4, "little", signed=True))
        h = h & 0x7FFFFFFF                 # 去符号
        kg = h % MAX_PAR
        sub = kg * par // MAX_PAR
        assign[sub].append(b)
    print(f"\n  parallelism={par}:")
    loads = []
    for s, bs in assign.items():
        load = int(vc[vc.index.isin(bs)].sum()) if bs else 0
        loads.append(load)
        print(f"    subtask {s} <- bkt {bs}  →  {load:>7,} 条 ({load/n:6.2%})")
    mx, mn = max(loads), min(loads)
    print(f"    max/avg = {mx/(sum(loads)/len(loads)):.2f}×   有 {sum(1 for x in loads if x==0)} 个 task 空闲")

print()
print("=" * 72)
print("与实测对照")
print("=" * 72)
print("  实测 [402790, 0, 1603210]（2,006,000 条 = 单份 × 10.23）")
print(f"  换算回单份: {[round(x/ (2006000/n), 0) for x in (402790, 0, 1603210)]}")
