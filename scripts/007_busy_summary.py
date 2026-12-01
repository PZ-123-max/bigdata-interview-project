# -*- coding: utf-8 -*-
"""把 007_busy_*.json 汇总成一张表（含 busy 拆分与瓶颈判定）。"""
import io
import json
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
ORDER = ["plain", "salted_s24", "ndv", "heavy", "heavy_salted"]
LABEL = {
    "plain": "轻聚合 · 不加盐",
    "salted_s24": "轻聚合 · 24 盐",
    "ndv": "COUNT(DISTINCT) · 不加盐",
    "heavy": "重聚合 · 不加盐",
    "heavy_salted": "重聚合 · 24 盐",
}

rows = []
for tag in ORDER:
    p = ROOT / "scripts" / f"007_busy_{tag}.json"
    if not p.exists():
        continue
    d = json.load(io.open(p, encoding="utf-8"))
    b = d["agg_busy_ms"]
    s = d["src_busy_ms"]
    agg_max = max(b) / 1000
    src_max = max(s) / 1000
    # 谁是真瓶颈：比较两端的累计 busy
    if src_max > agg_max * 1.15:
        neck = "源侧（读 Kafka + 逐行 Calc）"
    elif agg_max > src_max * 1.15:
        neck = "聚合侧（被反压）"
    else:
        neck = "两端接近"
    rows.append({
        "tag": tag, "label": LABEL[tag],
        "agg_busy": [round(x / 1000, 2) for x in b],
        "src_busy": [round(x / 1000, 2) for x in s],
        "agg_max": round(agg_max, 2), "agg_sum": round(sum(b) / 1000, 2),
        "src_max": round(src_max, 2),
        "max_avg": d["max_avg_ratio"], "idle": d["idle_subtasks"],
        "verdict": d["verdict"], "neck": neck,
    })

print("| 实验 | 聚合 busy（各 subtask） | 聚合 stage | 源侧 busy | max/avg | 瓶颈 |")
print("|---|---|---|---|---|---|")
for r in rows:
    print(f"| {r['label']} | {r['agg_busy']} | **{r['agg_max']}s** | {r['src_max']}s "
          f"| {r['max_avg']}× | {r['neck']} |")

print("\n## 加盐的效果（只看聚合 stage）")
p = next(r for r in rows if r["tag"] == "plain")
s = next(r for r in rows if r["tag"] == "salted_s24")
h = next(r for r in rows if r["tag"] == "heavy")
hs = next(r for r in rows if r["tag"] == "heavy_salted")
print(f"  轻聚合：{p['agg_max']}s → {s['agg_max']}s，降低 "
      f"{(1 - s['agg_max'] / p['agg_max']) * 100:.0f}%；max/avg {p['max_avg']}× → {s['max_avg']}×")
print(f"  重聚合：{h['agg_max']}s → {hs['agg_max']}s，降低 "
      f"{(1 - hs['agg_max'] / h['agg_max']) * 100:.0f}%；max/avg {h['max_avg']}× → {hs['max_avg']}×")

print("\n## 加盐没换来端到端提速的原因")
for r in rows:
    print(f"  {r['label']:<24} 聚合 {r['agg_max']}s vs 源侧 {r['src_max']}s "
          f"→ {'源侧更长，加盐白做' if r['src_max'] > r['agg_max'] else '聚合更长'}")

out = ROOT / "scripts" / "007_busy_summary.json"
out.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
print(f"\n写出 {out}")
