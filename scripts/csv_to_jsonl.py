#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
CSV → JSONL（供 Kafka 回放）
============================

为什么不用 kafka-console-producer 直接灌 CSV？因为 CSV 里的引号、逗号、换行会把消息切碎，
而且你要练的是「上游推 JSON」这种真实形态。

用法：
    python scripts/csv_to_jsonl.py                    # 默认把 orders.csv 转成 orders.jsonl
    python scripts/csv_to_jsonl.py --rows 50000       # 只取前 5 万条（压测起步时用）

产物：datagen/out/orders.jsonl
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "datagen" / "out"


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=0, help="取前 N 行，0 表示全量")
    ap.add_argument("--out", default=str(OUT / "orders.jsonl"))
    args = ap.parse_args()

    df = pd.read_csv(OUT / "orders.csv", dtype=str, keep_default_na=False)
    if args.rows:
        df = df.head(args.rows)

    # 空字符串统一成 null，让下游能区分「字段缺失」和「空串」
    records = [
        {k: (None if v == "" else v) for k, v in row.items()}
        for row in df.to_dict("records")
    ]

    path = Path(args.out)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(f"写出 {len(records):,} 条 → {path}  ({path.stat().st_size/1024/1024:.2f} MB)")
    print("列: " + ", ".join(df.columns))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
