"""从 datagen/out/ 截前 N 行，生成可以提交进仓库的小样本。

为什么需要这个：datagen/out/ 整个目录被 .gitignore 排除（200MB+ 不该进 Git），
但仓库里要留一份"数据长什么样"的参照，否则 clone 下来一片空白。

用法：
    python scripts/make_samples.py
    python scripts/make_samples.py --rows 500

输出到 datagen/samples/：
    orders_sample.csv    (默认 300 行)
    users_sample.csv     (默认 50 行)
    products_sample.csv  (默认 50 行)

⚠️ 样本只用于"看格式"。要验证 9 类脏特征请用完整的 datagen/out/orders.csv，
   300 行里可能一条整行重复都没有（重复率只有 0.3%）。
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "datagen" / "out"
SAMPLE_DIR = ROOT / "datagen" / "samples"

# (源文件名, 目标文件名, 默认行数)
PLAN = [
    ("orders.csv", "orders_sample.csv", 300),
    ("users.csv", "users_sample.csv", 50),
    ("products.csv", "products_sample.csv", 50),
]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--rows",
        type=int,
        default=0,
        help="统一覆盖行数；默认按 PLAN 里各自的条数",
    )
    args = ap.parse_args()

    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)

    missing = []
    for src_name, dst_name, default_rows in PLAN:
        src = OUT_DIR / src_name
        if not src.exists():
            missing.append(str(src))
            continue

        n = args.rows if args.rows > 0 else default_rows
        df = pd.read_csv(src, nrows=n)
        dst = SAMPLE_DIR / dst_name
        # utf-8 不带 BOM：Excel 会难看，但这些是给代码读的，不是给 Excel 读的
        df.to_csv(dst, index=False, encoding="utf-8")
        size_kb = dst.stat().st_size / 1024
        print(f"{dst.relative_to(ROOT)}  {len(df)} rows  {size_kb:.1f} KB")

    if missing:
        print("\n[错误] 找不到这些源文件，先跑 python datagen/gen_ecommerce.py：", file=sys.stderr)
        for m in missing:
            print("  " + m, file=sys.stderr)
        return 1

    print("\n完成。样本只用于看格式；验证脏特征请用完整的 datagen/out/orders.csv。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
