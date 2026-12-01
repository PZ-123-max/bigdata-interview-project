"""把 orders.jsonl 复制成 N 倍，用于 exactly-once kill-TM 实验。

为什么需要这个：200,600 条数据流作业 45 秒就跑完了，
脚本还没来得及在「50% 进度」上动手，作业就 FINISHED 了。
800 万条能撑约 75 秒，才留出动手窗口。

用法：
  python scripts/gen_bulk_jsonl.py --times 10
  python scripts/gen_bulk_jsonl.py --times 10 --out D:\\tmp\\bulk.jsonl

输出默认写 datagen/out/orders_bulk.jsonl（已被 .gitignore 的 datagen/out/ 覆盖）。
"""

import argparse
import json
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "datagen" / "out" / "orders.jsonl"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--times", type=int, default=10, help="复制几份")
    ap.add_argument("--src", default=str(SRC))
    ap.add_argument("--out", default=None)
    a = ap.parse_args()

    src = Path(a.src)
    if not src.exists():
        print(f"[FATAL] 源文件不存在: {src}")
        print("  先跑：python scripts/csv_to_jsonl.py --out datagen\\out\\orders.jsonl")
        return 1

    out = Path(a.out) if a.out else (ROOT / "datagen" / "out" / "orders_bulk.jsonl")
    out.parent.mkdir(parents=True, exist_ok=True)

    # 一次性读进内存：200,600 行 / 56 MB，没问题
    lines = []
    with src.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            try:
                json.loads(line)          # 坏行提前发现，别等到 Kafka 里
            except json.JSONDecodeError as e:
                print(f"[FATAL] 源文件有坏行: {e}")
                return 1
            lines.append(line)

    with out.open("w", encoding="utf-8", newline="\n") as f:
        for _ in range(a.times):
            for line in lines:
                f.write(line)
                f.write("\n")

    size_mb = out.stat().st_size / (1 << 20)
    total = len(lines) * a.times
    print(f"源   {src.name}: {len(lines):,} 行")
    print(f"输出 {out}: {total:,} 行 / {size_mb:.2f} MB  ({a.times}x)")
    print()
    print("灌进 Kafka（在容器里做，别走宿主机再 cp）：")
    print(f'  docker cp "{out}" lake-kafka:/tmp/bulk.jsonl')
    print('  docker exec lake-kafka bash -c "cat /tmp/bulk.jsonl | '
          '/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 '
          '--topic ods_orders --producer-property acks=1 --producer-property '
          'compression.type=snappy"')
    return 0


if __name__ == "__main__":
    sys.exit(main())
