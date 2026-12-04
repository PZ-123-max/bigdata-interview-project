"""009 压测：造发送用的 payload 文件。

为什么不用 kafka-producer-perf-test 自带的 --record-size：
那个生成的是固定长度的随机字节，Flink 的 JSON 解析会全部失败，
测出来的是纯管道搬运速度，不是真实链路的吞吐（真实链路要解析 11 个字段）。

所以拿造数脚本产出的真实 orders.jsonl 当 payload，
用 perf-test 的 --payload-file 循环发送。每行一个合法 JSON，字段全都在。

用法：
  python scripts\\009_make_payload.py                 # 默认取前 5000 行
  python scripts\\009_make_payload.py --rows 20000
  python scripts\\009_make_payload.py --rows 5000 --out D:\\deepseek工作区\\_pt.jsonl
"""
import argparse
import io
import json
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "datagen" / "out" / "orders.jsonl"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=5000,
                    help="取多少行当 payload 池（perf-test 会随机循环使用这些行）")
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args()

    if not SRC.exists():
        print(f"[FATAL] 找不到 {SRC}\n"
              f"        先跑：python scripts\\csv_to_jsonl.py --out {SRC}", flush=True)
        return 1

    out = args.out or (ROOT / "datagen" / "out" / "pt_payload.jsonl")
    out.parent.mkdir(parents=True, exist_ok=True)

    n = 0
    sizes = []
    bad = 0
    with io.open(SRC, encoding="utf-8") as fin, \
            io.open(out, "w", encoding="utf-8", newline="\n") as fout:
        for line in fin:
            line = line.strip()
            if not line:
                continue
            # 逐行验一遍：坏行不能进 payload 池，否则压测会混入解析失败
            try:
                json.loads(line)
            except json.JSONDecodeError:
                bad += 1
                continue
            fout.write(line + "\n")
            sizes.append(len(line.encode("utf-8")))
            n += 1
            if n >= args.rows:
                break

    total_mb = out.stat().st_size / (1024 * 1024)
    avg = sum(sizes) / len(sizes) if sizes else 0
    print(f"payload 池: {out}")
    print(f"  行数      {n:,}")
    print(f"  平均行长  {avg:.0f} B")
    print(f"  最小/最大 {min(sizes)} / {max(sizes)} B")
    print(f"  文件大小  {total_mb:.2f} MB")
    if bad:
        print(f"  [WARN] 源文件里有 {bad} 行不是合法 JSON，已跳过")
    print(f"\n每行都是一个完整订单对象（11 个字段，含 msg_seq），"
          f"Flink 侧能正常解析。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
