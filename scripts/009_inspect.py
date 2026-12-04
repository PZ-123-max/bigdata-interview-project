"""压测结果的体检脚本：把 009_load_result.json 的细节摊开看。

为什么要单独体检：汇总表里只能看到 「sink行/s」，看不出
checkpoint 到底完成了几个、topic 有没有累积污染、
延迟分布落在哪个桶 —— 这几项决定数字能不能用。
"""
import json
import io
import sys

sys.stdout.reconfigure(encoding="utf-8")

P = r"D:\deepseek工作区\bigdata-interview-project\scripts\009_load_result.json"
d = json.load(io.open(P, encoding="utf-8"))

print(f"运行时间 {d['ts']}  并行度 {d['parallelism']}  "
      f"每档 {d['seconds_per_step']}s  ckpt {d['checkpoint_interval']}")
print(f"payload {d['payload_mb']} MB\n")

hdr = f"{'rate':>8} {'灌入':>10} {'落湖':>10} {'完成率':>8} {'行/s':>10} " \
      f"{'延迟avg':>8} {'延迟max':>8} {'ckpt完成':>8} {'ckpt末次':>9} {'反压':>6}"
print(hdr)
print("-" * len(hdr))
for s in d["steps"]:
    p = s["produced"]
    sent = p.get("records_sent") or 0
    n = s.get("sink_rows") or 0
    ratio = (n / sent * 100) if sent else 0
    ck = s["checkpoint"]
    lat = s["latency"]
    bp = s["backpressure"].get("max_ratio")
    print(f"{s['rate']:>8} {sent:>10,} {n:>10,} {ratio:>7.1f}% "
          f"{str(s['sink_rows_per_s']):>10} "
          f"{str(lat.get('lat_avg')):>8} {str(lat.get('lat_max')):>8} "
          f"{str(ck.get('completed')):>8} {str(ck.get('last_duration_ms')):>9} "
          f"{(f'{bp:.0%}' if bp is not None else '-'):>6}")

print("\n延迟分布（累计百分比）")
print(f"{'rate':>8} {'<=100ms':>9} {'<=500ms':>9} {'<=1s':>8} "
      f"{'<=5s':>8} {'<=10s':>8} {'>10s':>8}")
for s in d["steps"]:
    lat = s["latency"]
    n = lat.get("n") or 0
    if not n:
        continue
    def pct(k):
        return f"{(lat.get(k) or 0) / n * 100:.1f}%"
    over = n - (lat.get("le_10000") or 0)
    print(f"{s['rate']:>8} {pct('le_100'):>9} {pct('le_500'):>9} "
          f"{pct('le_1000'):>8} {pct('le_5000'):>8} {pct('le_10000'):>8} "
          f"{over / n * 100:>7.1f}%")

print("\nproducer 自报（对照用，不是链路延迟）")
print(f"{'rate':>8} {'实际速率':>10} {'avg':>7} {'p99':>7} {'max':>8}")
for s in d["steps"]:
    p = s["produced"]
    print(f"{s['rate']:>8} {str(p.get('actual_rate')):>10} "
          f"{str(p.get('producer_avg_ms')):>7} "
          f"{str(p.get('producer_p99_ms')):>7} "
          f"{str(p.get('producer_max_ms')):>8}")

if d.get("errors"):
    print(f"\n失败档 {len(d['errors'])} 个")
    for e in d["errors"]:
        print(f"  {e['rate']}: {e['error'][:120]}")
