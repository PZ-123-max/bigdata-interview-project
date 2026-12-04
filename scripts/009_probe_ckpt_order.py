"""确认 /checkpoints 的 history 排序方向。

为什么必须确认：脚本里取 history[-3:] 当作「最近三次 checkpoint」。
如果 history 实际是「新的在前」，那 [-3:] 取到的是三次最老的 ——
在作业刚启动时状态最小，耗时最短，于是会报出一个漂亮的假数字（19ms），
而真实值可能是 2000ms 级。压测报告里 checkpoint 耗时不实，
会让「状态大小不是瓶颈」这个结论完全站不住。
"""
import json
import sys
import time
import urllib.request

sys.stdout.reconfigure(encoding="utf-8")
FLINK = "http://localhost:8081"


def get(p):
    with urllib.request.urlopen(FLINK + p, timeout=20) as r:
        return json.loads(r.read().decode("utf-8"))


def main():
    jobs = [j for j in get("/jobs/overview")["jobs"] if j["state"] == "RUNNING"]
    if not jobs:
        print("[FATAL] 没有 RUNNING 作业，先起一个（跑 009_load_test.py --rates 5000 --seconds 30）")
        return 1
    jid = jobs[0]["jid"]
    print(f"jid {jid}  name {jobs[0]['name']}\n")
    d = get(f"/jobs/{jid}/checkpoints")
    hist = d.get("history") or []
    print(f"completed={d['counts'].get('completed')}  history 条数={len(hist)}\n")
    print(f"{'idx':>4} {'id':>6} {'trigger_ts':>15} {'end_ts':>15} {'duration':>10} {'size':>10}")
    for i, h in enumerate(hist):
        print(f"{i:>4} {str(h.get('id')):>6} "
              f"{str(h.get('trigger_timestamp')):>15} "
              f"{str(h.get('latest_ack_timestamp')):>15} "
              f"{str(h.get('end_to_end_duration')):>10} "
              f"{str(h.get('state_size')):>10}")
    if len(hist) >= 2:
        first, last = hist[0], hist[-1]
        tf, tl = first.get("trigger_timestamp") or 0, last.get("trigger_timestamp") or 0
        order = "新的在前（[0] 最大）" if tf > tl else "旧的在前（[-1] 最新）"
        print(f"\n排序：{order}")
        print(f"  [0]    trigger={tf} duration={first.get('end_to_end_duration')}")
        print(f"  [-1]   trigger={tl} duration={last.get('end_to_end_duration')}")
        print(f"\n→ 取「最近一次」应该用 "
              f"{'history[0]' if tf > tl else 'history[-1]'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
