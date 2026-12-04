"""交替跑 5s / 60s 两种 checkpoint 间隔，各 3 轮，把关键指标追加到 summary。

为什么要交替而不是「先跑完 3 次 5s 再跑 3 次 60s」：
008 已经踩过一次顺序效应的亏（先测的表吃了 page cache，后测的慢，结论反转）。
这里同样有顺序风险——Kafka topic 会持续累积、page cache 会热起来、容器内存会碎片化。
交替 + 多轮能把「时间漂移」和「配置差异」分开。

每轮读 scripts/009_load_result.json（009_load_test.py 每次覆盖写），
抽取 sink 行/s、延迟 avg/max、ckpt 中位、反压，追加到 009_ckpt_compare.json。
"""
import json
import subprocess
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(r"D:\deepseek工作区\bigdata-interview-project")
RESULT = ROOT / "scripts" / "009_load_result.json"
OUT = ROOT / "scripts" / "009_ckpt_compare.json"
DOCKER = r"D:\Program\resources\bin\docker.exe"


def cancel_all():
    """清场：取消所有非终止态作业，否则上一轮的作业还在跑会共享资源。"""
    import urllib.request
    try:
        with urllib.request.urlopen("http://localhost:8081/jobs/overview", timeout=20) as r:
            jobs = json.loads(r.read().decode("utf-8"))["jobs"]
    except Exception as e:
        print(f"  [WARN] 取作业列表失败: {e}")
        return
    for j in jobs:
        if j["state"] in ("FINISHED", "CANCELED", "FAILED"):
            continue
        try:
            req = urllib.request.Request(
                f"http://localhost:8081/jobs/{j['jid']}?mode=cancel", method="PATCH")
            urllib.request.urlopen(req, timeout=20)
        except Exception:
            pass
    time.sleep(10)


def one(ckpt, rate, seconds):
    t0 = time.time()
    cmd = [sys.executable, str(ROOT / "scripts" / "009_load_test.py"),
           "--rates", str(rate), "--seconds", str(seconds), "--ckpt", ckpt]
    p = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=1800)
    wall = time.time() - t0
    if p.returncode != 0:
        print(f"    [FAIL] rc={p.returncode}  tail={p.stdout[-400:]}")
        return None
    d = json.loads(RESULT.read_text(encoding="utf-8"))
    s = d["steps"][0]
    return {
        "ckpt": ckpt,
        "rate": s["rate"],
        "wall_s": round(wall, 1),
        "produced": s["produced"]["records_sent"],
        "sink_rows": s["sink_rows"],
        "rows_per_s": s["sink_rows_per_s"],
        "lat_avg": s["latency"]["lat_avg"],
        "lat_max": s["latency"]["lat_max"],
        "le_100": s["latency"]["le_100"],
        "le_1000": s["latency"]["le_1000"],
        "ckpt_med": s["checkpoint"]["median_duration_ms"],
        "ckpt_max": s["checkpoint"]["max_duration_ms"],
        "ckpt_count": s["checkpoint"]["completed"],
        "bp_max": s["backpressure"]["max_ratio"],
        "state_bytes": s["checkpoint"]["last_size_bytes"],
    }


def main():
    rate = 300000
    seconds = 60
    rounds = 3
    runs = []
    for i in range(rounds):
        for ckpt in ("5 s", "60 s"):
            print(f"\n--- 第 {i+1} 轮  ckpt={ckpt}  ---", flush=True)
            cancel_all()
            r = one(ckpt, rate, seconds)
            if r:
                r["round"] = i + 1
                runs.append(r)
                print(f"    rows/s={r['rows_per_s']:.0f}  lat_avg={r['lat_avg']}ms  "
                      f"max={r['lat_max']}ms  ckpt={r['ckpt_med']}ms  bp={r['bp_max']:.0%}  "
                      f"le100={r['le_100']}/{r['produced']}")

    # 显式 newline="\n"：Windows 下 write_text 默认写 CRLF，.gitattributes 要求 *.json 用 LF
    OUT.write_text(json.dumps({"rate": rate, "seconds": seconds, "runs": runs},
                              ensure_ascii=False, indent=2),
                   encoding="utf-8", newline="\n")

    print("\n" + "=" * 78)
    print(f"{'ckpt':>6} {'round':>6} {'rows/s':>10} {'p50lat':>8} {'maxlat':>8} "
          f"{'ckptMed':>8} {'bp':>6} {'le100%':>8}")
    print("-" * 78)
    for r in runs:
        pct = 100.0 * r["le_100"] / r["produced"] if r["produced"] else 0
        print(f"{r['ckpt']:>6} {r['round']:>6} {r['rows_per_s']:>10.0f} "
              f"{r['lat_avg']:>8} {r['lat_max']:>8} {r['ckpt_med']:>8} "
              f"{r['bp_max']:>5.0%} {pct:>7.1f}%")

    print("\n=== 分组中位 ===")
    for ckpt in ("5 s", "60 s"):
        g = [r for r in runs if r["ckpt"] == ckpt]
        if not g:
            continue
        lat = sorted(r["lat_avg"] for r in g)
        rps = sorted(r["rows_per_s"] for r in g)
        bp = sorted(r["bp_max"] for r in g)
        mid = len(g) // 2
        print(f"  ckpt={ckpt:>5}  n={len(g)}  "
              f"lat_avg中位={lat[mid]}ms  rows/s中位={rps[mid]:.0f}  bp中位={bp[mid]:.0%}")
    print(f"\n写入 {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
