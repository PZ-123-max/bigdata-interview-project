# -*- coding: utf-8 -*-
"""007 真正的倾斜度量：per-subtask 累计忙碌时间。

## 为什么换指标
`007_skew_measure.py` 用的是「numRecordsIn 达到总量」作为完成时刻。
九组测下来发现这个口径根本分辨不出倾斜的代价：

    p4            2.43x  10.32s
    salted_s24    1.19x  10.42s
    plain         2.40x  10.77s
    ndv           2.40x  10.79s      <- COUNT(DISTINCT) 大状态，居然也不慢
    heavy         2.40x  21.15s      <- 只有它变慢，但那是逐行 Calc 的锅
    heavy_salted  1.19x  21.05s      <- 加盐救不回来，因为慢在 shuffle 之前

原因：numRecordsIn 只说明「数据读进来了多少」。200 万条 10 秒读完，
是 Kafka 源的速度；聚合层算完没有，这个指标看不出来。
流式作业又没有「结束」这个事件。

## 换成什么
`accumulateBusyTimeMs` = 该 subtask 累计真正占用 CPU 的毫秒数。
它才是「谁干了多少活」的直接度量：
  - 各 subtask busy 时间越接近 → 负载越均衡（与 key 分布无关，与代价有关）
  - max(busy) 就是 stage 的实际耗时下界（最慢那个干完为止）

采样到「输入读完 + settle 秒」为止，取最后一次的值。
"""
import io
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
FLINK = "http://localhost:8081"
JM = "lake-flink-jm"
DOCKER = r"D:\Program\resources\bin\docker.exe"


def http_json(url, timeout=15.0):
    return json.load(urllib.request.urlopen(url, timeout=timeout))


def jobs():
    return http_json(f"{FLINK}/jobs/overview").get("jobs", [])


def cancel_all():
    for j in jobs():
        if j["state"] not in ("FINISHED", "CANCELED", "FAILED"):
            try:
                urllib.request.urlopen(urllib.request.Request(
                    f"{FLINK}/jobs/{j['jid']}?mode=cancel", method="PATCH"), timeout=20)
            except Exception:                                     # noqa: BLE001
                pass


def find_job(hint: str):
    for j in jobs():
        if hint in j.get("name", "") and j["state"] not in (
                "FINISHED", "CANCELED", "FAILED"):
            return j
    return None


def _num(v):
    """metric 可能是 None / "" / "NaN"（subtask 刚起还没值时 Flink 会返回 NaN）。
    直接 float("NaN") 不报错但后面 int() 会炸，所以统一收敛成 0.0。"""
    if v in (None, ""):
        return 0.0
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0.0
    return 0.0 if f != f else f          # f != f 即 NaN


def vmetrics(jid, vid, names, par):
    """vertex 级 metric：{subtask}.{name}，不带算子名（见 _probe_metricid.py 的实测）。"""
    keys = [f"{i}.{n}" for i in range(par) for n in names]
    q = urllib.parse.quote(",".join(keys), safe=",.[]")
    data = http_json(f"{FLINK}/jobs/{jid}/vertices/{vid}/metrics?get={q}")
    got = {d["id"]: d.get("value") for d in data}
    out = {}
    for n in names:
        out[n] = [_num(got.get(f"{i}.{n}")) for i in range(par)]
    return out


def opmetrics(jid, vid, op, par, names):
    keys = [f"{i}.{op}.{n}" for i in range(par) for n in names]
    q = urllib.parse.quote(",".join(keys), safe=",.[]")
    data = http_json(f"{FLINK}/jobs/{jid}/vertices/{vid}/metrics?get={q}")
    got = {d["id"]: d.get("value") for d in data}
    out = {}
    for n in names:
        out[n] = [_num(got.get(f"{i}.{op}.{n}")) for i in range(par)]
    return out


def op_of(name):
    for seg in name.split(" -> "):
        if "Aggregate" in seg:
            return seg.replace(": ", "__").strip()
    return name.split(" -> ")[-1].replace(": ", "__").strip()


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--sql", required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--parallelism", type=int, default=3)
    ap.add_argument("--rows", type=int, default=2006000)
    ap.add_argument("--settle", type=float, default=6.0)
    ap.add_argument("--timeout", type=float, default=300.0)
    ap.add_argument("--salts", type=int, default=0)
    ap.add_argument("--hint", default="", help="作业名片段，默认从 SQL 里 INSERT INTO 的表名推")
    args = ap.parse_args()

    # hint 必须匹配 sink 表名，不是文件名：
    # 作业名形如 'insert-into_paimon.lake.skew_out'，文件名是 007_skew_stream.sql，
    # 本鱼第一次按文件名推出 'skew_stream' → 永远找不到作业。
    hint = args.hint
    if not hint:
        import re
        txt = Path(args.sql).read_text(encoding="utf-8")
        m = re.search(r"INSERT\s+INTO\s+(?:paimon\.)?(?:\w+\.)?(\w+)", txt, re.I)
        hint = m.group(1) if m else Path(args.sql).stem
    if hint.startswith("007_"):
        hint = hint[4:]

    print(f"== 清场并提交 {args.sql}（hint={hint}）")
    cancel_all()
    time.sleep(2)
    subprocess.run([DOCKER, "cp", args.sql, f"{JM}:/tmp/bm.sql"], check=True,
                   capture_output=True)
    subprocess.Popen([DOCKER, "exec", JM, "/opt/flink/bin/sql-client.sh", "-f", "/tmp/bm.sql"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    jid = None
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < 120:
        j = find_job(hint)
        if j:
            jid = j["jid"]
            break
        time.sleep(0.3)
    if not jid:
        print("[ERR] 作业没起来")
        return 1
    print(f"   jid={jid}")

    detail = http_json(f"{FLINK}/jobs/{jid}")
    vs = detail["vertices"]
    # 刚提交的作业一开始 vertices 可能是空的（detail 尚未生成），要等一下
    t_v = time.perf_counter()
    while not vs and time.perf_counter() - t_v < 60:
        time.sleep(0.5)
        detail = http_json(f"{FLINK}/jobs/{jid}")
        vs = detail.get("vertices", [])
    if not vs:
        print("[ERR] 作业 60 秒还没生成 vertex 列表")
        return 1
    src = next(v for v in vs if v["name"].startswith("Source:"))
    aggs = [v for v in vs if "Aggregate" in v["name"]]
    # 取最靠近 source 的那个聚合
    src_ids = {v["id"] for v in vs if v["name"].startswith("Source:")}
    first = None
    for v in aggs:
        if any(e.get("id") in src_ids for e in v.get("inputs", [])):
            first = v
            break
    first = first or aggs[0]

    print(f"   src  {src['name'][:44]} par={src['parallelism']}")
    print(f"   agg  {first['name'][:44]} par={first['parallelism']}")
    if len(aggs) > 1:
        print(f"   （还有 {len(aggs)-1} 个下游聚合，本脚本只测最靠近 source 的那个阶段）")

    sop, aop = op_of(src["name"]), op_of(first["name"])
    print(f"\n{'t':>6} {'源已读':>30} {'聚合busy(ms)':>34} {'源busy(ms)':>30}")
    t1 = time.perf_counter()
    read_done_at = None
    last = None
    while time.perf_counter() - t1 < args.timeout:
        try:
            a = opmetrics(jid, first["id"], aop, first["parallelism"], ["numRecordsIn"])
            ab = vmetrics(jid, first["id"], ["accumulateBusyTimeMs"], first["parallelism"])
            sb = vmetrics(jid, src["id"], ["accumulateBusyTimeMs"], src["parallelism"])
        except Exception:                                        # noqa: BLE001
            time.sleep(0.5)
            continue
        el = time.perf_counter() - t1
        tot = int(sum(a["numRecordsIn"]))
        last = {"t": el, "in": a["numRecordsIn"], "agg_busy": ab["accumulateBusyTimeMs"],
                "src_busy": sb["accumulateBusyTimeMs"]}
        if read_done_at is None and tot >= args.rows * 0.98:
            read_done_at = el
            print(f"{el:6.2f} 输入读完，再等 {args.settle}s 让聚合把尾巴处理完")
        if read_done_at is not None and el - read_done_at > args.settle:
            break
        print(f"{el:6.2f} {str([int(x) for x in a['numRecordsIn']]):>30} "
              f"{str([int(x) for x in ab['accumulateBusyTimeMs']]):>34} "
              f"{str([int(x) for x in sb['accumulateBusyTimeMs']]):>30}")
        time.sleep(0.5)

    if not last:
        print("[ERR] 没采到样")
        return 1

    busy = last["agg_busy"]
    total = sum(busy)
    mx, mn = max(busy), min(busy)
    avg = total / len(busy)
    # 核心指标：最慢 subtask 的 CPU 时间 / 平均
    ratio = mx / max(avg, 1e-9)
    idle = sum(1 for b in busy if b <= 0)

    print("\n" + "=" * 70)
    print("结果（以累计 CPU 忙碌时间度量，不是以条数）")
    print("=" * 70)
    for i, b in enumerate(busy):
        print(f"  subtask {i}: busy {b/1000:8.2f}s  ({b/max(total,1):6.2%})  "
              f"输入 {int(last['in'][i]):>9,} 条")
    print(f"\n  stage 耗时下界 = 最慢 subtask busy = {mx/1000:.2f}s")
    print(f"  平均 busy                             = {avg/1000:.2f}s")
    print(f"  max/avg（相对负载）                   = {ratio:.2f}×")
    print(f"  空闲 subtask                          = {idle} / {len(busy)}")
    print(f"  源端 busy（对照，说明是不是读取侧瓶颈） = "
          f"{[round(b/1000,2) for b in last['src_busy']]}")

    if ratio < 1.3:
        verdict = "可忽略"
    elif ratio < 2.0:
        verdict = "中度"
    else:
        verdict = "重度"
    print(f"  判定: {verdict}")

    out = ROOT / "scripts" / f"007_busy_{args.tag}.json"
    out.write_text(json.dumps({
        "job_id": jid, "sql": str(args.sql), "parallelism": first["parallelism"],
        "salts": args.salts, "rows": int(sum(last["in"])),
        "agg_busy_ms": last["agg_busy"], "src_busy_ms": last["src_busy"],
        "stage_s": round(mx / 1000, 2), "max_avg_ratio": round(ratio, 2),
        "idle_subtasks": idle, "verdict": verdict,
        "read_done_s": round(read_done_at or -1, 2),
        "note": "busy=accumulateBusyTimeMs，vertex 级 {subtask}.accumulateBusyTimeMs",
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n写出 {out}")

    cancel_all()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
