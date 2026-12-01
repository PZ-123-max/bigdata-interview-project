"""007 数据倾斜实测：在流作业上取每个 subtask 的累计读入条数，量化倾斜。

## 度量什么
    Flink 做 `GROUP BY bkt` 时，Source -> (shuffle by bkt) -> HashAggregate。
    倾斜体现在 HashAggregate 各 subtask 的 numRecordsIn 差异上，
    而不是 Source 上（Source 是按 Kafka 分区均分的，永远均匀）。

    所以本脚本抓的是**聚合算子**的 vertex，不是 source vertex。

## 为什么必须边跑边采
    FINISHED 作业的 vertex metrics 返回空数组（m03243 实测）。
    所以要起长跑流作业，采样期间一直 RUNNING。

## 倾斜严重程度的判断标准（先写下再跑，避免事后瞎解释）
    - max/min < 1.5   → 可忽略，不用治
    - 1.5 ~ 3         → 轻度，任务时长被拖长但可接受
    - 3 ~ 10          → 中度，值得做两阶段聚合或加盐
    - > 10            → 重度，会明显拖垮整个 stage 的完成时间
    真正的判据不是比值本身，而是 **最慢 subtask 决定 stage 完成时间**：
    stage 耗时 ≈ max(subtask 耗时)，所以 max/min = 10 意味着 90% 的
    算力在等一个 task。

用法：
    python scripts/007_skew_measure.py --rows 2006000 --interval 0.4
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
SQL = ROOT / "sql" / "007_skew_stream.sql"
OUT = ROOT / "scripts" / "007_skew_result.json"
FLINK = "http://localhost:8081"
JOB_HINT = "skew_out"
# 由 --sql 文件名推出的作业名片段，覆盖 JOB_HINT 的写死值。
# 例：--sql sql/007_skew_heavy.sql → 'skew_heavy'
job_hint_override: str = ""
JM = "lake-flink-jm"

DOCKER = r"D:\Program\resources\bin\docker.exe"


def sh(args: list[str], timeout: float = 300.0, check: bool = False) -> tuple[int, str]:
    p = subprocess.run(args, capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=timeout)
    out = (p.stdout or "") + (p.stderr or "")
    if check and p.returncode != 0:
        raise RuntimeError(f"命令失败({p.returncode}): {' '.join(args)}\n{out[-2000:]}")
    return p.returncode, out


def http_json(url: str, timeout: float = 5.0):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def cancel_all_jobs() -> int:
    """清场：取消所有非终止态作业，避免上一轮的指标混进来。"""
    n = 0
    try:
        data = http_json(f"{FLINK}/jobs/overview")
    except Exception:
        return 0
    for j in data.get("jobs", []):
        if j.get("state") not in ("FINISHED", "CANCELED", "FAILED"):
            try:
                req = urllib.request.Request(
                    f"{FLINK}/jobs/{j['jid']}?mode=cancel", method="PATCH")
                urllib.request.urlopen(req, timeout=10).read()
                n += 1
                print(f"    cancelled {j['jid'][:8]} {j.get('name','')[:50]}")
            except Exception as e:                       # noqa: BLE001
                print(f"    [warn] 取消失败 {j['jid'][:8]}: {e}")
    if n:
        time.sleep(4)
    return n


def find_job(states: set[str] | None = None) -> dict | None:
    """按 job hint 找作业。

    踩过的坑：JOB_HINT 原来写死 'skew_out'，跑 skew_heavy 那组时作业明明已经
    RUNNING，脚本却报「180 秒内没进 RUNNING」—— 因为名字里没有 'skew_out'。
    现在 hint 由 --sql 的文件名推出（去掉扩展名、去掉 007_ 前缀）。
    """
    states = states or {"RUNNING", "INITIALIZING", "CREATED", "RESTARTING", "RECONCILING"}
    hints = [JOB_HINT] if JOB_HINT else []
    if job_hint_override:
        hints = [job_hint_override]
    data = http_json(f"{FLINK}/jobs/overview")
    for j in data.get("jobs", []):
        name = j.get("name", "")
        if any(h in name for h in hints) and j.get("state") in states:
            return j
    return None


def agg_vertices(jid: str) -> list[dict]:
    """找出所有聚合 vertex（排除 source 和 sink）。

    注意算子命名随执行模式变（本机实测）：
      - 批模式（execution.runtime-mode=batch）→ HashAggregate[n]
      - 流模式（execution.runtime-mode=streaming）→ GroupAggregate[n]
    本鱼第一次只匹配 HashAggregate，流作业上直接找不到 vertex，报
    「没找到 HashAggregate vertex」。所以这里两个都要认。
    """
    detail = http_json(f"{FLINK}/jobs/{jid}")
    out = []
    for v in detail.get("vertices", []):
        name = v.get("name", "")
        if name.startswith("Source:") or name.startswith("Writer"):
            continue
        if "Aggregate" in name:
            out.append(v)
    return out


def first_agg_vertex(jid: str) -> dict | None:
    """取**最靠近 source** 的那个聚合 vertex。

    加盐版有两个 GroupAggregate（阶段一 GROUP BY bkt,sk；阶段二 GROUP BY bkt），
    随便挑一个会测错阶段。取 id 排在最小的那个不一定对，所以按
    「input edge 来自 Source vertex」来判定。
    """
    detail = http_json(f"{FLINK}/jobs/{jid}")
    verts = detail.get("vertices", [])
    source_ids = {v["id"] for v in verts if v["name"].startswith("Source:")}
    for v in verts:
        if "Aggregate" not in v.get("name", ""):
            continue
        for e in v.get("inputs", []):
            if e.get("id") in source_ids:
                return v
    # 兜底：没有直接接 source 的（中间隔了 Calc），返回第一个聚合 vertex
    for v in verts:
        if "Aggregate" in v.get("name", ""):
            return v
    return None


def records_in(jid: str, vid: str, op: str, par: int) -> list[int]:
    """取某 vertex 每个 subtask 的 numRecordsIn，返回按 subtask 顺序的列表。"""
    keys = [f"{i}.{op}.numRecordsIn" for i in range(par)]
    q = urllib.parse.quote(",".join(keys), safe=",.[]")
    data = http_json(f"{FLINK}/jobs/{jid}/vertices/{vid}/metrics?get={q}")
    got = {d["id"]: d.get("value") for d in data}
    res = []
    for i in range(par):
        v = got.get(f"{i}.{op}.numRecordsIn")
        res.append(int(v) if v not in (None, "") else 0)
    return res


def operator_name(vertex_name: str) -> str:
    """从 vertex name 里抽出**聚合算子自己**的名字。

    vertex name 形如 'GroupAggregate[4] -> Calc[5] -> ConstraintEnforcer[6] -> Map'。
    本鱼第一版取 `split(' -> ')[-1]`（最后一段），结果拿到的是聚合**下游**的
    Calc[5]/Map —— 流式聚合每条输入发 (update_before, update_after) 两条更新，
    下游看到的条数是输入的 2 倍。加盐那组测出 total=4,011,964 ≈ 2×2,006,000
    就是这个原因，两次实验测的根本不是同一个指标。

    正确做法：取含 'Aggregate' 的那一段。
    """
    for seg in vertex_name.split(" -> "):
        if "Aggregate" in seg:
            return seg.replace(": ", "__").strip()
    return vertex_name.split(" -> ")[0].replace(": ", "__").strip()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=2006000)
    ap.add_argument("--interval", type=float, default=0.4)
    ap.add_argument("--timeout", type=float, default=600.0)
    ap.add_argument("--parallelism", type=int, default=3,
                    help="覆盖 SQL 里的 parallelism.default，用来观察倾斜随并行度的变化")
    ap.add_argument("--sql", default=str(SQL), help="换成加了盐的版本做对照")
    ap.add_argument("--tag", default="", help="结果文件名后缀")
    ap.add_argument("--salts", type=int, default=0, help="盐的个数（0 表示不加盐）")
    ap.add_argument("--note", default="", help="附加到结果的说明")
    args = ap.parse_args()

    # 从 SQL 文件名推出作业名片段，避免 find_job 盯着写死的 'skew_out'
    global job_hint_override
    stem = Path(args.sql).stem            # 007_skew_heavy
    if stem.startswith("007_"):
        job_hint_override = stem[4:]      # skew_heavy
    print(f"   job hint = {job_hint_override or JOB_HINT}")

    print("== 1) 清场：取消所有非终止态作业")
    cancel_all_jobs()

    print("\n== 2) 检查 slot 容量")
    # 踩过的坑：并行度 6 但 TM 只有 4 个 slot 时，作业会一直卡在 RESTARTING，
    # metrics 全 0，脚本会白等 200 秒并打出「6 个 task 全空闲」这种误导性结论。
    try:
        tms = http_json(f"{FLINK}/taskmanagers")
        total_slots = sum(t["slotsNumber"] for t in tms.get("taskmanagers", []))
        free_slots = sum(t["freeSlots"] for t in tms.get("taskmanagers", []))
        print(f"   TM 数={len(tms.get('taskmanagers', []))}  slot 总数={total_slots}  空闲={free_slots}")
        if args.parallelism > total_slots:
            print(f"[ERR] 并行度 {args.parallelism} > slot 总数 {total_slots}，作业起不来")
            print("      调大 parallelism 前先改 docker/.env 里的 taskmanager.numberOfTaskSlots")
            return 2
    except Exception as e:                               # noqa: BLE001
        print(f"   [warn] 查不到 slot 信息: {e}")

    print("\n== 3) 确认 topic 就绪")
    rc, out = sh([DOCKER, "exec", "-u", "0", "lake-kafka",
                  "/opt/kafka/bin/kafka-get-offsets.sh",
                  "--bootstrap-server", "localhost:9092", "--topic", "ods_orders_skew"])
    total = sum(int(x.split(":")[2]) for x in out.splitlines() if x.count(":") == 2)
    print(f"   ods_orders_skew 现有 {total:,} 条")
    if total == 0:
        print("[ERR] topic 空，先灌数")
        return 1

    print("\n== 3) 提交流作业")
    sql_text = Path(args.sql).read_text(encoding="utf-8")
    # 把 SQL 里的 parallelism.default 换掉（用正则，避免依赖固定行号）
    sql_text = re.sub(r"SET 'parallelism\.default' = '\d+';",
                      f"SET 'parallelism.default' = '{args.parallelism}';", sql_text)
    tmp_sql = Path(args.sql).with_suffix(f".p{args.parallelism}.sql")
    tmp_sql.write_text(sql_text, encoding="utf-8")
    sh([DOCKER, "cp", str(tmp_sql), f"{JM}:/tmp/007.sql"], check=True)
    rc, out = sh([DOCKER, "exec", JM, "/opt/flink/bin/sql-client.sh", "-f", "/tmp/007.sql"],
                 timeout=120)
    m = re.search(r"Job ID:\s*([0-9a-f]{32})", out)
    if not m:
        print(out[-3000:])
        print("[ERR] 没拿到 Job ID")
        return 1
    jid = m.group(1)
    print(f"   job = {jid}")

    print("\n== 4) 等作业 RUNNING")
    t0 = time.perf_counter()
    job = None
    while time.perf_counter() - t0 < 180:
        job = find_job({"RUNNING"})
        if job:
            break
        time.sleep(0.3)
    if not job:
        print("[ERR] 180 秒内没进 RUNNING")
        return 1
    print(f"   RUNNING，用时 {time.perf_counter()-t0:.1f}s")

    print("\n== 5) 定位聚合算子")
    t_find = time.perf_counter()
    vinfo = None
    while time.perf_counter() - t_find < 60:
        vinfo = first_agg_vertex(jid)
        if vinfo:
            break
        time.sleep(0.5)
    if not vinfo:
        print("[ERR] 没找到聚合 vertex")
        return 1
    vid = vinfo["id"]
    op = operator_name(vinfo["name"])
    par = vinfo["parallelism"]
    print(f"   vertex={vid[:8]} par={par}")
    print(f"   name  ={vinfo['name']}")
    print(f"   op    ={op}")

    print(f"\n== 6) 采样（每 {args.interval}s，最多 {args.timeout}s）")
    samples = []
    prev = None
    t_start = time.perf_counter()
    while time.perf_counter() - t_start < args.timeout:
        try:
            vals = records_in(jid, vid, op, par)
        except Exception as e:                           # noqa: BLE001
            print(f"   [warn] {e}")
            time.sleep(args.interval)
            continue
        el = time.perf_counter() - t_start
        tot = sum(vals)
        samples.append({"t": round(el, 2), "per_subtask": vals, "total": tot})
        if vals != prev:
            print(f"   t={el:6.2f}s  total={tot:>10,}  {vals}")
            prev = vals
        if tot >= total:
            print(f"   已读满 {total:,} 条，停止采样")
            break
        time.sleep(args.interval)

    if not samples:
        print("[ERR] 没采到样")
        return 1

    final = samples[-1]["per_subtask"]
    mx, mn = max(final), min(final)
    # 分母为 0 时 max/min 没有意义（会打出 1603210× 这种荒谬数字），
    # 改用「最慢 / 平均」和「空闲 task 数」两个指标表达。这是本鱼第一次
    # 跑出 [402790, 0, 1603210] 时踩的坑：max/min=1603210× 完全没有信息量。
    avg = sum(final) / len(final)
    ratio_active = mx / max([v for v in final if v > 0] or [1])
    idle = sum(1 for v in final if v == 0)

    print("\n" + "=" * 72)
    print("结果")
    print("=" * 72)
    for i, v in enumerate(final):
        print(f"  subtask {i}: {v:>10,} 条  ({v/max(sum(final),1):6.2%})")
    print(f"  最大 / 平均（相对负载）    = {mx/max(avg,1):.2f}×")
    print(f"  最大 / 最小非空闲          = {ratio_active:.2f}×")
    print(f"  空闲 subtask 数            = {idle} / {len(final)}")

    # 判据用「最大/平均」，因为它对 0 值不敏感，且直接对应「算力浪费比例」
    if mx / max(avg, 1) < 1.5:
        verdict = "可忽略"
    elif mx / max(avg, 1) < 3:
        verdict = "中度：最慢 task 的耗时决定 stage 完成时间"
    else:
        verdict = "重度：少数 task 承担大部分负载，其余在等"
    if idle:
        verdict += f"；另有 {idle} 个 task 完全空闲（key 太少，hash 没铺开）"
    print(f"  判定: {verdict}")

    # 按时间轴看是否有 subtask 早早闲着
    print("\n  时间轴（累计条数）:")
    for s in samples[::max(1, len(samples)//10)]:
        print(f"    t={s['t']:6.2f}s  {s['per_subtask']}")

    result = {
        "job_id": jid,
        "vertex_id": vid,
        "vertex_name": vinfo["name"],
        "parallelism": par,
        "topic_rows": total,
        "final_per_subtask": final,
        "max_avg_ratio": round(mx / max(avg, 1), 2),
        "max_min_active_ratio": round(ratio_active, 2),
        "idle_subtasks": idle,
        "verdict": verdict,
        "salts": args.salts,
        "sample_interval_s": args.interval,
        "n_samples": len(samples),
        "note": args.note,
        "samples": samples,
    }
    out_path = OUT if not args.tag else OUT.with_name(f"007_skew_result_{args.tag}.json")
    out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n写出 {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
