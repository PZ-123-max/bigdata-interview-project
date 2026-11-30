"""
Q1 第四行：Flink 流模式吞吐测量。

## 为什么不用 kafka-consumer-groups.sh 采样
    那个脚本每次调用都要起一个 JVM，实测单次 2~3 秒。
    20 万条数据在 9 秒内就被消费完，采样间隔比整个实验还长，
    永远抓不到"lag 从正数变 0"的瞬间，脚本会一直等到超时。
    —— 这是本鱼第一次尝试失败的原因，记在这里免得下次再犯。

## 改用什么
    Flink REST 的 vertex metrics，纯 HTTP，单次几毫秒：
        GET /jobs/{jid}/vertices/{vid}/metrics?get=0.Source__x[1].numRecordsIn,...
    注意 operator 名字里的方括号要 URL 编码成 %5B / %5D，
    逗号分隔多个指标名，返回 [{"id":..,"value":".."}, ...]。
    `?get=0.numRecordsIn` 这种简写在 subtask 前缀上取不到值（返回 "0"），
    必须写全 `{subtask}.{operatorName}.numRecordsIn`。

## 测量口径
    t0 = 作业进入 RUNNING 的时刻（不含 JVM 启动、作业提交、部署）
    t1 = source 端累计读入条数达到总条数的时刻
    吞吐 = 总条数 / (t1 - t0)

用法：
    python scripts/bench_q1_stream.py --rows 1003000 --timeout 600
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
OUT_JSON = ROOT / "scripts" / "q1_stream_result.json"
FLINK = "http://localhost:8081"
JOB_HINT = "q1_stream_out"


def http_json(url: str, timeout: float = 5.0):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def find_running_job() -> str | None:
    data = http_json(f"{FLINK}/jobs/overview")
    for j in data.get("jobs", []):
        if JOB_HINT in j.get("name", "") and j.get("state") == "RUNNING":
            return j["jid"]
    return None


def source_vertex(jid: str) -> tuple[str, str, int]:
    """返回 (vertex_id, source_operator_name, parallelism)。"""
    detail = http_json(f"{FLINK}/jobs/{jid}")
    for v in detail.get("vertices", []):
        if v["name"].startswith("Source:"):
            # vertex name 形如 "Source: ods_orders_stream[1] -> Calc[2] -> Map"
            # 里面第一个 [n] 就是 source operator 的 subtask 前缀，但真正的
            # operator 名要去 plan 里找。这里直接用已知的拼接规则：
            # "Source__ods_orders_stream[1]"（冒号空格换下划线）
            src = v["name"].split(" -> ")[0]           # "Source: ods_orders_stream[1]"
            op = src.replace(": ", "__")               # "Source__ods_orders_stream[1]"
            return v["id"], op, v["parallelism"]
    raise RuntimeError("没找到 Source vertex")


def read_records(jid: str, vid: str, op: str, parallelism: int) -> int:
    """source 端累计读入条数（所有 subtask 求和）。"""
    keys = [f"{i}.{op}.numRecordsIn" for i in range(parallelism)]
    q = urllib.parse.quote(",".join(keys), safe=",.[]")
    data = http_json(f"{FLINK}/jobs/{jid}/vertices/{vid}/metrics?get={q}")
    return sum(int(d["value"]) for d in data if d.get("value") not in (None, ""))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, required=True, help="topic 里的总条数")
    ap.add_argument("--timeout", type=float, default=600.0)
    ap.add_argument("--interval", type=float, default=0.2)
    args = ap.parse_args()

    print(f"==> 等待作业 '{JOB_HINT}' 进入 RUNNING")
    t_wait = time.perf_counter()
    jid = None
    while time.perf_counter() - t_wait < 180:
        jid = find_running_job()
        if jid:
            break
        time.sleep(0.15)
    if not jid:
        print("[ERR] 180 秒内没抓到 RUNNING 作业")
        return 1

    t0 = time.perf_counter()
    vid, op, par = source_vertex(jid)
    print(f"    job={jid}")
    print(f"    vertex={vid}  op={op}  parallelism={par}")
    print(f"    目标条数={args.rows:,}")
    print()

    samples: list[tuple[float, int]] = []
    prev = -1
    done_at = None

    while time.perf_counter() - t0 < args.timeout:
        try:
            n = read_records(jid, vid, op, par)
        except Exception as e:                       # noqa: BLE001
            print(f"    [warn] 采样失败: {e}")
            time.sleep(args.interval)
            continue
        elapsed = time.perf_counter() - t0
        samples.append((round(elapsed, 2), n))
        if n >= args.rows:
            done_at = elapsed
            break
        if n != prev:
            print(f"    t={elapsed:6.2f}s  read={n:>9,}  ({n/max(elapsed,1e-9):>10,.0f} 条/秒)")
            prev = n
        time.sleep(args.interval)

    if done_at is None:
        last = samples[-1] if samples else (0, 0)
        print(f"[WARN] 超时未读完：{last[1]:,} / {args.rows:,}")
        return 1

    tps = args.rows / done_at
    print()
    print(f"读完 {args.rows:,} 条，耗时 {done_at:.2f}s → {tps:,.0f} 条/秒")

    # 取稳态吞吐区间（去掉最慢的首段，看峰值的 10%~90% 区间）
    steady = [s for s in samples if s[0] > done_at * 0.1]
    if len(steady) > 4:
        d_n = steady[-1][1] - steady[0][1]
        d_t = steady[-1][0] - steady[0][0]
        if d_t > 0:
            print(f"稳态区间（10%~100%）：{d_n:,} 条 / {d_t:.2f}s = {d_n/d_t:,.0f} 条/秒")

    result = {
        "job_id": jid,
        "rows": args.rows,
        "catchup_seconds": round(done_at, 2),
        "throughput_rps": round(tps),
        "parallelism": par,
        "checkpoint_interval": "2 s",
        "source": "Kafka ods_orders_stream -> Paimon q1_stream_out (append)",
        "note": "t0 = 作业 RUNNING 时刻；不含 JVM 启动与作业提交；期间 ODS/DWD 作业已 FINISHED 不占 slot 竞争",
    }
    OUT_JSON.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n写出 {OUT_JSON}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
