"""探针：申一个流作业，把 vertex 里所有 operator 的 metric id 全列出来。

## 为什么要这个
    007 的第一版脚本用 `vertex_name.split(' -> ')[-1]` 取 operator 名，
    结果取到的是聚合**下游**的算子（Calc[5] / Map）。流式聚合每条输入会
    发出 (update_before, update_after) 两条更新，所以下游看到的条数
    是输入的 2 倍 —— 加盐那组跑出 total=4,011,964 ≈ 2 × 2,006,000 就是
    这个原因。两次实验测的不是同一个东西，对比无效。

    正确做法：取 vertex name 里**包含 Aggregate 的那一段**，
    直接读聚合算子自己的 numRecordsIn。
"""
from __future__ import annotations

import json
import sys
import urllib.parse
import urllib.request

sys.stdout.reconfigure(encoding="utf-8")
FLINK = "http://localhost:8081"


def http_json(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read().decode("utf-8"))


ov = http_json(f"{FLINK}/jobs/overview")
running = [j for j in ov.get("jobs", []) if j["state"] in
           ("RUNNING", "RESTARTING", "INITIALIZING", "CREATED")]
if not running:
    print("没有运行中的作业，先起一个再来")
    raise SystemExit(1)

j = running[0]
jid = j["jid"]
print(f"作业 {jid[:8]}  {j['name']}")
d = http_json(f"{FLINK}/jobs/{jid}")

for v in d["vertices"]:
    print(f"\n=== vertex {v['id'][:8]}  par={v['parallelism']}")
    print(f"    name: {v['name']}")
    try:
        ids = http_json(f"{FLINK}/jobs/{jid}/vertices/{v['id']}/metrics")
    except Exception as e:                              # noqa: BLE001
        print(f"    [warn] {e}")
        continue
    # 只看第一个 subtask 的，名字去掉前缀就够看清有哪几个 operator
    ops = sorted({i["id"].split(".", 1)[1] for i in ids if "." in i["id"]})
    print(f"    共 {len(ids)} 个 metric，涉及 {len(ops)} 个 operator:")
    for o in ops:
        print(f"      {o}")
