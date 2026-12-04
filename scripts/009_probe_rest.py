"""探测 Flink REST 的反压 / metrics 端点到底怎么调。

为什么单独写探针：脚本里调 backpressure 报 404 时，
无法区分「端点不存在」和「job/vertex id 拼错」，
而这两者的修法完全不同。
"""
import json
import sys
import urllib.request

sys.stdout.reconfigure(encoding="utf-8")
FLINK = "http://localhost:8081"


def get(path):
    try:
        with urllib.request.urlopen(FLINK + path, timeout=15) as r:
            return r.status, r.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")[:400]
    except Exception as e:
        return -1, str(e)[:200]


def main():
    st, body = get("/jobs/overview")
    jobs = json.loads(body)["jobs"] if st == 200 else []
    run = [j for j in jobs if j["state"] == "RUNNING"]
    print(f"RUNNING 作业 {len(run)} 个")
    if not run:
        return 1
    jid = run[0]["jid"]
    print(f"jid {jid}  name {run[0]['name']}")

    st, body = get(f"/jobs/{jid}")
    vs = json.loads(body)["vertices"]
    for v in vs:
        print(f"  vid {v['id']}  {v['name']}")

    vid = vs[0]["id"]
    print("\n--- 各端点实测 ---")
    for p in [
        f"/jobs/{jid}/vertices/{vid}/backpressure",
        f"/jobs/{jid}/vertices/{vid}/metrics?get=0.accumulateBusyTimeMs",
        f"/jobs/{jid}/vertices/{vid}/metrics?get=0.busyTimeMsPerSecond",
        f"/jobs/{jid}/vertices/{vid}/metrics?get=0.numRecordsIn,0.numRecordsOut",
        f"/jobs/{jid}/checkpoints",
    ]:
        st, body = get(p)
        tag = "OK " if st == 200 else f"ERR{st}"
        print(f"  {tag} {p.split('/')[-1][:60]}")
        print(f"       {body[:300]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
