"""008 补充实验：排除测量顺序效应（拉丁方轮转设计）。

现象：同一个问题测了两次，结论相反 ——
  第一次（先 few 后 b240）：「598 文件比 2 文件慢 5%」
  第二次（few→many→b240 顺序）：「598 文件反而比 2 文件快 15%」
→ 说明顺序/缓存效应已经盖过文件数效应，两次数出来的都不是真信号。

设计：拉丁方轮转。三档表、三轮，每轮把顺序旋转一位，
      使每个表在每个位置各出现一次，顺序效应在汇总里互相抵消。

  轮1: few → many → b240
  轮2: many → b240 → few
  轮3: b240 → few → many

每轮每表每查询只测 1 次（共 3 轮 × 3 表 × 3 查询 = 27 个样本），
按 (表, 查询) 汇总求中位。

输出：scripts/008_order_result.json
"""

import io
import json
import re
import subprocess
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(r"D:\deepseek工作区\bigdata-interview-project")
JAR = "/opt/flink/bin/sql-client.sh"
ELAPSED_RE = re.compile(r"row(?:s)? in set \(([\d.]+) seconds?\)")

HEADER = """SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'batch';
CREATE CATALOG paimon WITH (
  'type' = 'paimon',
  'warehouse' = 's3://warehouse/',
  's3.endpoint' = 'http://seaweedfs:8333',
  's3.access-key' = 'admin',
  's3.secret-key' = 'admin12345',
  's3.path.style.access' = 'true'
);
USE CATALOG paimon;
USE lake;
"""

QUERIES = {
    "q1_count": "SELECT COUNT(*) FROM {t};",
    "q2_sum": "SELECT SUM(amt) FROM {t};",
    "q3_point": "SELECT COUNT(*), SUM(amt) FROM {t} WHERE id BETWEEN 1000 AND 1100;",
}

TABLES = ["s008_few", "s008_many", "s008_b240"]


def sh(args, timeout=600):
    p = subprocess.run(args, capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=timeout)
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def run_query(table, qkey, seq):
    sql = HEADER + "\n" + QUERIES[qkey].format(t=table) + "\n"
    local = ROOT / "sql" / f"_ord_{seq}.sql"
    io.open(local, "w", encoding="utf-8", newline="\n").write(sql)
    sh(["docker", "cp", str(local), f"lake-flink-jm:/tmp/ord_{seq}.sql"])
    local.unlink()
    t0 = time.time()
    rc, out = sh(["docker", "exec", "lake-flink-jm", JAR, "-f", f"/tmp/ord_{seq}.sql"])
    wall = time.time() - t0
    m = ELAPSED_RE.findall(out)
    server = float(m[-1]) if m else None
    return {"table": table, "query": qkey, "wall_s": round(wall, 2),
            "server_s": server, "rc": rc}


def main():
    # 拉丁方：三轮，每轮把顺序旋转一位，使每表在每个位置各出现一次
    base = ["s008_few", "s008_many", "s008_b240"]
    orders = [base[i:] + base[:i] for i in range(len(base))]

    samples = []
    seq = 0
    # 预热一次，不进统计
    print("[预热]", flush=True)
    run_query("s008_few", "q1_count", "warm")

    for r, order in enumerate(orders, 1):
        print(f"轮{r} 顺序: {' → '.join(order)}", flush=True)
        for t in order:
            for qk in QUERIES:
                seq += 1
                r_ = run_query(t, qk, f"{r}_{seq}")
                samples.append(r_)
                print(f"  {t:11s} {qk:9s} wall={r_['wall_s']:6.2f}  "
                      f"server={r_['server_s']}", flush=True)

    # 汇总：按 (table, query) 分组
    agg = {}
    for s in samples:
        if s["server_s"] is None:
            continue
        k = (s["table"], s["query"])
        agg.setdefault(k, []).append(s["server_s"])

    print("\n" + "=" * 74)
    print(f"{'表':<12}{'查询':<10}{'n':>3}{'中位':>9}{'最小':>9}{'最大':>9}  样本")
    print("-" * 74)
    summary = {}
    for (t, q), vals in sorted(agg.items(), key=lambda x: (x[0][1], x[0][0])):
        vals_s = sorted(vals)
        n = len(vals_s)
        med = vals_s[n // 2] if n % 2 else (vals_s[n // 2 - 1] + vals_s[n // 2]) / 2
        print(f"{t:<12}{q:<10}{n:>3}{med:>9.2f}{vals_s[0]:>9.2f}{vals_s[-1]:>9.2f}  {vals}")
        summary[f"{t}|{q}"] = {"n": n, "median": med, "min": vals_s[0],
                               "max": vals_s[-1], "samples": vals}

    # 对比：b240 / few 的中位比
    print("\n" + "=" * 74)
    print("598 文件 / 2 文件（中位比）")
    print("-" * 74)
    ratios = {}
    for q in QUERIES:
        a = summary.get(f"s008_few|{q}", {}).get("median")
        b = summary.get(f"s008_b240|{q}", {}).get("median")
        c = summary.get(f"s008_many|{q}", {}).get("median")
        if a and b:
            r = b / a
            ratios[q] = round(r, 3)
            extra = f"  148文件={c:.2f}s ({c/a:.2f}×)" if c else ""
            print(f"  {q:10s} few={a:.2f}s  b240={b:.2f}s  → {r:.2f}×{extra}")

    out = ROOT / "scripts" / "008_order_result.json"
    io.open(out, "w", encoding="utf-8", newline="\n").write(
        json.dumps({"design": "拉丁方轮转，3 轮 × 3 表 × 3 查询，预热 1 次不计入",
                    "note": "每轮把档位顺序旋转一位，使每表在每个位置各出现一次，"
                            "用位置交叉抵消缓存/预热顺序效应",
                    "orders": orders, "raw": samples, "summary": summary,
                    "ratio_b240_over_few": ratios},
                   ensure_ascii=False, indent=2))
    print(f"\n[JSON] {out}")


if __name__ == "__main__":
    main()
