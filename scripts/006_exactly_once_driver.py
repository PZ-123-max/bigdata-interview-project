"""006 exactly-once 实验 driver —— 受控打断，同一套流程跑两种 checkpoint 模式。

为什么要自动化而不是手动操作：
  第一次手动试的时候，8M 条 40 秒就消费完了，等我敲完命令作业已经结束。
  数据消费速度比人手快，只能靠脚本盯 lag 到阈值再动手。

实验设计（这是重点）：
  Run A: checkpoint 模式 = EXACTLY_ONCE，中途 kill TM
  Run B: checkpoint 模式 = AT_LEAST_ONCE，中途 kill TM
  两次的输入完全相同（同一个 Kafka topic、同一个起点），唯一变量是 checkpoint 模式。

  预期：
    A: sink 行数 == Kafka 消息总数        （两阶段提交，未提交数据丢弃重读，不重不漏）
    B: sink 行数 >  Kafka 消息总数        （offset 和 sink 状态不是原子提交，
                                           重启后从更早的位置重读，已提交的数据被重复写）

  这个对照才是能讲的东西 —— 不是"我配了 exactly-once 所以它是对的"，
  而是"我把语义调松一档，同一个故障就真的多出 N 条"。

用法：
  python scripts/006_exactly_once_driver.py --mode EXACTLY_ONCE
  python scripts/006_exactly_once_driver.py --mode AT_LEAST_ONCE
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

DOCKER = r"D:\Program\resources\bin\docker.exe"
PROJ = Path(r"D:\deepseek工作区\bigdata-interview-project")
TMP = Path(r"D:\deepseek工作区")
JM = "lake-flink-jm"
TM = "lake-flink-tm"
KAFKA = "lake-kafka"
GROUP = "eo_reader"
TOPIC = "ods_orders"

SQL_TEMPLATE = """SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'table.local-time-zone' = 'Asia/Shanghai';

-- checkpoint 语义由参数决定，这是本次实验唯一的自变量
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.mode' = '{mode}';
SET 'execution.checkpointing.timeout' = '5 min';
SET 'execution.checkpointing.min-pause' = '3 s';

CREATE CATALOG paimon WITH (
    'type'                 = 'paimon',
    'warehouse'            = 's3://warehouse/',
    's3.endpoint'          = 'http://seaweedfs:8333',
    's3.access-key'        = 'admin',
    's3.secret-key'        = 'admin12345',
    's3.path.style.access' = 'true'
);

USE CATALOG default_catalog;
DROP TABLE IF EXISTS eo_orders_kafka;
CREATE TABLE eo_orders_kafka (
    order_id      STRING,
    user_id       STRING,
    product_id    STRING,
    quantity      STRING,
    amount        STRING,
    `status`      STRING,
    created_at    STRING,
    paid_at       STRING,
    source_system STRING,
    ingest_time   STRING,
    msg_seq       BIGINT
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = '{topic}',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = '{group}',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

USE CATALOG paimon;
USE lake;
DROP TABLE IF EXISTS eo_stream_out;
CREATE TABLE eo_stream_out (
    order_id  STRING,
    dt        STRING,
    amount    DECIMAL(18, 2),
    msg_seq   BIGINT,
    loaded_at TIMESTAMP(3)
) WITH (
    'bucket'                 = '1',
    'bucket-key'             = 'order_id',
    'snapshot.time-retained' = '2 h',
    'sink.parallelism'       = '1'
);

INSERT INTO eo_stream_out
SELECT order_id,
       SUBSTRING(created_at, 1, 10) AS dt,
       CAST(REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') AS DECIMAL(18, 2)) AS amount,
       msg_seq,
       CURRENT_TIMESTAMP AS loaded_at
FROM default_catalog.default_database.eo_orders_kafka;
"""

COUNT_SQL = """SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'batch';
CREATE CATALOG paimon WITH ('type'='paimon','warehouse'='s3://warehouse/','s3.endpoint'='http://seaweedfs:8333','s3.access-key'='admin','s3.secret-key'='admin12345','s3.path.style.access'='true');
USE CATALOG paimon;
USE lake;
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT order_id) AS distinct_oid,
       MIN(msg_seq) AS min_seq, MAX(msg_seq) AS max_seq,
       COUNT(*) - COUNT(DISTINCT CONCAT(CAST(msg_seq AS STRING), '|', order_id)) AS dup_pairs
FROM eo_stream_out;
"""


def run(cmd, timeout=120, check=False):
    """跑一条 docker 命令，返回 (rc, stdout, stderr)。"""
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, encoding="utf-8", errors="replace")
    if check and p.returncode != 0:
        raise RuntimeError(f"cmd failed: {cmd}\n{p.stdout}\n{p.stderr}")
    return p.returncode, p.stdout, p.stderr


def dexec(container, *args, timeout=120):
    return run([DOCKER, "exec", container, *args], timeout=timeout)


def cp_in(local: Path, container: str, remote: str):
    run([DOCKER, "cp", str(local), f"{container}:{remote}"], timeout=180, check=True)


def kafka_total_offsets() -> int:
    rc, out, err = dexec(KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh",
                         "--bootstrap-server", "localhost:9092", "--topic", TOPIC, timeout=60)
    total = 0
    for line in (out or "").splitlines():
        line = line.strip()
        if not line or ":" not in line:
            continue
        parts = line.split(":")
        if len(parts) >= 3:
            try:
                total += int(parts[2])
            except ValueError:
                pass
    return total


def consumer_lag() -> int:
    rc, out, err = dexec(KAFKA, "/opt/kafka/bin/kafka-consumer-groups.sh",
                         "--bootstrap-server", "localhost:9092", "--describe", "--group", GROUP, timeout=60)
    total = 0
    for line in (out or "").splitlines():
        f = line.split()
        if len(f) >= 6 and f[0] == GROUP and f[1] == TOPIC:
            try:
                total += int(f[5])
            except ValueError:
                pass
    return total


def job_list():
    rc, out, err = dexec(JM, "curl", "-s", "http://localhost:8081/jobs/overview", timeout=30)
    try:
        return json.loads(out).get("jobs", [])
    except Exception:
        return []


def find_job(name_fragment: str, state: str = "RUNNING"):
    for j in job_list():
        if name_fragment in j.get("name", "") and j.get("state") == state:
            return j
    return None


def ckpt_counts(jid: str):
    rc, out, err = dexec(JM, "curl", "-s", f"http://localhost:8081/jobs/{jid}/checkpoints", timeout=30)
    try:
        return json.loads(out).get("counts", {})
    except Exception:
        return {}


def sql_client(path_in_container: str, timeout=1800, background=False):
    cmd = [DOCKER, "exec", JM, "/opt/flink/bin/sql-client.sh", "-f", path_in_container]
    if background:
        # 流作业不返回，必须后台起
        p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return p, None, None
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout,
                       encoding="utf-8", errors="replace")
    return None, p.returncode, (p.stdout or "") + (p.stderr or "")


def parse_count_output(text: str):
    """从 sql-client 的表格输出里抠 total_rows。"""
    rows = []
    for line in (text or "").splitlines():
        if line.startswith("|") and "total_rows" not in line and "---" not in line:
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if cells and cells[0].isdigit():
                rows.append(cells)
    if not rows:
        return None
    # 取最后一次出现的完整行（流式 changelog 会打多行）
    c = rows[-1]
    return {
        "total_rows": int(c[0]) if c[0].isdigit() else None,
        "distinct_oid": int(c[1]) if len(c) > 1 and c[1].isdigit() else None,
        "min_seq": int(c[2]) if len(c) > 2 and c[2].lstrip("-").isdigit() else None,
        "max_seq": int(c[3]) if len(c) > 3 and c[3].lstrip("-").isdigit() else None,
        "dup_pairs": int(c[4]) if len(c) > 4 and c[4].isdigit() else None,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True, choices=["EXACTLY_ONCE", "AT_LEAST_ONCE"])
    ap.add_argument("--kill-at-pct", type=float, default=0.45,
                    help="消费到多少比例时 kill TM（默认 45%%）")
    args = ap.parse_args()

    mode = args.mode
    print("=" * 78)
    print(f"006 exactly-once 实验 — checkpoint mode = {mode}")
    print("=" * 78)

    # ---------- 0. 清场 ----------
    print("\n[0] 清场：停旧作业 / 删 consumer group / 删输出表")
    for j in job_list():
        if j.get("state") == "RUNNING":
            dexec(JM, "curl", "-s", "-X", "PATCH",
                  f"http://localhost:8081/jobs/{j['jid']}?mode=cancel", timeout=30)
    time.sleep(4)
    dexec(KAFKA, "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
          "--delete", "--group", GROUP, timeout=60)

    drop_path = TMP / "_eo_drop.sql"
    drop_path.write_text(COUNT_SQL.split("FROM eo_stream_out")[0].replace(
        "SELECT", "-- noop\nSELECT").split("-- noop")[0] + "DROP TABLE IF EXISTS eo_stream_out;\n",
        encoding="utf-8")
    cp_in(drop_path, JM, "/tmp/eo_drop.sql")
    sql_client("/tmp/eo_drop.sql", timeout=300)

    total_offsets = kafka_total_offsets()
    print(f"    Kafka 消息总数（offset 合计，producer 重试产生的重复也算在内）= {total_offsets:,}")
    if total_offsets == 0:
        print("[FATAL] topic 是空的，先灌数")
        return 1

    # ---------- 1. 起作业 ----------
    print(f"\n[1] 提交流作业（{mode}，parallelism=1）")
    sql_path = TMP / f"_eo_{mode}.sql"
    sql_path.write_text(SQL_TEMPLATE.format(mode=mode, topic=TOPIC, group=GROUP), encoding="utf-8")
    cp_in(sql_path, JM, "/tmp/eo_run.sql")
    t_start = time.time()
    sql_client("/tmp/eo_run.sql", background=True)

    # 等作业 RUNNING
    job = None
    for _ in range(60):
        time.sleep(2)
        job = find_job("eo_stream_out")
        if job:
            break
    if not job:
        print("[FATAL] 作业没起来")
        return 1
    jid = job["jid"]
    print(f"    作业 JID = {jid}，启动耗时 {time.time()-t_start:.1f}s")

    # ---------- 2. 等消费到阈值 ----------
    target_lag = int(total_offsets * (1 - args.kill_at_pct))
    print(f"\n[2] 等消费进度：lag 降到 {target_lag:,} 以下就动手（= 已消费 {args.kill_at_pct*100:.0f}%）")
    last_report = 0
    while True:
        time.sleep(3)
        lag = consumer_lag()
        elapsed = time.time() - t_start
        if elapsed - last_report >= 15:
            print(f"    t={elapsed:6.1f}s  lag={lag:>10,}  已消费={1-lag/total_offsets:5.1%}")
            last_report = elapsed
        if lag <= target_lag:
            ck = ckpt_counts(jid)
            print(f"    到达阈值：lag={lag:,}，已完成 checkpoint={ck.get('completed')}")
            break
        if lag == 0:
            print("    [WARN] 已消费完但没到阈值，数据量不够大，打断窗口太窄")
            break

    # ---------- 3. 检查点快照 ----------
    ck_before = ckpt_counts(jid)
    print(f"\n[3] kill 前 checkpoint 状态：completed={ck_before.get('completed')}")

    # ---------- 4. kill TM ----------
    print(f"\n[4] docker kill {TM}（模拟 TaskManager 崩溃）")
    t_kill = time.time()
    rc, out, err = run([DOCKER, "kill", TM], timeout=120)
    print(f"    kill 返回 rc={rc}")

    # ---------- 5. 等作业反应 ----------
    time.sleep(10)
    job_now = None
    for j in job_list():
        if j.get("jid") == jid:
            job_now = j
    state_after_kill = job_now.get("state") if job_now else "GONE"
    print(f"\n[5] kill 后 10s 作业状态 = {state_after_kill}")

    # ---------- 6. 重启 TM ----------
    print(f"\n[6] 重启 TM")
    rc, out, err = run([DOCKER, "start", TM], timeout=180)
    print(f"    start 返回 rc={rc}")
    t_restart = time.time()

    # ---------- 7. 等作业恢复 + 消费完 ----------
    print(f"\n[7] 等作业恢复并消费完剩余数据")
    recovered_at = None
    for _ in range(120):
        time.sleep(3)
        j = None
        for x in job_list():
            if x.get("jid") == jid:
                j = x
        if j and j.get("state") == "RUNNING" and recovered_at is None:
            recovered_at = time.time()
            print(f"    作业恢复 RUNNING（kill 后 {recovered_at - t_kill:.1f}s）")
        lag = consumer_lag()
        if lag == 0 and j and j.get("state") == "RUNNING":
            elapsed = time.time()
            print(f"    消费完成，总耗时 {elapsed - t_start:.1f}s")
            break

    # 再等 20 秒，让最后一次 checkpoint 落盘
    print("    再等 20s 让最后一个 checkpoint 落盘...")
    time.sleep(20)
    ck_after = ckpt_counts(jid)
    print(f"    checkpoint：completed={ck_after.get('completed')} restored={ck_after.get('restored')}")

    # ---------- 8. 停作业，数 sink ----------
    print(f"\n[8] 停作业，统计 sink 端")
    dexec(JM, "curl", "-s", "-X", "PATCH", f"http://localhost:8081/jobs/{jid}?mode=cancel", timeout=30)
    time.sleep(8)

    # 统计 SQL 写到固定文件，避免 _eo_cnt.sql 不存在时静默失败
    (TMP / "_eo_cnt.sql").write_text(COUNT_SQL, encoding="utf-8")
    cp_in(TMP / "_eo_cnt.sql", JM, "/tmp/eo_cnt.sql")
    _, cnt_rc, cnt_out = sql_client("/tmp/eo_cnt.sql", timeout=600)
    stat = parse_count_output(cnt_out)
    if stat is None:
        print(f"    [WARN] 没解析出统计结果，原始输出尾部：\n{(cnt_out or '')[-1500:]}")
    print(f"    统计结果：{stat}")

    # ---------- 9. 结论 ----------
    result = {
        "mode": mode,
        "kafka_offsets_total": total_offsets,
        "kill_at_lag": consumer_lag(),
        "checkpoint_before_kill": ck_before.get("completed"),
        "checkpoint_after": ck_after.get("completed"),
        "checkpoint_restored": ck_after.get("restored"),
        "state_after_kill": state_after_kill,
        "recovery_seconds": round(recovered_at - t_kill, 1) if recovered_at else None,
        "sink": stat,
    }
    if stat and stat.get("total_rows") is not None:
        result["delta"] = stat["total_rows"] - total_offsets
        result["delta_pct"] = round((stat["total_rows"] - total_offsets) / total_offsets * 100, 4)

        print("\n" + "=" * 78)
        print(f"结论（{mode}）")
        print("=" * 78)
        print(f"  Kafka 消息总数      : {total_offsets:,}")
        print(f"  sink 行数           : {stat['total_rows']:,}")
        print(f"  差值                : {result['delta']:+,}  ({result['delta_pct']:+.4f}%)")
        print(f"  sink 去重后 order_id: {stat['distinct_oid']:,}")
        if result["delta"] < 0:
            print("  => 丢数据了。EXACTLY_ONCE 不该丢，检查 HDFS/S3 是否真支持原子 rename")
        elif result["delta"] == 0:
            print("  => 不重不漏，符合 EXACTLY_ONCE 预期")
        else:
            print(f"  => 重复写入 {result['delta']:,} 条，符合 AT_LEAST_ONCE 预期")

    out_path = TMP / f"_eo_result_{mode}.json"
    out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n结果已写 {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
