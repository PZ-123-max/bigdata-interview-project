"""006b 对照实验：同一个故障、同一个数据量，只改 checkpoint 模式，看 sink 端差多少。

为什么不能用 Paimon 表做对照 —— 这是本实验最有价值的发现之一：

    java.lang.IllegalArgumentException: Paimon sink currently only supports
    EXACTLY_ONCE checkpoint mode. Please set execution.checkpointing.mode
    to exactly-once

Paimon 在设计上**不允许**你把语义降级成 AT_LEAST_ONCE。它用「拒绝配置」
换取了「只要跑起来就一定有 exactly-once 保证」。

所以对照实验只能换一个允许降级的 sink：用 Kafka sink 写到另一个 topic，
kill TM 之后数输出 topic 的 offset。两种模式都支持，差异能直接测出来。

  Run A: checkpoint.mode = EXACTLY_ONCE   -> 输出条数 应 == 输入条数
  Run B: checkpoint.mode = AT_LEAST_ONCE  -> 输出条数 应 >  输入条数

用法：
  python scripts/006b_control_kafka_sink.py --mode EXACTLY_ONCE
  python scripts/006b_control_kafka_sink.py --mode AT_LEAST_ONCE
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

DOCKER = r"D:\Program\resources\bin\docker.exe"
TMP = Path(r"D:\deepseek工作区")
JM, TM, KAFKA = "lake-flink-jm", "lake-flink-tm", "lake-kafka"
GROUP_IN = "eo_ctrl_in"
TOPIC_IN = "ods_orders"
TOPIC_OUT = "eo_ctrl_out"

SQL = """SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'sql-client.execution.result-mode' = 'TABLEAU';

SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.mode' = '{mode}';
SET 'execution.checkpointing.timeout' = '5 min';
SET 'execution.checkpointing.min-pause' = '3 s';

-- 源：跟 Paimon 那组完全一样
CREATE TABLE eo_src (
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
    'topic'                        = '{topic_in}',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = '{group_in}',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'false',
    'json.fail-on-missing-field'   = 'false'
);

-- 汇：Kafka sink，支持 AT_LEAST_ONCE，所以能做对照
CREATE TABLE eo_dst (
    order_id STRING,
    dt       STRING,
    amount   STRING,
    msg_seq  BIGINT
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = '{topic_out}',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format'                       = 'json',
    'sink.delivery-guarantee'      = '{guarantee}',
    'sink.transactional-id-prefix' = 'eo-ctrl-{tag}',
    -- Flink Kafka sink 默认 transaction.timeout.ms = 1 小时，
    -- 但 Kafka broker 的 transaction.max.timeout.ms 默认只有 15 分钟，
    -- 不显式压到 15 分钟以内就会一直报：
    --   KafkaException: Unexpected error in InitProducerIdResponse;
    --   The transaction timeout is larger than the maximum value allowed by
    --   the broker (as configured by transaction.max.timeout.ms).
    -- 这个坑在 at-least-once 模式不会出现（它不用事务），
    -- 所以只有跑 exactly-once 对照时才会撞上。
    'properties.transaction.timeout.ms' = '900000',
    'sink.parallelism'             = '1'
);

INSERT INTO eo_dst
SELECT order_id,
       SUBSTRING(created_at, 1, 10) AS dt,
       amount,
       msg_seq
FROM eo_src;
"""


def run(cmd, timeout=180, check=False):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, encoding="utf-8", errors="replace")
    if check and p.returncode != 0:
        raise RuntimeError(f"failed: {cmd}\n{p.stdout}\n{p.stderr}")
    return p


def dexec(container, *args, timeout=180):
    return run([DOCKER, "exec", container, *args], timeout=timeout)


def topic_total(topic: str) -> int:
    p = dexec(KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh",
              "--bootstrap-server", "localhost:9092", "--topic", topic, timeout=90)
    total = 0
    for line in (p.stdout or "").splitlines():
        parts = line.strip().split(":")
        if len(parts) >= 3:
            try:
                total += int(parts[2])
            except ValueError:
                pass
    return total


def lag() -> int:
    p = dexec(KAFKA, "/opt/kafka/bin/kafka-consumer-groups.sh",
              "--bootstrap-server", "localhost:9092", "--describe", "--group", GROUP_IN, timeout=90)
    total = 0
    for line in (p.stdout or "").splitlines():
        f = line.split()
        if len(f) >= 6 and f[0] == GROUP_IN and f[1] == TOPIC_IN:
            try:
                total += int(f[5])
            except ValueError:
                pass
    return total


def group_ready() -> bool:
    """consumer group 是否真的注册上来了。

    坑：group 还没建的时候 kafka-consumer-groups.sh 的输出里一行数据都没有，
    上面的 lag() 会返回 0，被误判成「已经消费完 / 到了阈值」。
    第一次跑这个实验就撞上了 —— 脚本在消费 13% 的时候就动手 kill，
    还自以为是在 50%。所以必须显式判断 group 存在且 offsets 非零。
    """
    p = dexec(KAFKA, "/opt/kafka/bin/kafka-consumer-groups.sh",
              "--bootstrap-server", "localhost:9092", "--describe", "--group", GROUP_IN, timeout=90)
    for line in (p.stdout or "").splitlines():
        f = line.split()
        if len(f) >= 6 and f[0] == GROUP_IN and f[1] == TOPIC_IN:
            return True
    return False


def count_committed(topic: str, expected: int, timeout_ms: int = 900000) -> int:
    """数 topic 里对 read_committed 消费者可见的消息条数。

    **不能用 kafka-get-offsets 数**。exactly-once 的 Kafka sink 走事务，
    被回滚的那批记录仍然占据 offset（只是带 abort marker），
    get-offsets 拿到的 log-end-offset 把它们也算在内 —— 会虚高。

    第一次跑的时候就是这么错的：输出 topic offset 比输入多 14.7%，
    看起来像"exactly-once 没生效"，实际是数法不对。

    **也不能用 kafka-console-consumer.sh 数**。它把每条消息**反序列化并打印**
    到 stdout，800 万条要跑十几分钟，还容易超时（实测 720s 没数完）。
    只计数不打印内容的开关（print.value=false）在 3.x 上仍会解析 JSON，依然慢。

    正确的工具是 kafka-consumer-perf-test.sh：它是纯吞吐压测工具，
    只 fetch 和计数，不解析消息体。1000 万条 6 秒数完。
    """
    conf = "/tmp/count_read_committed.properties"
    dexec(KAFKA, "bash", "-c",
          f"printf 'isolation.level=read_committed\\n' > {conf} && cat {conf}", timeout=60)
    p = dexec(
        KAFKA, "bash", "-c",
        f"/opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 "
        f"--topic {topic} --messages {expected} --timeout {timeout_ms} "
        f"--consumer.config {conf} 2>&1 | tail -1",
        timeout=timeout_ms // 1000 + 180,
    )
    for line in reversed((p.stdout or "").splitlines()):
        f = line.strip().split(",")
        # 输出列：start.time, end.time, data.consumed.in.MB, MB.sec,
        #         data.consumed.in.nMsg, nMsg.sec, ...
        if len(f) >= 6:
            try:
                return int(f[4])
            except ValueError:
                continue
    return -1


def jobs():
    p = dexec(JM, "curl", "-s", "http://localhost:8081/jobs/overview", timeout=30)
    try:
        return json.loads(p.stdout).get("jobs", [])
    except Exception:
        return []


TERMINAL = {"FINISHED", "CANCELED", "FAILED"}


def find_job(frag, states=None):
    """按名字片段找作业。

    坑：这里原本只匹配 state == "RUNNING"。但作业刚提交时是 INITIALIZING，
    事务配错时会一直停在 RESTARTING —— 脚本会误报「作业没起来」，
    实际作业已经提交了。所以默认接受所有非终止状态。
    """
    want = set(states) if states else None
    for j in jobs():
        if frag not in j.get("name", ""):
            continue
        st = j.get("state")
        if want is None:
            if st not in TERMINAL:
                return j
        elif st in want:
            return j
    return None


def ck(jid):
    p = dexec(JM, "curl", "-s", f"http://localhost:8081/jobs/{jid}/checkpoints", timeout=30)
    try:
        return json.loads(p.stdout).get("counts", {})
    except Exception:
        return {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", required=True, choices=["EXACTLY_ONCE", "AT_LEAST_ONCE"])
    ap.add_argument("--kill-at-pct", type=float, default=0.5)
    a = ap.parse_args()

    mode = a.mode
    guarantee = "exactly-once" if mode == "EXACTLY_ONCE" else "at-least-once"
    print("=" * 78)
    print(f"006b 对照实验 — checkpoint={mode} / sink.delivery-guarantee={guarantee}")
    print("=" * 78)

    print("\n[0] 清场")
    # 坑：这里原本只 cancel state == "RUNNING" 的作业。
    # 但配错事务超时的作业会一直停在 RESTARTING，它不是 RUNNING 也不是终止态，
    # 于是被漏掉 —— 它会在下一轮实验里继续往同名 topic 写，把输出条数污染掉
    # （表现为「kill 之前输出就已经比输入多了 26%」）。
    # 正确的清场是「cancel 所有非终止态作业」。
    stale = [j for j in jobs() if j.get("state") not in TERMINAL]
    for j in stale:
        print(f"    cancel 残留作业 {j['jid']} [{j.get('state')}]")
        dexec(JM, "curl", "-s", "-X", "PATCH",
              f"http://localhost:8081/jobs/{j['jid']}?mode=cancel", timeout=40)
    for _ in range(30):
        time.sleep(2)
        if not [j for j in jobs() if j.get("state") not in TERMINAL]:
            break
    leftover = [j for j in jobs() if j.get("state") not in TERMINAL]
    if leftover:
        print(f"[FATAL] 还有 {len(leftover)} 个作业没停掉，实验会被污染")
        return 1
    print("    所有作业已停")
    dexec(KAFKA, "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
          "--delete", "--group", GROUP_IN, timeout=60)
    # 重建输出 topic（必须干净）
    dexec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
          "--delete", "--topic", TOPIC_OUT, timeout=60)
    time.sleep(5)
    dexec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
          "--create", "--topic", TOPIC_OUT, "--partitions", "1", "--replication-factor", "1", timeout=60)

    in_total = topic_total(TOPIC_IN)
    print(f"    输入 topic {TOPIC_IN} 消息数 = {in_total:,}")
    print(f"    输出 topic {TOPIC_OUT} 已重建（1 分区，保证顺序可数）")

    print(f"\n[1] 提交流作业")
    sql_path = TMP / f"_eo_ctrl_{mode}.sql"
    sql_path.write_text(SQL.format(mode=mode, topic_in=TOPIC_IN, topic_out=TOPIC_OUT,
                                   group_in=GROUP_IN, guarantee=guarantee,
                                   tag=mode.lower().replace("_", "-")), encoding="utf-8")
    run([DOCKER, "cp", str(sql_path), f"{JM}:/tmp/eo_ctrl.sql"], timeout=120, check=True)
    t0 = time.time()
    subprocess.Popen([DOCKER, "exec", JM, "/opt/flink/bin/sql-client.sh", "-f", "/tmp/eo_ctrl.sql"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    job = None
    for _ in range(60):
        time.sleep(2)
        job = find_job("eo_dst")
        if job:
            break
    if not job:
        print("[FATAL] 作业没起来")
        return 1
    jid = job["jid"]
    print(f"    JID = {jid}，启动 {time.time()-t0:.1f}s")

    target = int(in_total * (1 - a.kill_at_pct))
    print(f"\n[2] 等消费到 {a.kill_at_pct*100:.0f}%（lag <= {target:,}）")
    # 坑：consumer group 还没注册时 lag() 返回 0，会被当成「已经消费完」。
    # 第一次跑这个实验就是在 13% 的时候误判成 50%，kill 得太早。
    print("    先等 consumer group 注册上……")
    for _ in range(60):
        time.sleep(2)
        if group_ready():
            print("    group 已注册")
            break
    else:
        print("[FATAL] consumer group 一直没注册，无法判断进度")
        return 1

    last = 0
    while True:
        time.sleep(3)
        L = lag()
        el = time.time() - t0
        if el - last >= 15:
            print(f"    t={el:6.1f}s lag={L:>10,} 已消费={1-L/in_total:5.1%}")
            last = el
        if L <= target:
            print(f"    到达：lag={L:,}，checkpoint completed={ck(jid).get('completed')}")
            break
        if L == 0:
            print("    [WARN] 已消费完")
            break

    before = ck(jid)
    print(f"\n[3] kill 前 checkpoint completed={before.get('completed')}")
    out_before = topic_total(TOPIC_OUT)
    print(f"    输出 topic 当前 = {out_before:,} 条")
    src_consumed_before = in_total - lag()
    print(f"    输入已消费 = {src_consumed_before:,} 条")

    print(f"\n[4] docker kill {TM}")
    tk = time.time()
    run([DOCKER, "kill", TM], timeout=120)
    time.sleep(10)
    st = next((j.get("state") for j in jobs() if j.get("jid") == jid), "GONE")
    print(f"    kill 后 10s 作业状态 = {st}")

    print(f"\n[5] 重启 TM")
    run([DOCKER, "start", TM], timeout=180)
    rec = None
    for _ in range(120):
        time.sleep(3)
        j = next((x for x in jobs() if x.get("jid") == jid), None)
        if j and j.get("state") == "RUNNING" and rec is None:
            rec = time.time()
            print(f"    恢复 RUNNING（kill 后 {rec-tk:.1f}s）")
        if lag() == 0 and j and j.get("state") == "RUNNING":
            print(f"    消费完，总耗时 {time.time()-t0:.1f}s")
            break

    print("    等 25s 让最后一个 checkpoint 落盘")
    time.sleep(25)
    after = ck(jid)

    print(f"\n[6] 停作业，数输出")
    dexec(JM, "curl", "-s", "-X", "PATCH", f"http://localhost:8081/jobs/{jid}?mode=cancel", timeout=40)
    time.sleep(10)

    # 两个数字都要拿，因为它们的差就是「测量方法」这一课的代价：
    #   log_end_offset  = kafka-get-offsets，把回滚掉的 aborted 事务记录也算进去
    #   committed       = read_committed 真消费一遍，只有对读者可见的才算
    log_end = topic_total(TOPIC_OUT)
    print(f"    log-end-offset（含已回滚事务） = {log_end:,}")
    print("    用 read_committed 只计数不解析（perf-test，快）……")
    committed = count_committed(TOPIC_OUT, expected=log_end)
    out_total = committed if committed >= 0 else log_end
    print(f"    read_committed 实际可见 = {committed:,}")

    delta = out_total - in_total
    result = {
        "mode": mode,
        "sink_guarantee": guarantee,
        "input_messages": in_total,
        "output_log_end_offset": log_end,
        "output_committed": committed,
        "output_messages": out_total,
        "aborted_hidden": (log_end - committed) if committed >= 0 else None,
        "delta": delta,
        "delta_pct": round(delta / in_total * 100, 4) if in_total else None,
        "checkpoint_before_kill": before.get("completed"),
        "checkpoint_after": after.get("completed"),
        "checkpoint_restored": after.get("restored"),
        "state_after_kill": st,
        "recovery_seconds": round(rec - tk, 1) if rec else None,
    }
    (TMP / f"_eo_ctrl_result_{mode}.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n" + "=" * 78)
    print(f"结论（{mode}）")
    print("=" * 78)
    print(f"  输入消息数       = {in_total:,}")
    print(f"  输出（read_committed 可见）= {out_total:,}")
    if committed >= 0:
        print(f"  输出（log-end-offset，虚高）= {log_end:,}  差 {log_end-committed:,} 条是回滚事务")
    print(f"  差值             = {delta:+,}  ({result['delta_pct']:+.4f}%)")
    if delta < 0:
        print("  => 丢数据")
    elif delta == 0:
        print("  => 不重不漏")
    else:
        print(f"  => 重复 {delta:,} 条")
    return 0


if __name__ == "__main__":
    sys.exit(main())
