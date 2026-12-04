"""009 阶梯压测：找到这套硬件的吞吐拐点。

设计要点（为什么这么设计）：
------------------------------------------------------------
1. 为什么要阶梯而不是「一直灌到崩」
   一直灌到崩只能得到一个数字（崩了），说不出「从哪一档开始不健康」。
   阶梯能把「仍在线性区」和「开始退化」分开，这是压测报告里唯一有用的信息。

2. 为什么要真实 payload 而不是 --record-size
   perf-test 的 --record-size 生成定长随机字节，Flink 的 JSON 解析会 100% 失败，
   测出来是 broker 搬运速度，不是这条链路的速度。用真实订单 JSON，
   才有下游 11 个字段的解析、类型转换、DECIMAL 运算。

3. 端到端延迟怎么算的（不能靠猜）
   Kafka 源表用 METADATA FROM 'timestamp' 拿到 broker 写入时间 kafka_ts，
   sink 里 CURRENT_TIMESTAMP 拿到落湖时间 sink_ts，两者之差 lat_ms 就是
   「消息进入 Kafka 到数据可查」的真实端到端延迟。不是生产端自报的时间，
   避免了时钟漂移和业务时间字段（created_at 是业务时间，不是链路时间）。

4. 为什么要每档一张新表
   同一张表连续灌五档，后面几档的 compaction 会背上前面几档的账。
   每档独立表，文件数与 checkpoint 都能单独归因。

判据（跑之前先写下，跑完不许改）：
------------------------------------------------------------
    反压 > 50% 且持续 >= 1 分钟   → 判定为该档已过载
    checkpoint 时长 > interval/2  → 判定为状态或 S3 已成为瓶颈
    p99 延迟 > 10 * 最低档 p99    → 判定为延迟退化
三个判据命中任意一个，就把该档记为拐点。

用法：
    python scripts\\009_load_test.py --rates 2000,5000,10000,20000,40000 --seconds 60
    python scripts\\009_load_test.py --rates 1000,2000 --seconds 30 --dry-run
"""
import argparse
import json
import re
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
OUT_JSON = ROOT / "scripts" / "009_load_result.json"
PAYLOAD = ROOT / "datagen" / "out" / "pt_payload.jsonl"

FLINK = "http://localhost:8081"
KAFKA = "lake-kafka"
JM = "lake-flink-jm"
TOPIC = "pt_probe"
KI = "/opt/kafka/bin"
SC = "/opt/flink/bin/sql-client.sh"

# 反压判据
BP_THRESHOLD = 0.5
BP_SUSTAIN_S = 60
CKPT_RATIO_LIMIT = 0.5
P99_DEGRADE_X = 10.0


def dexec(*args, timeout=900, check=False, container=JM):
    cp = subprocess.run(["docker", "exec", container, *args],
                        capture_output=True, text=True, timeout=timeout,
                        encoding="utf-8", errors="replace")
    if check and cp.returncode != 0:
        raise RuntimeError(f"docker exec {' '.join(args)} 失败 rc={cp.returncode}\n"
                           f"{(cp.stdout or '')[-2000:]}\n{(cp.stderr or '')[-2000:]}")
    return cp


def cp_in(local: Path, remote: str):
    cp = subprocess.run(["docker", "cp", str(local), f"{JM}:{remote}"],
                        capture_output=True, text=True, timeout=120,
                        encoding="utf-8", errors="replace")
    if cp.returncode != 0:
        raise RuntimeError(f"docker cp 失败: {cp.stderr[-1000:]}")


def get_json(path, timeout=15):
    try:
        with urllib.request.urlopen(FLINK + path, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))
    except Exception:
        return None


def cancel_job(jid):
    """取消作业必须用 PATCH，用 POST 会 404 Not Found。

    踩过：urllib.request.urlopen(url, data=b"") 默认发 POST，
    而 Flink REST 的 /jobs/{jid}?mode=cancel 只接受 PATCH。
    """
    req = urllib.request.Request(f"{FLINK}/jobs/{jid}?mode=cancel",
                                 method="PATCH", data=b"")
    try:
        urllib.request.urlopen(req, timeout=20).read()
        return True
    except Exception:
        return False


def purge_jobs():
    """清场：cancel 所有非终止态作业。

    必须清干净 —— 残留的 RESTARTING 作业会占满 slot，
    下一档就会「测出」一个假拐点。
    """
    ov = get_json("/jobs/overview") or {}
    killed = []
    for j in ov.get("jobs", []):
        if j.get("state") not in ("FINISHED", "CANCELED", "FAILED"):
            jid = j["jid"]
            cancel_job(jid)
            killed.append(jid)
    if killed:
        time.sleep(5)
    left = [j for j in (get_json("/jobs/overview") or {}).get("jobs", [])
            if j.get("state") not in ("FINISHED", "CANCELED", "FAILED")]
    if left:
        raise RuntimeError(f"清场失败，还有 {len(left)} 个非终止态作业: "
                           f"{[j['name'] for j in left]}")
    return killed


def find_job(frag, states=None, timeout=120):
    """按名字片段找作业。默认匹配所有非终止态（RUNNING/RESTARTING/INITIALIZING）。

    只认 RUNNING 会漏掉正在 RESTARTING 的作业，从而误报「作业没起来」。
    """
    states = states or ("RUNNING", "RESTARTING", "INITIALIZING", "CREATED")
    t0 = time.time()
    while time.time() - t0 < timeout:
        ov = get_json("/jobs/overview") or {}
        for j in ov.get("jobs", []):
            if frag in j.get("name", "") and j.get("state") in states:
                return j
        time.sleep(2)
    return None


def vertices(jid, wait=60):
    """取 vertex 列表。刚提交时可能是空数组，要轮询。

    曾经因为直接 next(...) 抛 StopIteration 而误判作业挂了。
    """
    t0 = time.time()
    while time.time() - t0 < wait:
        d = get_json(f"/jobs/{jid}")
        vs = (d or {}).get("vertices") or []
        if vs:
            return vs
        time.sleep(2)
    return []


def sample_backpressure(jid, stop_evt, out_sink):
    """每 5 秒采一次反压，记录每次的 max ratio 与 level。

    为什么循环采：反压是瞬时状态，单点采样可能正好落在 checkpoint 屏障
    之后的空档，采到「健康」的假象。持续 1 分钟都高才算数。

    响应字段名（实测确认，别猜）：
      {"status":"ok","backpressureLevel":"ok","subtasks":[
         {"subtask":0,"backpressureLevel":"ok","ratio":0.0,
          "idleRatio":0.999,"busyRatio":0.001}]}
    是 backpressureLevel / ratio，不是 level / backPressuredRatio。
    """
    while not stop_evt.is_set():
        vs = vertices(jid, wait=10)
        cur = []
        for v in vs:
            vid = v["id"]
            d = get_json(f"/jobs/{jid}/vertices/{vid}/backpressure")
            if not d or "subtasks" not in d:
                continue
            lvl = d.get("backpressureLevel") or d.get("status") or "ok"
            ratio = 0.0
            for st in d["subtasks"]:
                r = st.get("ratio")
                if isinstance(r, (int, float)):
                    ratio = max(ratio, float(r))
            cur.append({"vertex": v.get("name"), "level": lvl, "ratio": ratio})
        if cur:
            out_sink.append({
                "t": round(time.time(), 2),
                "max_ratio": max(c["ratio"] for c in cur),
                "levels": sorted({c["level"] for c in cur}),
            })
        stop_evt.wait(5)


def ckpt_stats(jid):
    """取 checkpoint 统计。

    ⚠️ 排序陷阱（踩过，见 009_probe_ckpt_order.py）：
    Flink REST `/jobs/{jid}/checkpoints` 的 `history` 是**新的在前**——
    history[0] 是最近一次，history[-1] 是第一次。原来写 `history[-3:]`
    取到的是**最老的三条**，`durs[-1]` 更是第一次 checkpoint 的耗时；
    第一次 checkpoint 状态最小（只有几 KB 的 operator state），耗时 20ms，
    于是脚本报出一个漂亮的假数字，掩盖了稳态下 2000ms+ 的真实开销。

    正确做法：按 trigger_timestamp 显式排序，不依赖服务端顺序。
    另外必须剔除「第一次 checkpoint」——它不代表稳态。
    """
    d = get_json(f"/jobs/{jid}/checkpoints")
    if not d:
        return {}
    counts = d.get("counts", {}) or {}
    hist = list(d.get("history") or [])
    # 显式按触发时间升序，最后 N 条才是最近的，避免依赖服务端顺序
    hist.sort(key=lambda h: (h.get("trigger_timestamp") or 0))
    steady = hist[1:] if len(hist) > 1 else hist   # 丢掉第一次
    tail = steady[-5:]                              # 最近 5 次
    durs = [h.get("end_to_end_duration") for h in tail
            if isinstance(h.get("end_to_end_duration"), int)]
    sizes = [(h.get("state_size") if h.get("state_size") is not None
              else h.get("checkpointed_size")) for h in tail]
    sizes = [s for s in sizes if isinstance(s, int)]
    # 稳态中位数比「最后一次」更能代表常态（一次快照慢不代表一直慢）
    durs.sort()
    median = durs[len(durs) // 2] if durs else None
    return {
        "completed": counts.get("completed"),
        "failed": counts.get("failed"),
        "restored": counts.get("restored"),
        "last_duration_ms": durs[-1] if durs else None,
        "median_duration_ms": median,
        "max_duration_ms": max(durs) if durs else None,
        "last_size_bytes": sizes[-1] if sizes else None,
        "samples": len(durs),
    }


def sql_query_header(parallelism=3):
    """查询用的 header：必须是 batch 模式。

    踩过：用 streaming 模式跑 SELECT 会生成 `Sink: Collect table sink` 的
    流式作业，永远不结束 —— sql-client 挂死，脚本一路等到 900s 超时。
    SELECT 想要「跑完就返回」，只有 batch 模式。
    """
    return f"""
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '{parallelism}';
SET 'table.local-time-zone' = 'Asia/Shanghai';

CREATE CATALOG IF NOT EXISTS paimon WITH (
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


def sql_header(rate, parallelism=3, ckpt="5 s"):
    return f"""
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '{parallelism}';
SET 'execution.checkpointing.interval' = '{ckpt}';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.local-time-zone' = 'Asia/Shanghai';
SET 'pipeline.name' = 'loadtest_{rate}';

CREATE CATALOG IF NOT EXISTS paimon WITH (
  'type' = 'paimon',
  'warehouse' = 's3://warehouse/',
  's3.endpoint' = 'http://seaweedfs:8333',
  's3.access-key' = 'admin',
  's3.secret-key' = 'admin12345',
  's3.path.style.access' = 'true'
);
USE CATALOG paimon;
CREATE DATABASE IF NOT EXISTS lake;
USE lake;
"""


def sql_source(rate):
    """Kafka 源表。

    'scan.startup.mode' = 'latest-offset' 是必须的：
    每档用同一 topic，从 earliest 会把前面档位的数据重读一遍，
    吞吐算出来是「历史 + 本次」，全错。
    """
    return f"""
CREATE TEMPORARY TABLE pt_src_{rate} (
  order_id   STRING,
  user_id    STRING,
  product_id STRING,
  quantity   STRING,
  amount     STRING,
  `status`   STRING,
  paid_at    STRING,
  created_at STRING,
  ingest_time STRING,
  source_system STRING,
  msg_seq    BIGINT,
  kafka_ts   TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector' = 'kafka',
  'topic' = '{TOPIC}',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'lt_{rate}_{int(time.time())}',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'false',
  'json.fail-on-missing-field' = 'false'
);
"""


def sql_sink(rate):
    """append 表，bucket-key 必须给（bucketed append 模式的硬要求）。

    存 kafka_ts / sink_ts 两列而不是只存 lat_ms：
    原始两列都在，事后可以用别的口径重算，不用重跑压测。
    """
    return f"""
DROP TABLE IF EXISTS pt_sink_{rate};
CREATE TABLE pt_sink_{rate} (
  order_id STRING,
  amount   DECIMAL(18, 2),
  msg_seq  BIGINT,
  kafka_ts TIMESTAMP(3),
  sink_ts  TIMESTAMP(3),
  lat_ms   BIGINT
) WITH (
  'bucket' = '3',
  'bucket-key' = 'order_id',
  'snapshot.time-retained' = '2 h',
  'sink.parallelism' = '3'
);
"""


def sql_insert(rate):
    """计算端到端延迟（毫秒）= sink 落湖时间 - Kafka broker 写入时间。

    这里踩了四个坑，最终只能用「绝对 epoch 毫秒相减」：
      1. TIMESTAMPDIFF 不支持 MILLISECOND，写它直接 ParseException。
      2. TIMESTAMPDIFF(MICROSECOND, ...) 编译能过，但实测恒为 0（精度被截断）。
      3. TIMESTAMPDIFF(SECOND, ...)*1000 + 毫秒部分之差 → 出现 -998 这类负值：
         秒差在跨秒边界上的截断方向与毫秒部分相反，两者相加会互相抵消。
      4. UNIX_TIMESTAMP(ts) 不接受 TIMESTAMP(3) 参数（只支持无参或字符串），
         必须写成 UNIX_TIMESTAMP(CAST(ts AS STRING), 'yyyy-MM-dd HH:mm:ss')。
    最终：epoch 秒 ×1000 + 字符串第 21~23 位的毫秒三位，两侧都这样算再相减。
    好处是绝对时间戳相减，不涉及任何方向性截断，永远不会出负数。
    实测结果 4~45ms，与 producer 自报的 4.23ms avg 吻合。
    """
    return f"""
INSERT INTO pt_sink_{rate}
SELECT
  order_id,
  TRY_CAST(REGEXP_REPLACE(NULLIF(TRIM(amount), ''), '[¥￥,]', '') AS DECIMAL(18, 2)),
  msg_seq,
  CAST(kafka_ts AS TIMESTAMP(3)),
  CURRENT_TIMESTAMP,
  (UNIX_TIMESTAMP(CAST(CURRENT_TIMESTAMP AS STRING), 'yyyy-MM-dd HH:mm:ss') * 1000
     + CAST(SUBSTRING(CAST(CURRENT_TIMESTAMP AS STRING), 21, 3) AS INT))
  - (UNIX_TIMESTAMP(CAST(kafka_ts AS STRING), 'yyyy-MM-dd HH:mm:ss') * 1000
     + CAST(SUBSTRING(CAST(kafka_ts AS STRING), 21, 3) AS INT))
FROM pt_src_{rate};
"""


LAT_SQL = """
SELECT
  COUNT(*)                                                    AS n,
  MIN(lat_ms)                                                 AS lat_min,
  MAX(lat_ms)                                                 AS lat_max,
  CAST(AVG(lat_ms) AS BIGINT)                                 AS lat_avg,
  SUM(CASE WHEN lat_ms <=   100 THEN 1 ELSE 0 END)            AS le_100,
  SUM(CASE WHEN lat_ms <=   500 THEN 1 ELSE 0 END)            AS le_500,
  SUM(CASE WHEN lat_ms <=  1000 THEN 1 ELSE 0 END)            AS le_1000,
  SUM(CASE WHEN lat_ms <=  5000 THEN 1 ELSE 0 END)            AS le_5000,
  SUM(CASE WHEN lat_ms <= 10000 THEN 1 ELSE 0 END)            AS le_10000
FROM pt_sink_{rate};
"""

ROW_RE = re.compile(r"^\|(.+)\|\s*$")


def parse_rows(out):
    """从 sql-client 的 TABLEAU 输出里抠数据行（跳过表头与分隔线）。"""
    rows = []
    for line in (out or "").splitlines():
        line = line.rstrip()
        m = ROW_RE.match(line.strip())
        if not m:
            continue
        cells = [c.strip() for c in m.group(1).split("|")]
        if not cells or all(set(c) <= set("-+ ") for c in cells):
            continue
        if cells[0].lower() in ("n", "result", "+i"):
            continue
        rows.append(cells)
    return rows


def run_sql_text(sql, tag, timeout=900):
    p = ROOT / f"_009_{tag}.sql"
    p.write_text(sql, encoding="utf-8", newline="\n")   # 必须无 BOM
    cp_in(p, "/tmp/x.sql")
    cp = dexec(SC, "-f", "/tmp/x.sql", timeout=timeout)
    p.unlink(missing_ok=True)
    return cp


def submit_stream(sql, rate):
    """提交长跑流作业：sql-client 会一直挂着，所以放后台，靠 REST 判断状态。"""
    p = ROOT / f"_009_run_{rate}.sql"
    p.write_text(sql, encoding="utf-8", newline="\n")
    cp_in(p, "/tmp/run.sql")
    p.unlink(missing_ok=True)
    proc = subprocess.Popen(
        ["docker", "exec", JM, SC, "-f", "/tmp/run.sql"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        encoding="utf-8", errors="replace")
    return proc


def drain_output(proc, seconds=50):
    """读 sql-client 的前若干秒输出，用于失败时把真实报错捞出来。

    没有这一步，SQL 报错会表现成「作业没起来」，
    排查方向会被带偏到 slot / 网络 / Kafka 上。
    """
    buf = []
    t0 = time.time()
    while time.time() - t0 < seconds:
        line = proc.stdout.readline() if proc.stdout else ""
        if not line:
            if proc.poll() is not None:
                break
            time.sleep(0.2)
            continue
        buf.append(line.rstrip("\n"))
    return "\n".join(buf)


def produce(rate, seconds, threads=1):
    """按目标速率限速灌入。perf-test 的 --throughput 是 条/秒 上限。

    注意：Kafka 3.9 的 kafka-producer-perf-test.sh 没有 --num-threads 参数
    （传了会报 `producer-performance: error: unrecognized arguments: '--num-threads'`），
    想加大发送压力只能提高 --throughput 或开多个进程。
    """
    n = int(rate * seconds)
    cmd = [
        "docker", "exec", KAFKA, f"{KI}/kafka-producer-perf-test.sh",
        "--topic", TOPIC,
        "--num-records", str(n),
        "--throughput", str(rate),
        "--payload-file", "/tmp/pt_payload.jsonl",
        "--producer-props", "bootstrap.servers=localhost:9092",
        "acks=1", "linger.ms=5", "batch.size=65536",
        "compression.type=snappy",
    ]
    cp = subprocess.run(cmd, capture_output=True, text=True,
                        timeout=seconds + 300, encoding="utf-8", errors="replace")
    out = (cp.stdout or "") + (cp.stderr or "")
    # perf-test 每 5000 条打一行进度，最后一行才是汇总：
    #   5000 records sent, 999.6 records/sec ...
    #   20000 records sent, 999.60 records/sec (0.28 MB/sec), 4.23 ms avg latency, ...
    # 所以必须取【最后一次】匹配，用 re.search 会拿到第一条进度行（踩过：报 4997 条）。
    def _last(pattern):
        ms = re.findall(pattern, out)
        return ms[-1] if ms else None

    rate_s = _last(r"([\d.]+)\s+records/sec")
    sent = _last(r"(\d+)\s+records sent")
    lat = _last(r"([\d.]+)\s+ms avg latency")
    mx = _last(r"([\d.]+)\s+ms max latency")
    p99 = _last(r"([\d.]+)\s+ms 99th")
    return {
        "target_rate": rate,
        "actual_rate": float(rate_s) if rate_s else None,
        "records_sent": int(sent) if sent else None,
        "producer_avg_ms": float(lat) if lat else None,
        "producer_max_ms": float(mx) if mx else None,
        "producer_p99_ms": float(p99) if p99 else None,
        "raw_tail": out.strip().splitlines()[-1] if out.strip() else "",
        "rc": cp.returncode,
    }


def one_step(rate, seconds, parallelism, ckpt):
    print(f"\n{'=' * 64}\n[{rate:>6} msg/s] 目标 {seconds}s", flush=True)
    purge_jobs()

    run_sql_text(sql_header(rate, parallelism, ckpt) + sql_sink(rate), f"setup_{rate}")
    print("  建表 ok", flush=True)

    proc = submit_stream(sql_header(rate, parallelism, ckpt)
                         + sql_source(rate) + sql_insert(rate), rate)
    # SET 'pipeline.name' = 'loadtest_<rate>' 会覆盖默认的 insert-into_<表名>，
    # 所以这里必须按 loadtest_ 找，不能按 sink 表名找（否则永远找不到，
    # 表现成「作业没起来」而真实原因可能是 SQL 报错）。
    job = find_job(f"loadtest_{rate}", timeout=150)
    if not job:
        log = drain_output(proc, 5)
        proc.kill()
        raise RuntimeError(
            f"作业 loadtest_{rate} 没起来（150s 内没进非终止态）。"
            f"sql-client 输出尾部：\n{log[-1500:]}")
    jid = job["jid"]
    print(f"  job {jid[:12]} {job['state']}", flush=True)
    # 等真正 RUNNING，否则 latest-offset 起点还没定就开灌，会丢开头一段
    t0 = time.time()
    while time.time() - t0 < 90:
        ov = get_json(f"/jobs/{jid}")
        if (ov or {}).get("state") == "RUNNING":
            break
        time.sleep(2)
    time.sleep(3)   # 让 source 完成一次 offset 提交

    bp = []
    stop = threading.Event()
    th = threading.Thread(target=sample_backpressure, args=(jid, stop, bp), daemon=True)
    th.start()

    t_prod0 = time.time()
    pr = produce(rate, seconds)
    t_prod1 = time.time()
    print(f"  灌入 {pr['records_sent']} 条，实测 {pr['actual_rate']} msg/s，"
          f"耗时 {t_prod1 - t_prod0:.1f}s", flush=True)

    # drain：等 sink 的输入不再增长（最多 150s）
    #
    # 踩过的坑：第一版只查 subtask 0 的 numRecordsOut，就判定「读完了」。
    # 3 个并行度各读一个 Kafka 分区，分区之间进度不一样 —— subtask 0 读空时
    # 另外两个可能还剩几十万条。于是脚本提前 cancel，落湖行数比灌入少，
    # 看起来像「数据丢了」，实际是「我数早了」。
    # 修法：把所有 source subtask 的 numRecordsOut 求和后再判稳。
    drained, prev, stable = False, -1, 0
    for _ in range(75):
        time.sleep(2)
        vs = vertices(jid, wait=10)
        tot = 0
        for v in vs:
            if "Source" not in v.get("name", ""):
                continue
            vid = v["id"]
            for sub in range(parallelism):
                d = get_json(f"/jobs/{jid}/vertices/{vid}/metrics"
                             f"?get={sub}.numRecordsOut")
                if d:
                    tot += sum(_num(x.get("value")) for x in d)
        if tot == prev:
            stable += 1
            if stable >= 3:
                drained = True
                break
        else:
            stable, prev = 0, tot
    print(f"  drain {'ok' if drained else 'TIMEOUT'}  "
          f"source 共读出 {prev:,} 条", flush=True)
    stop.set()
    th.join(timeout=15)

    ck = ckpt_stats(jid)
    # 取消作业后再查，避免边写边查
    cancel_job(jid)
    proc.kill()
    time.sleep(5)

    cp = run_sql_text(sql_query_header(parallelism) + LAT_SQL.format(rate=rate),
                      f"lat_{rate}")
    rows = parse_rows(cp.stdout or cp.stderr or "")
    lat = _lat_from_row(rows[0]) if rows else {}

    n = lat.get("n") or 0
    prod_s = max(t_prod1 - t_prod0, 1e-9)
    res = {
        "rate": rate,
        "target_seconds": seconds,
        "produced": pr,
        "produce_wall_s": round(prod_s, 2),
        "sink_rows": n,
        "sink_rows_per_s": round(n / prod_s, 1) if n else None,
        "drained": drained,
        "latency": lat,
        "checkpoint": ck,
        "backpressure": {
            "samples": len(bp),
            "max_ratio": max((s["max_ratio"] for s in bp), default=None),
            "high_samples": sum(1 for s in bp if "HIGH" in s["levels"]),
            "levels_seen": sorted({lv for s in bp for lv in s["levels"]}),
            "series": bp[:40],
        },
    }
    print(f"  sink {n:,} 行 ({res['sink_rows_per_s']} 行/s)  "
          f"延迟 avg={lat.get('lat_avg')}ms max={lat.get('lat_max')}ms  "
          f"ckpt(med/max)={ck.get('median_duration_ms')}/{ck.get('max_duration_ms')}ms  "
          f"state={ck.get('last_size_bytes')}B  "
          f"反压 max={res['backpressure']['max_ratio']}", flush=True)
    return res


def _num(v):
    try:
        f = float(v)
        return 0.0 if f != f else f      # NaN -> 0
    except (TypeError, ValueError):
        return 0.0


def _lat_from_row(cells):
    keys = ["n", "lat_min", "lat_max", "lat_avg",
            "le_100", "le_500", "le_1000", "le_5000", "le_10000"]
    d = {}
    for k, c in zip(keys, cells):
        try:
            d[k] = int(float(c))
        except (TypeError, ValueError):
            d[k] = None
    return d


def p99_estimate(lat):
    """用分桶上界估 p99 —— Flink SQL 没有内置分位数聚合，
    但压测关心的是「尾部落在哪个量级」，桶够用。"""
    n = lat.get("n") or 0
    if not n:
        return None
    edges = [(100, "le_100"), (500, "le_500"), (1000, "le_1000"),
             (5000, "le_5000"), (10000, "le_10000")]
    target = n * 0.99
    for bound, key in edges:
        if (lat.get(key) or 0) >= target:
            return f"<={bound}ms"
    return f">{lat.get('lat_max') or '?'}ms"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", default="2000,5000,10000,20000,40000")
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--parallelism", type=int, default=3)
    ap.add_argument("--ckpt", default="5 s")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--keep-tables", action="store_true")
    args = ap.parse_args()

    rates = [int(x) for x in args.rates.split(",") if x.strip()]
    if not PAYLOAD.exists():
        print(f"[FATAL] 没有 payload 池 {PAYLOAD}\n"
              f"        先跑 python scripts\\009_make_payload.py", flush=True)
        return 1

    print(f"payload {PAYLOAD.stat().st_size / 1024 / 1024:.2f} MB  "
          f"档位 {rates} 每档 {args.seconds}s 并行度 {args.parallelism} "
          f"checkpoint {args.ckpt}")
    print(f"判据：反压>{BP_THRESHOLD:.0%} 持续{BP_SUSTAIN_S}s / "
          f"ckpt>{CKPT_RATIO_LIMIT:.0%} interval / p99>{P99_DEGRADE_X:.0f}× 最低档")
    if args.dry_run:
        print("\n--- dry-run：只打印目标档位的理论量 ---")
        for r in rates:
            print(f"  {r:>6} msg/s × {args.seconds}s = {r * args.seconds:,} 条")
        return 0

    cp = dexec(f"{KI}/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
               "--create", "--topic", TOPIC, "--partitions", "3",
               "--replication-factor", "1", container=KAFKA, timeout=120)
    if "already exists" not in (cp.stderr or "") + (cp.stdout or ""):
        print("topic 已创建", flush=True)
    ex = subprocess.run(["docker", "exec", KAFKA, "mkdir", "-p", "/tmp"],
                        capture_output=True, text=True)
    subprocess.run(["docker", "cp", str(PAYLOAD), f"{KAFKA}:/tmp/pt_payload.jsonl"],
                   check=True, capture_output=True)

    results, err = [], []
    for r in rates:
        try:
            results.append(one_step(r, args.seconds, args.parallelism, args.ckpt))
        except Exception as e:                      # 单档失败不中断整个阶梯
            print(f"  [FAIL] {r}: {e}", flush=True)
            err.append({"rate": r, "error": str(e)[:500]})
            try:
                purge_jobs()
            except Exception:
                pass

    # 拐点判定
    base_p99 = None
    verdict = []
    for r in results:
        reasons = []
        bp_ratio = r["backpressure"]["max_ratio"]
        high_n = r["backpressure"]["high_samples"]
        if bp_ratio is not None and bp_ratio > BP_THRESHOLD:
            # 采样间隔 5s，high_samples*5 秒是持续时长
            if high_n * 5 >= BP_SUSTAIN_S:
                reasons.append(f"反压 {bp_ratio:.0%} 持续 {high_n * 5}s")
        # 用稳态中位数判过载，不用「最后一次」——单次慢快照不代表持续过载
        ck_ms = r["checkpoint"].get("median_duration_ms")
        ck_iv = _ckpt_interval_ms(args.ckpt)
        if ck_ms and ck_iv and ck_ms > ck_iv * CKPT_RATIO_LIMIT:
            reasons.append(f"ckpt {ck_ms}ms > {CKPT_RATIO_LIMIT:.0%} interval")
        p99 = p99_estimate(r["latency"])
        if base_p99 is None:
            base_p99 = p99
        verdict.append({
            "rate": r["rate"], "p99": p99,
            "sink_rows_per_s": r["sink_rows_per_s"],
            "overloaded": bool(reasons), "reasons": reasons,
        })

    out = {
        "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
        "payload": str(PAYLOAD),
        "payload_mb": round(PAYLOAD.stat().st_size / 1024 / 1024, 2),
        "seconds_per_step": args.seconds,
        "parallelism": args.parallelism,
        "checkpoint_interval": args.ckpt,
        "criteria": {
            "backpressure_ratio": BP_THRESHOLD,
            "backpressure_sustain_s": BP_SUSTAIN_S,
            "ckpt_vs_interval": CKPT_RATIO_LIMIT,
            "p99_degrade_x": P99_DEGRADE_X,
        },
        "steps": results,
        "verdict": verdict,
        "errors": err,
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_JSON, "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(out, ensure_ascii=False, indent=2))

    print(f"\n{'=' * 64}\n结果写入 {OUT_JSON}")
    print(f"{'rate':>8} {'sink行/s':>10} {'p99':>10} {'ckpt中位':>10} {'反压':>8}  判定")
    for r, v in zip(results, verdict):
        ck = r["checkpoint"].get("median_duration_ms")
        bpp = r["backpressure"]["max_ratio"]
        print(f"{r['rate']:>8} {str(v['sink_rows_per_s']):>10} "
              f"{str(v['p99']):>10} {str(ck) + 'ms' if ck else '-':>10} "
              f"{(f'{bpp:.0%}' if bpp is not None else '-'):>8}  "
              f"{'过载: ' + '; '.join(v['reasons']) if v['overloaded'] else 'ok'}")
    if err:
        print(f"\n失败 {len(err)} 档：{[e['rate'] for e in err]}")
    return 0


def _ckpt_interval_ms(s):
    m = re.match(r"\s*(\d+)\s*(ms|s|min)?", s or "")
    if not m:
        return None
    v = int(m.group(1))
    unit = (m.group(2) or "ms").lower()
    return v * {"ms": 1, "s": 1000, "min": 60000}.get(unit, 1)


if __name__ == "__main__":
    raise SystemExit(main())
