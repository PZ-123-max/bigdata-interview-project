#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
清洗逻辑（唯一实现）
====================

这个文件同时被两处调用：
  1. datagen/gen_ecommerce.py —— 造完脏数据后，用它算"标准答案"
  2. scripts/local_check.py   —— 独立跑一遍，验证重算结果和标准答案一致

为什么要共用一份？因为「口径」必须只有一个来源。
如果造数脚本自己另写一套统计，那对账就变成了自己跟自己对，没有意义。

清洗规则（每条都对应一个真实坑）：
  R1 时间格式          三种格式混用，靠「有没有 +08:00」判断时区语义
  R2 金额解析          去掉 ¥ 前缀；负数保留（是退款冲正，不是脏数据）
  R3 空主键隔离        user_id 为空的行不进 DWD，但也不能直接丢，落到脏数据侧
  R4 去重              先拦截、后去重；按 (dt, order_id) 保留最后一条
  R5 状态矛盾           status=PAID 但 paid_at 为空 → 标记不剔除（口径问题，不是数据问题）
  R6 迟到数据           按 created_at 分区，不看 ingest_time

⚠️ R3 与 R4 的先后顺序是一个**口径决策**，不是实现细节。
   早先的版本是「先去重、后拦截」（按 order_id 保留首条），跑 Flink 时发现与
   Paimon 主键表对不上，差 12 单。原因：600 个重复 order_id 里有 12 单是
   「第一条脏（user_id 为空）、第二条干净」——先去重会把脏的首条留下、整单被丢；
   而 Paimon 主键表是「脏的进 rejected、干净的最后写入胜出」，这 12 单会被救回来。
   现在的顺序（先拦截、后去重、keep=last）与 Paimon 主键表 last-write-wins 语义一致，
   两边才能真正对上。详见 docs/指标口径.md「去重时机」一节。
"""
from __future__ import annotations

import pandas as pd

CN = "Asia/Shanghai"


def parse_ts(value, ref_date_col: pd.Series | None = None) -> pd.Timestamp:
    """
    解析三种混用的时间格式，统一成 Asia/Shanghai 时区。

    规则（关键点，面试必讲）：
      - 带 "+08:00" 的 → 已经是东八区本地时间，直接解析
      - 不带时区的裸字符串 → 来自老系统，存的是 UTC，要 +8 小时
      - 斜杠格式 → 第三个导出系统，同样是 UTC 裸时间

    如果不区分这两类，会有 8 小时的系统性偏差 —— 按天聚合的指标会全错一天。
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return pd.NaT
    s = str(value).strip()
    if s == "" or s.lower() in ("nan", "null", "none"):
        return pd.NaT

    if s.endswith("+08:00"):
        # 已经带时区，只需本地化
        return pd.Timestamp(s).tz_convert(CN)

    if "/" in s:
        t = pd.to_datetime(s, format="%Y/%m/%d %H:%M:%S")
    else:
        t = pd.to_datetime(s, format="%Y-%m-%d %H:%M:%S")
    # 裸时间按 UTC 理解，+8 小时转东八区
    return (t + pd.Timedelta(hours=8)).tz_localize(CN)


def parse_amount(value) -> float:
    """去掉货币符号，转 float。无法解析或为空 → NaN"""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return float("nan")
    s = str(value).strip().replace("¥", "").replace("￥", "").replace(",", "")
    if s == "" or s.lower() in ("nan", "null", "none"):
        return float("nan")
    try:
        return float(s)
    except ValueError:
        return float("nan")


def clean_orders(dirty: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """
    返回 (dwd, dirty_side, stats)
      dwd        : 可进 DWD 的干净数据
      dirty_side : 被拦下来的行，带拦截原因（生产上要落一张脏数据表，便于回溯）
      stats      : 对账用的计数
    """
    df = dirty.copy()

    stats = {"raw_rows": int(len(df))}

    # ---- R1 时间统一
    df["created_at_ts"] = [parse_ts(v) for v in df["created_at"]]
    df["paid_at_ts"] = [parse_ts(v) for v in df["paid_at"]]

    # ---- R2 金额
    df["amount_num"] = [parse_amount(v) for v in df["amount"]]

    # ---- R3 主键
    df["user_id"] = pd.to_numeric(df["user_id"], errors="coerce")

    # ---- 消息版本号：必须是数值，否则按字符串排序会得到 "10" < "9" 的错误顺序
    if "msg_seq" in df.columns:
        df["msg_seq"] = pd.to_numeric(df["msg_seq"], errors="coerce")

    # ---- R4 拦截规则（先拦截，再去重 —— 顺序见文件头说明）
    bad_user = df["user_id"].isna()
    bad_amount = df["amount_num"].isna()
    bad_ts = df["created_at_ts"].isna()

    df["reject_reason"] = ""
    df.loc[bad_user, "reject_reason"] += "user_id_null;"
    df.loc[bad_amount, "reject_reason"] += "amount_unparseable;"
    df.loc[bad_ts, "reject_reason"] += "created_at_unparseable;"

    dirty_side = df[df["reject_reason"] != ""].copy()
    parsed_ok = df[df["reject_reason"] == ""].copy()

    # ---- 分区字段先算出来，因为去重键包含 dt
    parsed_ok["dt"] = parsed_ok["created_at_ts"].dt.strftime("%Y-%m-%d")

    # ---- R4 去重（按 (dt, order_id)，保留 msg_seq 最大的一条 = 上游版本号最大的）
    #      为什么用 msg_seq 而不是 keep='last'：CSV/Kafka 里的行顺序是随机的（还被 shuffle 过），
    #      keep='last' 等价于「谁最后被读到」，换个分区、换个并发就变了。
    #      msg_seq 是上游产生的单调序号，与投递顺序无关，才是确定性的版本依据。
    #      对应 Flink 侧的 Paimon 'sequence.field' = 'msg_seq'。
    before = len(parsed_ok)
    if "msg_seq" in parsed_ok.columns:
        parsed_ok = parsed_ok.sort_values("msg_seq", kind="mergesort")
    dwd = parsed_ok.drop_duplicates(subset=["dt", "order_id"], keep="last").copy()
    stats["parsed_ok_rows"] = int(before)
    stats["dedup_after_clean"] = int(before - len(dwd))
    stats["valid_orders"] = int(len(dwd))
    stats["distinct_order_id"] = int(dwd["order_id"].nunique())
    stats["gmv_valid"] = round(float(dwd["amount_num"].sum()), 2)

    stats["rejected_rows"] = int(len(dirty_side))

    # 脏数据行数不受去重影响（脏的都在 dwd 之前被摘走了），如果入参没脏行则两边相等
    dirty_side["dt"] = dirty_side["created_at_ts"].dt.strftime("%Y-%m-%d")

    # ---- R5 状态矛盾：不剔除，单独计数（口径问题）
    paid_mask = dwd["status"].eq("PAID")
    contradiction = paid_mask & dwd["paid_at_ts"].isna()
    stats["paid_orders"] = int((paid_mask & dwd["paid_at_ts"].notna()).sum())
    stats["status_contradiction"] = int(contradiction.sum())
    stats["paid_gmv"] = round(
        float(dwd.loc[paid_mask & dwd["paid_at_ts"].notna(), "amount_num"].sum()), 2)

    # ---- R6 迟到数据：按 created_at 的日期分区，与 ingest_time 无关
    stats["late_records"] = int(
        (pd.to_datetime(dwd["ingest_time"], errors="coerce")
         - dwd["created_at_ts"].dt.tz_localize(None)).dt.total_seconds().gt(86400).sum())

    # ---- 倾斜度量化
    vc = dwd["product_id"].value_counts()
    stats["skew_top1_product"] = int(vc.index[0])
    stats["skew_top1_ratio"] = round(float(vc.iloc[0] / len(dwd)), 4)

    return dwd, dirty_side, stats
