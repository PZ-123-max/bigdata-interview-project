#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
电商交易场景造数脚本
====================

目的：造一份"带真实生产脏特征"的数据，代替教程里那股干净的 iris / 电商样例。

刻意注入的脏特征（每一项都对应面试会追问的点）：
  1. 时区错乱   —— app_v1 存的是 UTC 裸时间，app_v2 存的是 +08:00 的 ISO8601
  2. 完全重复   —— 上游重复投递导致的整行重复（对数时会对不上）
  3. 主键为空   —— user_id 缺失（不能直接 join，会丢数）
  4. 金额脏     —— 部分带 "¥" 前缀的字符串、部分空值、部分负数（退款冲正）
  5. 状态矛盾   —— status=PAID 但 paid_at 为空
  6. 迟到数据   —— ingest_time 比 created_at 晚 1~5 天（watermark 会丢）
  7. 数据倾斜   —— 头部商品占约 20% 订单（Spark 任务会 OOM）
  8. 缓慢变化维 —— 用户等级、商品价格都有历史版本（做拉链表的素材）
  9. 软删除     —— users 里有 is_deleted=1 的用户，但他们历史上真的有订单

同时输出 _ground_truth.json：清洗后的"标准答案"计数。
这份文件不进数据链路，只用来核对你的 ETL 有没有算错 —— 也就是 exactly-once 对账的基准。

用法：
    python gen_ecommerce.py
产物：
    out/users.csv  out/user_level_history.csv  out/products.csv
    out/product_price_history.csv  out/orders.csv  out/_ground_truth.json
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

# Windows 控制台默认 GBK，输出中文/符号会炸，这里强制 UTF-8
try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

# ---------------------------------------------------------------- 参数
SEED = 20261130          # 固定种子，保证可复现（对账要有稳定基准）
N_USERS = 10_000
N_PRODUCTS = 2_000
N_ORDERS = 200_000
START = pd.Timestamp("2026-09-01 00:00:00")
DAYS = 60

OUT = Path(__file__).resolve().parent / "out"
OUT.mkdir(parents=True, exist_ok=True)

rng = np.random.default_rng(SEED)

CITIES = ["北京", "上海", "广州", "深圳", "杭州", "成都", "武汉", "西安", "南京", "重庆"]
CATEGORIES = ["手机数码", "家用电器", "服饰鞋包", "食品生鲜", "美妆个护", "母婴玩具", "图书文娱"]
LEVELS = ["青铜", "白银", "黄金", "铂金", "钻石"]


def gen_users() -> tuple[pd.DataFrame, pd.DataFrame]:
    """用户维表 + 用户等级变更历史（SCD2 素材）"""
    uid = np.arange(1, N_USERS + 1)
    reg_ts = START - pd.to_timedelta(rng.integers(0, 600, N_USERS), unit="D") \
        - pd.to_timedelta(rng.integers(0, 86400, N_USERS), unit="s")

    users = pd.DataFrame({
        "user_id": uid,
        "user_name": [f"user_{i:05d}" for i in uid],
        "phone": [f"1{rng.integers(3, 10)}{rng.integers(0, 10**9):09d}" for _ in range(N_USERS)],
        "city": rng.choice(CITIES, N_USERS),
        "register_time": reg_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "user_level": rng.choice(LEVELS, N_USERS, p=[0.42, 0.28, 0.18, 0.09, 0.03]),
        # 2% 软删除：真实数仓里这批人要不要算进指标，是个坑
        "is_deleted": (rng.random(N_USERS) < 0.02).astype(int),
        "update_time": (START + pd.to_timedelta(rng.integers(0, DAYS * 86400, N_USERS), unit="s"))
        .strftime("%Y-%m-%d %H:%M:%S"),
    })

    # 30% 的用户在观察期内升过级 -> 两条版本记录，练习拉链表/SCD2
    hist_rows = []
    for uid_, lvl, reg in zip(users.user_id, users.user_level, users.register_time):
        hist_rows.append({"user_id": uid_, "user_level": lvl, "start_time": reg, "end_time": None})
        if rng.random() < 0.30:
            prev_idx = LEVELS.index(lvl)
            new_lvl = LEVELS[min(prev_idx + 1, len(LEVELS) - 1)]
            change_ts = START + pd.to_timedelta(int(rng.integers(0, DAYS * 86400)), unit="s")
            hist_rows[-1]["end_time"] = change_ts.strftime("%Y-%m-%d %H:%M:%S")
            hist_rows.append({
                "user_id": uid_, "user_level": new_lvl,
                "start_time": change_ts.strftime("%Y-%m-%d %H:%M:%S"), "end_time": None,
            })
            # 主表同步成最新等级
            users.loc[users.user_id == uid_, "user_level"] = new_lvl

    hist = pd.DataFrame(hist_rows)
    # 早期版本标成失效；用 9999-12-31 表示当前有效，是拉链表的常规写法
    hist["end_time"] = hist["end_time"].fillna("9999-12-31 23:59:59")
    return users, hist


def gen_products() -> tuple[pd.DataFrame, pd.DataFrame]:
    """商品维表 + 价格变更历史"""
    pid = np.arange(1, N_PRODUCTS + 1)
    # 价格用对数正态，符合真实电商的长尾分布
    price = np.round(np.exp(rng.normal(4.2, 1.0, N_PRODUCTS)), 2)
    price = np.clip(price, 1.0, 99999.0)
    cat = rng.choice(CATEGORIES, N_PRODUCTS)

    products = pd.DataFrame({
        "product_id": pid,
        "product_name": [f"{c}-商品{ i:05d}" for c, i in zip(cat, pid)],
        "category": cat,
        "price": price,
        "update_time": (START + pd.to_timedelta(rng.integers(0, DAYS * 86400, N_PRODUCTS), unit="s"))
        .strftime("%Y-%m-%d %H:%M:%S"),
    })

    # 15% 商品在观察期内调过价
    rows = []
    for p, pr, ut in zip(products.product_id, products.price, products.update_time):
        rows.append({"product_id": p, "price": pr, "start_time": START.strftime("%Y-%m-%d %H:%M:%S"),
                     "end_time": "9999-12-31 23:59:59"})
        if rng.random() < 0.15:
            new_pr = round(float(pr) * float(rng.uniform(0.8, 1.25)), 2)
            chg = START + pd.to_timedelta(int(rng.integers(0, DAYS * 86400)), unit="s")
            rows[-1]["end_time"] = chg.strftime("%Y-%m-%d %H:%M:%S")
            rows.append({"product_id": p, "price": new_pr,
                         "start_time": chg.strftime("%Y-%m-%d %H:%M:%S"),
                         "end_time": "9999-12-31 23:59:59"})
    price_hist = pd.DataFrame(rows)
    return products, price_hist


def gen_orders(users: pd.DataFrame, products: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """订单事实表：先造干净版，再往副本上注入脏数据"""
    uid_pool = users.user_id.to_numpy()

    # ---- 倾斜：帕累托分布 + 头部商品加权，模拟爆款
    w = rng.pareto(1.2, N_PRODUCTS) + 1e-3
    w[0] *= 30
    w = w / w.sum()
    prod_idx = rng.choice(N_PRODUCTS, size=N_ORDERS, p=w)

    # ---- 时间：日期均匀 + 晚间下单高峰
    day_off = rng.integers(0, DAYS, N_ORDERS)
    hour_w = np.array([1, 1, 1, 1, 1, 1, 2, 3, 5, 7, 8, 9, 10, 9, 9, 9, 10, 11, 12, 14, 15, 14, 11, 6],
                      dtype=float)
    hour_w /= hour_w.sum()
    hour = rng.choice(24, N_ORDERS, p=hour_w)
    sec = rng.integers(0, 86400, N_ORDERS)
    created = START + pd.to_timedelta(day_off, unit="D") + pd.to_timedelta(sec, unit="s")

    quantity = rng.choice([1, 1, 1, 1, 2, 2, 3, 5], N_ORDERS)
    price_of = products.price.to_numpy()[prod_idx]
    amount = np.round(price_of * quantity, 2)

    status = rng.choice(["PAID", "CREATED", "CANCEL", "REFUND"], N_ORDERS, p=[0.84, 0.06, 0.05, 0.05])

    paid_off = rng.integers(30, 3600, N_ORDERS)
    paid_at = pd.Series(created + pd.to_timedelta(paid_off, unit="s"))
    paid_at = paid_at.where(pd.Series(status).isin(["PAID", "REFUND"]), pd.NaT)

    # 入库时间：正常是下单后 1~120 秒被采集
    ingest = created + pd.to_timedelta(rng.integers(1, 120, N_ORDERS), unit="s")

    clean = pd.DataFrame({
        "order_id": [f"SO{202609000000 + i}" for i in range(N_ORDERS)],
        "user_id": rng.choice(uid_pool, N_ORDERS),
        "product_id": products.product_id.to_numpy()[prod_idx],
        "quantity": quantity,
        "amount": amount,
        "status": status,
        "created_at": created,          # Timestamp，本地时区语义（+08:00）
        "paid_at": paid_at,
        "source_system": rng.choice(["app_v1", "app_v2"], N_ORDERS, p=[0.08, 0.92]),
        "ingest_time": ingest,
    })
    # 后 15% 的订单时间戳天然是"未来"的（相对扫描时刻），提醒你：批处理要按分区裁剪
    return clean


def dirty_up(clean: pd.DataFrame) -> pd.DataFrame:
    """注入真实生产脏数据。注意：dirty 版会把时间字段变成字符串，这是重点。"""
    df = clean.copy()
    n = len(df)

    # 1) 时区错乱：app_v1 的老系统存 UTC 裸字符串，app_v2 存带 +08:00 的 ISO8601
    def fmt(row):
        ts = row["created_at"]
        if row["source_system"] == "app_v1":
            return (ts - pd.Timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")
        return ts.strftime("%Y-%m-%dT%H:%M:%S+08:00")

    df["created_at"] = [fmt(r) for r in df.to_dict("records")]

    # 2) 完全重复：上游补数/重投造成整行重复
    dup_n = int(n * 0.003)
    dup = df.sample(n=dup_n, random_state=SEED)
    df = pd.concat([df, dup], ignore_index=True)

    # 3) 主键为空
    df.loc[rng.choice(df.index, int(n * 0.01), replace=False), "user_id"] = np.nan

    # 4) 金额脏：¥ 前缀字符串 / 空值 / 负数冲正
    amt = df["amount"].astype(object)
    idx = rng.choice(df.index, int(n * 0.02), replace=False)
    amt.loc[idx] = ["¥" + f"{v:.2f}" for v in df.loc[idx, "amount"]]
    idx2 = rng.choice(df.index.difference(idx), int(n * 0.01), replace=False)
    amt.loc[idx2] = None
    idx3 = rng.choice(df.index.difference(idx).difference(idx2), int(n * 0.005), replace=False)
    amt.loc[idx3] = -df.loc[idx3, "amount"]
    df["amount"] = amt

    # 5) 状态矛盾：PAID 但没有支付时间
    paid_mask = df["status"].eq("PAID")
    bad = df[paid_mask].sample(frac=0.03, random_state=SEED).index
    df.loc[bad, "paid_at"] = pd.NaT

    # 6) 迟到数据：2% 的记录 1~5 天后才入库
    late = rng.random(len(df)) < 0.02
    df.loc[late, "ingest_time"] = df.loc[late, "ingest_time"] + pd.to_timedelta(
        rng.integers(1, 5, late.sum()), unit="D")

    # 7) 很久以前的脏记录：0.2% 时间格式为 'YYYY/MM/DD HH:MM:SS'（第三个系统导出的）
    fmt3 = rng.random(len(df)) < 0.002
    df.loc[fmt3, "created_at"] = [
        pd.Timestamp(v.replace("T", " ").split("+")[0]).strftime("%Y/%m/%d %H:%M:%S")
        for v in df.loc[fmt3, "created_at"]
    ]

    # 8) paid_at 同样混用两种格式
    def fmt_paid(ts, src):
        if pd.isna(ts):
            return ""
        if src == "app_v2":
            return ts.strftime("%Y-%m-%dT%H:%M:%S+08:00")
        return (ts - pd.Timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")

    df["paid_at"] = [fmt_paid(v, r) for v, r in zip(df["paid_at"], df["source_system"])]

    df["ingest_time"] = df["ingest_time"].dt.strftime("%Y-%m-%d %H:%M:%S")

    # 9) 消息序号（模拟 Kafka offset / 上游版本号）
    #    为什么必须有这一列：600 个重复 order_id 里有 93 组两条内容不一致，
    #    而这两条会被 hash 到不同 Kafka 分区 —— 分区之间没有顺序保证，
    #    所以「主键表 last-write-wins」在分布式下是**不确定**的（实测差 1 单、37.64 元）。
    #    msg_seq 在 shuffle 之前赋值，代表真实的上游产生顺序；
    #    DWD 侧配 Paimon 的 'sequence.field'='msg_seq'，合并就按这个字段走，
    #    与消息到达顺序无关 —— 这才是确定性。典型的「别把正确性押在存储引擎的写入顺序上」。
    df["msg_seq"] = np.arange(len(df))

    return df.sample(frac=1.0, random_state=SEED).reset_index(drop=True)


def ground_truth(dirty: pd.DataFrame) -> dict:
    """
    标准答案 = 用 clean_lib 的清洗逻辑跑一遍脏数据得到的计数。

    为什么要这样做，而不是从"干净版"直接统计？
      因为对账的意义是：你的 Flink/Spark 实现 与 一个可信的参考实现 结果一致。
      如果参考实现自己另写一套口径，那对账就是自己跟自己对，没有价值。
      所以这里强制复用 clean_lib.clean_orders()，保证只有一个口径来源。
    """
    from clean_lib import clean_orders

    _, _, stats = clean_orders(dirty)
    out = {"seed": SEED,
           "period": [str(START.date()), str((START + pd.Timedelta(days=DAYS - 1)).date())]}
    out.update(stats)
    out["note"] = ("DWD 表 count(distinct order_id) 应等于 valid_orders；"
                   "sum(amount) 应等于 gmv_valid。来自 200600 条消息 = "
                   "3979 条拦截 + 196621 条解析成功 - 575 条去重 + ... 见 clean_lib 文件头。")
    return out


def main() -> None:
    print("[1/5] 生成用户维度 ...")
    users, user_hist = gen_users()
    print("[2/5] 生成商品维度 ...")
    products, price_hist = gen_products()
    print("[3/5] 生成订单事实（干净版）...")
    clean = gen_orders(users, products)
    print("[4/5] 注入脏数据 ...")
    dirty = dirty_up(clean)
    print("[5/5] 落盘 ...")

    users.to_csv(OUT / "users.csv", index=False, encoding="utf-8-sig")
    user_hist.to_csv(OUT / "user_level_history.csv", index=False, encoding="utf-8-sig")
    products.to_csv(OUT / "products.csv", index=False, encoding="utf-8-sig")
    price_hist.to_csv(OUT / "product_price_history.csv", index=False, encoding="utf-8-sig")
    dirty.to_csv(OUT / "orders.csv", index=False, encoding="utf-8-sig")

    gt = ground_truth(dirty)
    (OUT / "_ground_truth.json").write_text(
        json.dumps(gt, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n完成。输出目录:", OUT)
    for p in sorted(OUT.glob("*.csv")):
        print(f"  {p.name:<28} {p.stat().st_size/1024/1024:8.2f} MB")
    print(json.dumps(gt, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
