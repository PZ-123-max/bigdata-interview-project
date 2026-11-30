# 项目：电商交易实时湖仓（面试主项目）

> 一句话：把「造出来的脏数据」变成「可对账的指标」，并把每一个坑记录下来。

## 为什么是这个题目

题目本身不稀奇，稀奇的是下面这四样**教程里没有的东西**：

| 产出物 | 面试价值 |
|---|---|
| `datagen/` 造数脚本 | 数据是你自己的，脏特征是**设计出来的**，能讲清每个坑为什么存在 |
| `docs/指标口径.md` | 多数候选人从没想过「活跃用户」有五种定义 |
| `docs/复盘模板.md` + `docs/fixups/` | 这是「生产经验」和「玩具项目」的分界线（模板已给，内容要你自己踩出来） |
| `docs/引擎对比.md` | ✅ **已有实测数字**（pandas vs Spark 规模曲线，§2.5），Q1/Q2/Q3 待 Docker 起后填 |

## 目录结构

```
bigdata-interview-project/
├── datagen/
│   ├── gen_ecommerce.py        # 造数（已跑通，产出 20 万订单）
│   ├── clean_lib.py            # 清洗逻辑唯一实现（造数和对账共用，避免两套口径）
│   ├── samples/                # 小样本各 50~300 行（进仓库，只为看数据长什么样）
│   └── out/                    # 生成的 CSV + _ground_truth.json（gitignore）
├── docker/
│   ├── .env                    # 镜像 tag / 端口集中管理，换版本只改这里
│   ├── docker-compose.yml      # Kafka + MinIO + Flink + ClickHouse
│   ├── flink/Dockerfile        # Flink 镜像加装 Paimon / Kafka 连接器 / S3
│   └── clickhouse/init/        # 建表 SQL，容器首次启动自动执行
├── sql/
│   ├── 00_init_catalog.sql     # Paimon catalog + Kafka source
│   ├── 01_ods.sql              # 原始落地（保留脏数据，不做任何清洗）
│   ├── 02_dwd.sql              # 清洗 + 去重 + 时区统一
│   └── clickhouse_ads.sql      # ADS 层 + 典型查询
├── scripts/
│   ├── csv_to_jsonl.py         # CSV → JSONL，供 Kafka 生产者回放
│   ├── replay_to_kafka.ps1     # 把 JSONL 打进 Kafka topic
│   ├── local_check.py          # 【无需 Docker】用 pandas 走一遍清洗逻辑并对账
│   ├── make_samples.py         # 从 out/ 截小样本到 samples/（改完造数脚本要重跑）
│   ├── scale_curve.py          # 【已跑通】pandas vs Spark 规模曲线，可扫核数
│   ├── cold_start.py           # 【已跑通】Spark 真实冷启动（每样本开新进程）
│   ├── bench_local.py          # 【已跑通】Spark local[N] 并行度扫描
│   └── spark_compare.py        # 对比实验模板（Spark vs Flink，待 Docker）
├── docs/
│   ├── 指标口径.md              # GMV 三口径、留存、时区、迟到数据
│   ├── 复盘模板.md              # 踩坑记录模板（内容你自己填）
│   ├── 引擎对比.md              # 已含实测规模曲线 + 待填的 Q1/Q2/Q3
│   ├── 面试讲述稿.md            # 5 分钟讲述 + 追问清单
│   └── fixups/                 # 你的复盘文件放这里（001-xxx.md）
└── README.md
```

## 现在到哪一步了

| 阶段 | 状态 |
|---|---|
| 造数 + 本地对账（不依赖 Docker） | ✅ **已跑通**，`local_check.py` 输出 PASS |
| SQL / 脚本 / 文档骨架 | ✅ 已写好 |
| **pandas vs Spark 规模曲线（真机实测）** | ✅ **已跑通**，`docs/引擎对比.md` §2.5 有真数字 |
| Docker 环境起来 | ⬜ **未验证**（本机还没装 Docker Desktop） |
| 端到端 Flink 链路 | ⬜ 待你装完 Docker 后跑 |
| Q1/Q2/Q3 引擎对比 | ⬜ 待 Docker 起后填 |
| 复盘 / 压测 | ⬜ 要你真跑出来才有内容 |

## 数据里的 9 个脏特征（每个都是面试考点）

| # | 脏特征 | 面试会怎么追问 | 对应技术点 |
|---|---|---|---|
| 1 | `created_at` 三种格式混用（UTC 裸串 / ISO8601+08:00 / `yyyy/MM/dd`） | 「你怎么保证时间字段解析不丢数？」 | 时区语义、`TRY_CAST` |
| 2 | 0.3% 整行完全重复 | 「重复消费怎么处理？」 | 幂等去重、主键表 |
| 3 | 1% `user_id` 为空 | 「空主键的行你留还是丢？」 | 数据质量规则、脏数据分区 |
| 4 | `amount` 混有 `¥` 前缀、空值、负数退款 | 「金额字段你怎么校验？」 | 类型安全、退款冲正口径 |
| 5 | `status=PAID` 但 `paid_at` 为空 | 「这两个字段矛盾时信哪个？」 | 业务规则、口径对齐 |
| 6 | 2% 记录 `ingest_time` 晚 1~5 天 | 「迟到数据怎么办？」 | watermark、allowed lateness、回刷分区 |
| 7 | 头部商品占 8.6% 订单 | 「数据倾斜怎么解？」 | 加盐、两阶段聚合、map-side join |
| 8 | 用户等级 / 商品价格有历史版本 | 「拉链表怎么建？」 | SCD2、区间 join |
| 9 | 2% 用户 `is_deleted=1` 但历史有订单 | 「删了的用户算不算 GMV？」 | 口径定义、维表关联策略 |

> ⚠️ 第 6 条和第 9 条是**故意的坏情况**。教程项目永远假设数据准时到达、用户永远存在。

## 第 1 周要做的事

- [ ] **装 Docker Desktop**（本机当前没有，需要先装，并开启 WSL2 后端）
- [ ] 先跑 `python scripts/local_check.py`，**不依赖任何中间件**先理解清洗逻辑
- [ ] ⚠️ **先单独 pull 镜像试探**，别急着 `up`：
      ```powershell
      docker pull apache/kafka:3.9.0
      docker pull flink:1.20-scala_2.12
      docker pull minio/minio:latest
      docker pull clickhouse/clickhouse-server:24.8
      ```
      哪个 tag 拉不到，就改 `docker/.env` 换一个（tag 全集中在那一个文件里）。
- [ ] `cd docker && docker compose build`（这一步要下 Paimon 和 Kafka connector 的 jar，
      外网不通会失败，见下面 FAQ「build 卡在 curl 下 jar」那条）
- [ ] `docker compose up -d`，等 60 秒，`docker compose ps` 应全是 healthy/running
- [ ] 打开 <http://localhost:8081> 看 Flink UI，<http://localhost:9001> 看 MinIO（admin/admin12345）
- [ ] `python scripts/csv_to_jsonl.py` 生成 JSONL，再 `.\scripts\replay_to_kafka.ps1` 回放
- [ ] Flink SQL Client 依次跑 `00_init_catalog.sql` → `01_ods.sql` → `02_dwd.sql`
- [ ] 用 `_ground_truth.json` 对账：DWD 行数必须等于 196034

> 本鱼提醒：这两个 `.sql` 里的 `INSERT` 是**长跑作业**，Ctrl+C 只是断开客户端，
> 作业还在集群里跑。要真停掉得去 Flink UI 里 cancel。

## 对账的基准（`_ground_truth.json`）

> 下面的数字是 `datagen/gen_ecommerce.py` 实际跑出来的，不是编的。
> 机器上 `datagen/out/_ground_truth.json` 就是唯一真相，改数据前先看它。

```json
{
  "raw_rows": 200600,          // 脏数据总行数（含 0.3% 重复）
  "dup_rows_dropped": 600,     // 整行重复被去掉的条数
  "distinct_order_id": 200000, // 去重后订单数
  "rejected_rows": 3966,       // 不可修复、落脏数据侧的行数
  "valid_orders": 196034,      // ← DWD 行数必须等于这个
  "gmv_valid": 45549212.17,    // ← DWD sum(amount) 必须等于这个
  "paid_orders": 159639,       // status=PAID 且 paid_at 非空
  "paid_gmv": 37058160.52,
  "status_contradiction": 4929,// status=PAID 但 paid_at 为空（不剔除，只打标记）
  "late_records": 3882,        // ingest_time 晚于 created_at 超过 1 天
  "skew_top1_ratio": 0.0863    // 头部商品占比
}
```

**对账的意义**：exactly-once 不是嘴上说的。
DWD 的 `count(*)` 必须等于 **196034**，`sum(amount)` 必须等于 **45549212.17**。
差一条都说明链路有问题。而 ODS 的 `count(*)` 是 **200600** —— 两者不同是**故意的**，
详见 `docs/指标口径.md` §2。

## 已跑通的实测：pandas vs Spark（不需要 Docker）

这是唯一一份**真数字**，面试可以直接用。完整分析见 `docs/引擎对比.md` §2.5。

```powershell
# 0) 数据已经在了？不在就先造（约 30 秒，产出 200MB）
python datagen\gen_ecommerce.py
python scripts\make_samples.py      # 顺带更新仓库里的小样本

# 1) 先确认清洗逻辑对不对（不依赖任何中间件）
python scripts\local_check.py

# 2) 规模曲线：1x / 20x / 200x，三个核数档
python scripts\scale_curve.py --scales 1,20,200 --repeat 3 --cores 4,16,32

# 3) Spark 真实冷启动（每次开新 python 进程，JVM 真重启）
python scripts\cold_start.py
```

结果（32 核机器，pyspark 4.1.2）：

| 倍数 | 行数 | 文件 | pandas 读+聚合 | Spark 读+聚合 | 谁快 |
|---|---|---|---|---|---|
| 1x | 196,034 | 5.9 MB | **0.24s** | 0.307s | pandas 快 1.8× |
| 20x | 3,920,680 | 113.2 MB | 2.73s | **0.382s** | Spark 快 5.9× |
| 200x | 39,206,800 | 1131.3 MB | 31.70s | **0.939s** | **Spark 快 30.8×** |

外加冷启动中位数 **9.24s**（JVM 5.47s + 首次查询 3.76s）。

> **一句话结论（能背下来）**：
> 20 万行时 pandas 快 38 倍（Spark 全是启动开销），
> 3920 万行时 Spark 快 30.8 倍（pandas 单线程读 1.1GB）。
> 交叉点在 19.6 万 ~ 392 万行之间。
> **「Spark 比 pandas 快」这句话，缺了数据量前提就是错的。**
>
> ⚠️ 副作用：`datagen/out/scaled/` 会占 1.6 GB（x200 那个单文件 1.1 GB）。
> 已被 `.gitignore` 排除，但占硬盘。不想留就 `rm -r datagen\out\scaled`，
> 下次跑 `scale_curve.py` 会自动重新生成。

**踩过的坑（写在这里省你两小时）**：
`spark.read.parquet(...).cache()` 在 200x 时会把 driver 内存打爆，
报 `SparkOutOfMemoryError: [UNABLE_TO_ACQUIRE_MEMORY] Unable to acquire 262144 bytes`。
所以脚本里**故意不 cache** —— 反正要比的就是「读+聚合」，两边口径一致。
另外连续 `getOrCreate()` 会复用同一个 JVM，测出来的"启动 0.09s"是假的，
真实冷启动必须单开进程（这就是 `cold_start.py` 存在的原因）。

## 环境规划（32G 内存）

| 组件 | 内存上限 | 说明 |
|---|---|---|
| Kafka (KRaft 单节点) | 1.5G | 不用 ZooKeeper，省一个容器 |
| Flink JobManager | 1.5G | |
| Flink TaskManager | 5G | 4 个 slot |
| MinIO | 1G | 替代 HDFS/S3 |
| ClickHouse | 6G | serving 层 |
| 系统 + Docker 本身 | ~4G | |
| **合计** | **~19G** | 32G 有余量，留给 IDE 和浏览器 |

## 常见问题

**Q：为什么用 MinIO 不用 HDFS？**
单机跑 HDFS 要 4~6G 且 NameNode 小文件问题会拖垮你。MinIO 兼容 S3 协议，Paimon/Spark/Flink 都支持，省内存。HDFS 的知识点靠八股补。

**Q：为什么不装 Doris？**
Doris 单机 FE+BE 要 6~8G 且部署步骤多、容易卡住。ClickHouse 一条命令起来，1~2G 就能跑。**Serving 层的选型对比放到第 5 周做**，那时你已经能跑通主链路了。

**Q：镜像拉不下来？**
国内网络问题，配置 Docker Desktop 的 registry mirror（Settings → Docker Engine 里加 `registry-mirrors`）。或者把 `docker/.env` 里的 tag 换成你确定能拿到的版本 —— 版本号全集中在那一个文件里，改一处就够。

**Q：`docker compose build` 卡在 curl 下 jar？**
`docker/flink/Dockerfile` 从 Maven Central 拉 Paimon 和 Kafka connector。
外网不通的话，把 `docker/.env` 里的 `MAVEN_BASE` 改成阿里云镜像：
```
MAVEN_BASE=https://maven.aliyun.com/repository/central
```
还不行就手动下载这两个 jar 放到 `docker/flink/jars/`，然后改 Dockerfile 的 COPY 行
（具体哪两个 jar 文件在 Dockerfile 里有注释写清）。

**Q：启动后 Flink 报 `No FileSystem for scheme: s3`？**
Dockerfile 里复制 `flink-s3-fs-hadoop` 那一步没成功。
进容器确认：`docker compose exec flink-jobmanager ls /opt/flink/lib | grep s3`。
没有就是 build 时镜像里 `/opt/flink/opt/` 路径变了，去 `docker/flink/Dockerfile` 里
把 `ls /opt/flink/opt/flink-s3-fs-hadoop-*.jar` 改成你那个版本的实际路径。

**Q：`docker/flink/Dockerfile` 里的 jar 版本号是编的吗？**
**是写死的常量，没联网核实过**（本鱼生成这些文件时这台机器外网不通）。
所以它们都放在 `.env` 里当变量，拉不到就换。Paimon 0.9.0 对应 Flink 1.20 是合理的搭配，
但如果报版本不兼容，去 Paimon 官方 release 页找对应你 Flink 版本的 jar 换上。

**Q：为什么不直接上云 / 用现成的 Docker 镜像？**
因为要练的是「从零把链路搭起来并踩坑」，用一键镜像就练不到 build 和配置这一层。
面试问「你部署过吗」，答「我用别人的 all-in-one 镜像跑过」和答「我自己写 compose 和 Dockerfile」是两档。
