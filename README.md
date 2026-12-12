# 项目：电商交易实时湖仓（面试主项目）

> 一句话：把「造出来的脏数据」变成「可对账的指标」，并把每一个坑记录下来。

> ⚠️ **关于代码里的口令**：`admin` / `admin12345` 是本项目本地 Docker 演示环境的固定值，不是任何真实服务的凭据。
> SeaweedFS 的 S3 网关在这个配置下是宽松模式（任意 key 都能读写），这两个值只用于让配置项不为空。
> 所有服务都绑定在 `localhost`，没有任何对外暴露的端口。

<p align="center">
  <img src="docs/architecture.svg" alt="架构图" width="720">
</p>


## 为什么是这个题目

题目本身不稀奇，稀奇的是下面这四样**教程里没有的东西**：

| 产出物 | 面试价值 |
|---|---|
| `datagen/` 造数脚本 | 数据是你自己的，脏特征是**设计出来的**，能讲清每个坑为什么存在 |
| `docs/指标口径.md` | 多数候选人从没想过「活跃用户」有五种定义 |
| `docs/复盘模板.md` + `docs/fixups/` | ✅ **已有 9 篇真复盘**（Paimon 依赖 Hadoop / 去重时机 12 单 / msg_seq 不确定性 / 时区对照实验 / ClickHouse TTL 二次踩坑 / exactly-once 验证方法 / 倾斜加盐值不值 / 小文件存读代价 / 压测里那 2 秒的税） |
| `docs/引擎对比.md` | ✅ **已有实测数字**（pandas vs Spark 规模曲线 §2.5 / Flink 流吞吐 §2.6 / 主键表代价 §3 / CH vs Paimon §4bis / 倾斜加盐 §4ter / 小文件存读 §4quater / 阶梯压测 §4quinquies） |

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
│   ├── docker-compose.yml      # Kafka + SeaweedFS + Flink + ClickHouse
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
│   ├── tz_experiment.py        # 【已跑通】时区口径对照实验（量出错误口径的代价）
│   └── spark_compare.py        # 对比实验模板（Spark vs Flink，待 Docker）
├── docs/
│   ├── 指标口径.md              # GMV 三口径、留存、时区、迟到数据
│   ├── 复盘模板.md              # 踩坑记录模板 + 已收录清单
│   ├── 引擎对比.md              # Q1~Q6 全部实测，含规模曲线、流吞吐、倾斜、小文件、压测
│   ├── 面试讲述稿.md            # 5 分钟讲述 + 追问清单
│   ├── 简历.md                  # 简历母版（两个岗位版本 + 追问防线）
│   ├── 简历-投递版.md           # 一页 A4 投递用，填空即用
│   └── fixups/                 # ✅ 9 篇真复盘（001~009）
└── README.md
```

## 现在到哪一步了

| 阶段 | 状态 |
|---|---|
| 造数 + 本地对账（不依赖 Docker） | ✅ **已跑通**，`local_check.py` 输出 PASS |
| SQL / 脚本 / 文档骨架 | ✅ 已写好 |
| **pandas vs Spark 规模曲线（真机实测）** | ✅ **已跑通**，`docs/引擎对比.md` §2.5 有真数字 |
| Docker 环境起来（5 容器） | ✅ 已跑通 |
| 端到端 Flink 链路（Kafka→Paimon→SeaweedFS） | ✅ **已跑通**，全量 200,600 条，13 项对账逐项相等 |
| 时区口径对照实验 | ✅ **已跑通**，`scripts/tz_experiment.py` |
| 复盘文档 | ✅ **9 篇**（`docs/fixups/001~009`） |
| **Q1~Q6 引擎对比** | ✅ **全部实测，无「待测」格子**（§2 六行含 Spark 读 Paimon / §2.6 流吞吐 / §3 主键表代价 / §4bis CH vs Paimon / §4ter 倾斜 / §4quater 小文件 / §4quinquies 压测） |
| **exactly-once 演练（kill TM）** | ✅ **已跑通**，三组对照：8,024,647 → 精确相等 / at-least-once 多 1,810,687 条（+22.56%），恢复 14 秒。见 `docs/fixups/006` |
| **小文件实验（存 vs 读）** | ✅ **已跑通**：240 次提交 → 598 个 data 文件 / 32 倍存储放大，读取只差 1~6%。见 `docs/fixups/008`（含三次测量、前两次结论相反的过程） |
| **阶梯压测（找拐点）** | ✅ **已跑通**：九档 1k→350k，拐点 ≈ **33.8 万行/秒**；顺带挖出「checkpoint 2 秒税」根因（并发 commit 硬编码 1s 退避），sink 并行度 3→1 使 checkpoint 2045ms→72ms。见 `docs/fixups/009` |

## 数据里的 9 个脏特征（每个都是面试考点）

| # | 脏特征 | 面试会怎么追问 | 对应技术点 |
|---|---|---|---|
| 1 | `created_at` 三种格式混用（UTC 裸串 / ISO8601+08:00 / `yyyy/MM/dd`） | 「你怎么保证时间字段解析不丢数？」 | 时区语义、`TRY_CAST` |
| 2 | 0.3% 整行完全重复 | 「重复消费怎么处理？」 | 幂等去重、主键表 |
| 3 | 1% `user_id` 为空 | 「空主键的行你留还是丢？」 | 数据质量规则、脏数据分区 |
| 4 | `amount` 混有 `¥` 前缀、空值、负数退款 | 「金额字段你怎么校验？」 | 类型安全、退款冲正口径 |
| 5 | `status=PAID` 但 `paid_at` 为空 | 「这两个字段矛盾时信哪个？」 | 业务规则、口径对齐 |
| 6 | 2% 记录 `ingest_time` 晚 1~5 天 | 「迟到数据怎么办？」 | watermark、allowed lateness、回刷分区 |
| 7 | 头部商品占 8.6% 订单 | 「数据倾斜怎么解？」 | ✅ 已实测：加盐把聚合 stage 降 33%，但端到端一秒没快 —— 详见 `docs/fixups/007` |
| 8 | 用户等级 / 商品价格有历史版本 | 「拉链表怎么建？」 | SCD2、区间 join |
| 9 | 2% 用户 `is_deleted=1` 但历史有订单 | 「删了的用户算不算 GMV？」 | 口径定义、维表关联策略 |

> ⚠️ 第 6 条和第 9 条是**故意的坏情况**。教程项目永远假设数据准时到达、用户永远存在。

## 环境状态（本机已就位）

| 项 | 状态 |
|---|---|
| Docker Desktop | ✅ 4.100.1，引擎 29.9.3，走 WSL2 后端（20GB / 16 核） |
| 镜像源 | ✅ `daocloud` + `aliyun` 镜像加速（Docker Hub 直连不通） |
| 五个容器 | ✅ kafka / seaweedfs / flink-jm / flink-tm / clickhouse 全部起得来 |
| Flink → Paimon → SeaweedFS | ✅ 实测写入成功（`hadoop-client-api` 补 HdfsConfiguration） |
| 全量 200,600 条灌 Kafka | ✅ 1.77 秒 |
| ODS / DWD 全量 | ✅ 各 7~10 秒跑完，与 pandas 逐项对账相等 |
| ClickHouse ADS | ✅ 8 张表建成（含 2 个 AggregatingMergeTree + 2 个 MV） |

> ⚠️ **MinIO 拉不到了**（2025 年官方撤销公开分发：Docker Hub 全 tag denied、
> dl.min.io 返回 410）。本项目改用 **SeaweedFS** 的 S3 网关替代，接口一样、
> 内存更省（单进程）。细节见 `docker/docker-compose.yml` 里 seaweedfs 段的注释。

## 启动顺序（重跑用）

```powershell
# docker 不在默认 PATH，先补上
$env:PATH = "D:\Program\resources\bin;$env:PATH"

cd docker
docker compose up -d          # 首次会 build flink 镜像（下 Paimon + Kafka connector jar）
docker compose ps             # 等到 kafka / seaweedfs / flink-jm / clickhouse 都是 healthy

# 灌数：CSV → JSONL → Kafka
cd ..
python scripts\csv_to_jsonl.py --out D:\deepseek工作区\_full.jsonl
docker cp D:\deepseek工作区\_full.jsonl lake-kafka:/tmp/full.jsonl
docker exec lake-kafka sh -c "cat /tmp/full.jsonl | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ods_orders --producer-property acks=1 --producer-property compression.type=snappy"

# Flink SQL：建 catalog → ODS → DWD
docker cp sql\00_init_catalog.sql lake-flink-jm:/tmp/00.sql
docker exec lake-flink-jm /opt/flink/bin/sql-client.sh -f /tmp/00.sql
# 01_ods.sql / 02_dwd.sql 同理
```

**访问入口**：Flink UI <http://localhost:8081>、SeaweedFS Filer <http://localhost:8888>、
SeaweedFS Master <http://localhost:9333>、ClickHouse HTTP <http://localhost:8123>、
Kafka 宿主机端口 **29092**（不是 9092，见下面 FAQ）。

> 本鱼提醒：`01_ods.sql` / `02_dwd.sql` 默认是 **batch 模式**（有 `SET 'execution.runtime-mode'='batch'`），
> 跑完就退出。把那一行注释掉就是长跑流作业，Ctrl+C 只断客户端，作业还在集群里跑，
> 要真停得去 Flink UI cancel。

## 环境踩过的坑（后面复现会撞上）

| 坑 | 现象 | 解法 |
|---|---|---|
| Kafka advertised 用 `0.0.0.0` | `IllegalArgumentException: advertised.listeners cannot use the nonroutable meta-address 0.0.0.0`，容器直接 exit 1 | listeners 写 `PLAINTEXT://:9092`（主机名留空） |
| CONTROLLER 不在 advertised 里 | KRaft quorum 起不来 | advertised 里必须同时给 `CONTROLLER://kafka:9093` |
| Paimon 缺 hadoop 类 | `ClassNotFoundException: org.apache.hadoop.hdfs.HdfsConfiguration` | 装 `hadoop-client-api-3.3.4.jar`（不放 runtime，避免 guava 撞车） |
| ClickHouse `Join` 引擎 + 裸 LEFT JOIN | `Code: 264 ... has incompatible type of JOIN`，容器 Exited(8) | 改成 `ANY LEFT JOIN`；改 init SQL 后必须删卷重跑 |
| Flink SQL 文件带 BOM | `TokenMgrError: Lexical error at line 1, column 1. Encountered: "\ufeff"` | 用 `UTF8Encoding($false)` 写文件 |
| append 表有 bucket 没 bucket-key | `You should define a 'bucket-key' for bucketed append mode` | 加 `'bucket-key' = 'order_id'` |
| Kafka 表建在 Paimon catalog 里 | `Paimon Catalog only supports paimon tables` | 先 `USE CATALOG default_catalog` |
| 主键表 last-write-wins 不确定 | 重跑一次 paid_orders 就差 1、金额差几十块 | 加 `msg_seq` + `'sequence.field'`，见 `docs/指标口径.md` §2.2 |

## 对账的基准（`_ground_truth.json`）

> 下面的数字是 `datagen/gen_ecommerce.py` 实际跑出来的，不是编的。
> 机器上 `datagen/out/_ground_truth.json` 就是唯一真相，改数据前先看它。

```json
{
  "raw_rows": 200600,          // Kafka 消息条数 / ODS 行数（含 0.3% 重复）
  "parsed_ok_rows": 196621,    // 拦截掉 3979 条脏数据后剩下的
  "dedup_after_clean": 575,    // 拦截之后才暴露出来的重复（首条脏、次条干净）
  "valid_orders": 196046,      // ← DWD 行数必须等于这个
  "distinct_order_id": 196046, // DWD 里 (dt, order_id) 唯一
  "gmv_valid": 45550615.01,    // ← DWD sum(amount) 必须等于这个
  "rejected_rows": 3979,       // 不可修复、落脏数据侧的行数
  "paid_orders": 159648,       // status=PAID 且 paid_at 非空
  "paid_gmv": 37058075.83,
  "status_contradiction": 4930,// status=PAID 但 paid_at 为空（不剔除，只打标记）
  "late_records": 3882,        // ingest_time 晚于 created_at 超过 1 天
  "skew_top1_product": 712,
  "skew_top1_ratio": 0.0863,   // 头部商品占比
  "dt_count": 61
}
```

**对账的意义**：exactly-once 不是嘴上说的。
DWD 的 `count(*)` 必须等于 **196046**，`sum(amount)` 必须等于 **45550615.01**。
差一条都说明链路有问题。而 ODS 的 `count(*)` 是 **200600** —— 两者不同是**故意的**，
中间经过了「拦截 3979 → 去重 575」两步，详见 `docs/指标口径.md` §2 和 §2.1。

> ⚠️ 这组数字依赖 `msg_seq` 的确定性合并规则（Paimon `sequence.field`）。
> 没有它，同样的数据重跑两次，`paid_orders` 会差 1、金额会差几十块 ——
> 因为 93 组内容有差异的重复消息会 hash 到不同分区，谁赢取决于处理时序。
> 这条坑的完整分析见 `docs/指标口径.md` §2.2。

## 已跑通的实测：pandas vs Spark（不需要 Docker）

这是唯一一份**真数字**，面试可以直接用。完整分析见 `docs/引擎对比.md` §2.5。

```powershell
# 0) 数据已经在了？不在就先造（约 40 秒，400MB CSV）
python datagen\gen_ecommerce.py
python scripts\make_samples.py      # 顺带更新仓库里的小样本

# 1) 先确认清洗逻辑对不对（不依赖任何中间件）
python scripts\local_check.py

# 2) 时区口径对照实验：量出「统一按本地时间解析」的代价
python scripts\tz_experiment.py

# 3) 规模曲线：1x / 20x / 200x，三个核数档
python scripts\scale_curve.py --scales 1,20,200 --repeat 3 --cores 4,16,32

# 4) Spark 真实冷启动（每次开新 python 进程，JVM 真重启）
python scripts\cold_start.py
```

结果（32 核机器，pyspark 4.1.2，2026-11-30 实测）：

| 倍数 | 行数 | 文件 | pandas 读+聚合 | Spark 读+聚合 | Spark 端到端 | 谁快 |
|---|---|---|---|---|---|---|
| 1x | 196,046 | 5.6 MB | **0.13s** | 0.243s | 0.32s | pandas 快 2.5× |
| 20x | 3,920,920 | 107.0 MB | 2.34s | **0.307s** | 0.38s | Spark 快 6.2× |
| 200x | 39,209,200 | 1069.5 MB | 31.32s | **0.900s** | 0.98s | **Spark 快 32×** |

外加冷启动端到端中位数 **8.52s**（JVM+context 5.02s + 首次查询 3.59s）。
200x 的核数明细：`local[4]` 1.261s / `local[16]` **0.900s** / `local[32]` 1.217s。

> **一句话结论（能背下来）**：
> 20 万行时 pandas 快 65 倍（Spark 全是启动开销），
> 3920 万行时 Spark 快 32 倍（pandas 单线程读 1.07 GB）。
> 交叉点在 19.6 万 ~ 392 万行之间。
> **「Spark 比 pandas 快」这句话，缺了数据量前提就是错的。**
> 另外 32 核机器上 `local[32]` 反而比 `local[16]` 慢 35% ——
> 并行度超过分片数就是纯调度开销。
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
| SeaweedFS | 1G | 替代 HDFS/S3（MinIO 镜像已下架） |
| ClickHouse | 6G | serving 层 |
| 系统 + Docker 本身 | ~4G | |
| **合计** | **~19G** | 32G 有余量，留给 IDE 和浏览器 |

## 常见问题

**Q：为什么用 SeaweedFS，不用 MinIO 或 HDFS？**
MinIO 在 2025 年撤销了公开镜像分发（Docker Hub 全部 tag 返回 `denied`、`dl.min.io` 返回 410），
本地拉不到就用不了。SeaweedFS 同样是 S3 兼容的单进程服务，接口一样，
Paimon / Flink / Spark 都认，内存只要 1G。
至于 HDFS：单机跑要 4~6G 且 NameNode 小文件问题会拖垮你，知识点靠八股补就行。
> 注意：SeaweedFS 的 S3 层默认是**宽松模式**，任意 access key 都能读写（本地练习够用，
> 生产必须开真实身份校验）。这也解释了为什么 compose 里没配 `s3.config`。

**Q：Kafka 宿主机端口为什么是 29092 而不是 9092？**
KRaft 模式下 broker 要同时对外（宿主机）和对内（容器网络）可用。
compose 里配了两个 listener：容器间走 `kafka:9092`，宿主机走 `localhost:29092`。
如果你在宿主机上用 `localhost:9092` 连，会连不上 —— 那个端口在宿主机上没有映射。

**Q：为什么不装 Doris？**
Doris 单机 FE+BE 要 6~8G 且部署步骤多、容易卡住。ClickHouse 一条命令起来，1~2G 就能跑。**Serving 层的选型对比放到第 5 周做**，那时你已经能跑通主链路了。

**Q：镜像拉不下来？**
国内网络问题，配置 Docker Desktop 的 registry mirror（Settings → Docker Engine 里加 `registry-mirrors`）。或者把 `docker/.env` 里的 tag 换成你确定能拿到的版本 —— 版本号全集中在那一个文件里，改一处就够。

**Q：`docker compose build` 卡在 curl 下 jar？**
`docker/flink/Dockerfile` 从 Maven Central 拉 Paimon、Kafka connector、hadoop-client-api。
外网不通的话，把 `docker/.env` 里的 `MAVEN_BASE` 改成阿里云镜像：
```
MAVEN_BASE=https://maven.aliyun.com/repository/central
```
还不行就手动下载这几个 jar 放到 `docker/flink/jars/`，然后改 Dockerfile 的 COPY 行
（具体哪几个 jar 文件在 Dockerfile 里有注释写清）。

**Q：启动后 Flink 报 `No FileSystem for scheme: s3`？**
Dockerfile 里复制 `flink-s3-fs-hadoop` 那一步没成功。
进容器确认：`docker compose exec flink-jobmanager ls /opt/flink/lib | grep s3`。

**Q：启动后 Paimon 报 `ClassNotFoundException: org.apache.hadoop.hdfs.HdfsConfiguration`？**
`hadoop-client-api-3.3.4.jar` 没进 `/opt/flink/lib`。
这是 Paimon 的硬依赖 —— `HadoopUtils.getHadoopConfiguration()` 里**无条件** `new HdfsConfiguration()`，
跟你的 warehouse 是 `s3://` 还是 `s3a://` 无关。
确认：`docker compose exec flink-jobmanager ls /opt/flink/lib | grep hadoop`。
没有就是 build 时镜像里 `/opt/flink/opt/` 路径变了，去 `docker/flink/Dockerfile` 里
把 `ls /opt/flink/opt/flink-s3-fs-hadoop-*.jar` 改成你那个版本的实际路径。

**Q：`docker/flink/Dockerfile` 里的 jar 版本号是编的吗？**
**是写死的常量，没联网核实过**（本鱼生成这些文件时这台机器外网不通）。
所以它们都放在 `.env` 里当变量，拉不到就换。Paimon 0.9.0 对应 Flink 1.20 是合理的搭配，
但如果报版本不兼容，去 Paimon 官方 release 页找对应你 Flink 版本的 jar 换上。

**Q：为什么不直接上云 / 用现成的 Docker 镜像？**
因为要练的是「从零把链路搭起来并踩坑」，用一键镜像就练不到 build 和配置这一层。
面试问「你部署过吗」，答「我用别人的 all-in-one 镜像跑过」和答「我自己写 compose 和 Dockerfile」是两档。
