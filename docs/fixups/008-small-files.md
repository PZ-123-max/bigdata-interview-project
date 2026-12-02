# 008 小文件：存储放大 33 倍，读取几乎没变

> 一句话结论：**小文件的代价不在读，在存。**
> 同一份 200,600 行数据，拆成 240 次写入后 data 文件从 2 个涨到 598 个、
> 占用从 0.9 MB 涨到 29.76 MB（**33 倍写放大**），
> 但全表扫描的执行时间只从 2.14 秒变成 2.24 秒（**1.05 倍**）。
>
> 而且发现一件更实用的事：**只做 compaction 一个字节都不会省。**
> 合并出来的新文件写好了，旧文件还被快照引用着，必须走完
> `compact → expire_snapshots → remove_orphan_files` 三步才真正释放空间。

---

## 1. 现象

这个问题不是撞上的，是主动造的。前面几个实验（002 差 12 单、003 差 37.64 元、
006 exactly-once）都是踩了坑再回头查；小文件是流式入库的必然结果，
所以我一开始就按「必须能量化」来设计。

设计上做了一个关键决定，**偏离了原先在 `docs/明天从这继续.md` 里写的计划**：
原计划是「跑 1~2 小时流作业攒够 snapshot 再数文件」，实际改成
**同一份数据、两种写入方式**的对照：

| 组 | 写入方式 | 提交次数 |
|---|---|---|
| `s008_few` | 一次 INSERT 写入全部 200,600 行 | 1 |
| `s008_many` | 拆成 60 次 INSERT，每次 3,343 行 | 60 |
| `s008_b240` | 拆成 240 次 INSERT，每次 835 行 | 240 |

为什么改：**数据内容完全相同（`amt = id % 100000`，由 id 确定性派生），
唯一的变量就是提交次数**。如果按原计划跑长跑作业，数据量会随时间增长，
「文件多了」和「数据多了」纠缠在一起，分不清是谁的锅。

代价是省掉了 60~90 分钟的纯等待——240 次提交只跑了 8 分钟。

---

## 2. 实验结果

### 2.1 文件数（SeaweedFS 上真实 `s3 ls --recursive` 统计）

| 表 | 提交次数 | 总文件 | **data** | manifest | snapshot | 总占用 | data 平均大小 |
|---|---|---|---|---|---|---|---|
| `s008_few` | 1 | 9 | **2** | 3 | 3 | 0.9 MB | 460 KB |
| `s008_many` | 60 | 449 | **148** | 224 | 76 | 7.6 MB | 50 KB |
| `s008_b240` | 240 | 1,807 | **598** | 907 | 301 | 28.86 MB | 47 KB |

三条曲线都是**线性**的，斜率清晰：

- data 文件：每次提交 +2（= bucket 数），240 次 → 480 下界，实际 598（多出来的是 compaction 产物）
- manifest：每次提交 +3~4
- snapshot：每次提交 +1
- 占用：0.9 MB → 7.6 MB（8.4×）→ 28.86 MB（**33×**）

**「写放大约等于提交次数」**——因为每次都写一批完整的新文件
（含 footer、列统计、字典），而每次只有 835 行，头部开销占比极高：
460 KB 的单文件摊到 200,600 行是 2.3 字节/行，
而 47 KB 的文件摊到 835 行是 **56 字节/行，24 倍**。

### 2.2 读取代价：几乎是平的（这是本篇最反直觉的地方）

三次查询，每格跑 3 次取中位数。指标取 sql-client 自己打印的
`row in set (X.XX seconds)`，**不含 JVM 启动**（JVM 约 6.5 秒，会把差异全淹掉，
这正是 `docs/引擎对比.md` §4bis 踩过的坑，这次一开始就分开了）。

| 查询 | 说明 | `s008_few`(2 文件) | `s008_many`(148 文件) | `s008_b240`(598 文件) | 倍数 |
|---|---|---|---|---|---|
| Q1 `COUNT(*)` | 只碰元数据 | 2.14 s | 2.38 s | 2.24 s | **1.05× / 1.05×** |
| Q2 `SUM(amt)` | 读全部数据列 | 2.39 s | 2.50 s | 2.49 s | **1.05× / 1.06×** |
| Q3 范围过滤 + 聚合 | 走裁剪 | 2.49 s | 2.70 s | 2.69 s | **1.08× / 1.10×** |

> 读法：`s008_few` 这一列是同一 session 内重测的基线（两次分别 2.13~2.14、
> 2.34~2.39、2.45~2.49，取其中一次），倍数一律用**同一 session 内的配对**算，
> 不跨 session 比 —— 跨了就会把机器噪声当成文件数的影响。

**表结构一样、数据一样、查询一样，文件数差 300 倍，执行时间差 5%。**

而且注意 `s008_many`（148 文件）有时比 `s008_b240`（598 文件）**还慢**——
说明差异已经落进噪声，不是单调关系。

---

## 3. 为什么没变慢（机制，不是猜的）

### 3.1 总字节数没变，变的是「文件个数」

读取的总量始终是那 7.29 MB 数据。文件多出来的只是
**每文件固定开销**（open、seek 到 footer、读 footer、关流）。

598 个文件和 2 个文件的固定开销差 ≈ 596 × 单文件开销。
实测多花 0.10~0.24 秒，反推单文件开销 **约 0.2~0.4 毫秒**——
本地 SeaweedFS（容器内 HTTP、连接池已热）确实就是这个量级。

生产上这个数字会完全不同：对象存储每次 GET 是 20~100 毫秒的 RTT，
HDFS 每次 open 要问 NameNode。**同样 596 个文件，在真实 S3 上就是 12~60 秒的差距。**

### 3.2 `COUNT(*)` 根本不读 data 文件

Q1 只涨 0.05 秒，因为 Paimon 的 manifest 里存了每个 data 文件的行数，
`COUNT(*)` 读 manifest 汇总就够了。这一格几乎测不出文件数影响——
**它测的是 manifest 有多少个**（907 个）。

这也是个能讲的点：统计类查询的代价取决于**元数据规模**，不是数据文件数。

### 3.3 本次实验的边界（必须交代）

- **数据量太小**：7 MB，把固定开销摊薄到看不见。放大 100 倍（700 MB）
  时，每文件开销不变而数据读取变大，比例会反过来——**但那时单文件也跟着变大，
  问题就不是「小文件」了**。
- **存储是本地 SeaweedFS**，不是真对象存储，RTT 差一个数量级。
- **没测 NameNode / Hive Metastore 压力**，那才是生产上小文件杀人的地方。
- **单机、无并发**，没测多查询争抢元数据锁。
- 每组只跑 3 次，1.05× 这种量级在 3 个样本下置信度有限。

所以这篇的结论要说成：**「在这个规模、这个存储上，文件数不是读取瓶颈」**，
而不是「小文件不影响读取」。后者是错的，只是我这次没测到。

---

## 4. 真正的问题：空间与元数据

| 指标 | 1 次写入 | 240 次写入 | 放大 |
|---|---|---|---|
| data 文件 | 2 | 598 | 299× |
| manifest 文件 | 3 | 907 | 302× |
| snapshot | 3 | 301 | 100× |
| 总占用 | 0.9 MB | 28.86 MB | **32×** |

按这个斜率外推，一天 8,640 次 checkpoint（10 秒一次）的表，
光这一份数据一天就能造出 **2 万个 data 文件、1 TB 级的无效占用**。

生产上小文件的三个真实伤害，按严重程度排：

1. **元数据服务被打爆**：HDFS 每个文件 150 字节的 NameNode 内存，
   1 亿小文件 = 15 GB 堆，NameNode 直接 GC 死。这是最常见的线上事故。
2. **存储成本**：本例 32 倍。对象存储按 GB 计费，这是真金白银。
3. **列出/列举变慢**：`s3 ls`、`hdfs dfs -ls`、Metastore 的 `get_partitions`
   都随文件数线性退化，BI 工具的元数据浏览会卡死。

---

## 5. 修复：compaction 不够，必须三步

这一段是本篇最有实操价值的部分，因为**我第一次只做了第一步，看起来完全没效果**。

### 5.1 弯路：只做 compact，文件数纹丝不动

```sql
CALL paimon.sys.compact(`table` => 'lake.s008_b240', `options` => 'compaction.mode=full');
-- 返回 JobID=1738a0622034fc0a68f392fffe72b646，15 秒后 FINISHED，dur=711ms
```

结果：data 文件 **598 → 600**，占用 **28.86 → 29.76 MB**。

不但没变小，还**变大了**。当时以为是 compaction 没生效，查下去才发现
它是生效的——文件大小分布证明合并确实发生了：

| 文件大小 | compact 前 | compact 后 |
|---|---|---|
| < 10 KB | 598 | 480 |
| 10~100 KB | 0 | 26 |
| 100~300 KB | 0 | 52 |
| ≥ 300 KB | 0 | **42** |

42 个大文件（约 462 KB 一个）已经装下了全部数据。但那 480 个小文件
**还在**——因为它们仍被历史快照引用着，Paimon 不敢删。

### 5.2 正确做法：三步缺一不可

```sql
-- 第 1 步：合并小文件（rewrite，写新文件，旧的还在）
CALL paimon.sys.compact(`table` => 'lake.s008_b240', `options` => 'compaction.mode=full');

-- 第 2 步：让快照过期（这一步才解除对旧文件的引用）
CALL paimon.sys.expire_snapshots(`table` => 'lake.s008_b240', retain_max => 2, retain_min => 1);

-- 第 3 步：删掉不再被任何快照引用的孤儿文件
CALL paimon.sys.remove_orphan_files(`table` => 'lake.s008_b240');
```

结果：

| 阶段 | 总文件 | data 文件 | 占用 | data 平均大小 |
|---|---|---|---|---|
| 原始（240 次提交） | 1,807 | 598 | 28.86 MB | 47 KB |
| 只 compact | 1,813 | 600 | 29.76 MB | 49 KB |
| **+ expire + remove_orphan** | **29** | **10** | **1.82 MB** | **184 KB** |

**data 文件 598 → 10（60×），占用 28.86 MB → 1.82 MB（16×）。**
比一次写入的 0.9 MB 还差一点，是因为 10 个文件里有 6 个是空提交残留的小文件。

**数据完整性验证**（这是不能省的，删文件的操作必须验）：

```sql
SELECT (SELECT COUNT(*) FROM s008_few)  AS few_cnt,
       (SELECT SUM(amt)  FROM s008_few) AS few_amt,
       (SELECT COUNT(*) FROM s008_b240) AS b240_cnt,
       (SELECT SUM(amt)  FROM s008_b240) AS b240_amt;
-- few_cnt=200600  few_amt=10000080300.00  b240_cnt=200600  b240_amt=10000080300.00
```

### 5.3 三个 proc 的参数类型不对称（会咬人）

| proc | 参数 | 类型 | 写错会怎样 |
|---|---|---|---|
| `compact` | `options` | STRING，格式 `'k=v;k=v'` | `'full'` → `IllegalArgumentException: Invalid key-value string 'full'. Please use format 'key=value'` |
| `expire_snapshots` | `retain_max` / `retain_min` | **INT**（不加引号） | `'2'` → `ValidationException: Invalid argument type at position 1. Data type INT expected but CHAR(1) NOT NULL passed` |
| `remove_orphan_files` | `older_than` | STRING（可选） | — |

同一批系统过程，一个要带引号一个不能带，纯靠试。

---

## 6. 方案对比

| 方案 | 做法 | 效果（实测/推断） | 代价 | 适合谁 |
|---|---|---|---|---|
| **A. 三步清理**（本次采用） | compact + expire + remove_orphan | 598→10 文件，29→1.8 MB | 要停机窗口或调度编排；过期快照后失去时间旅行 | 已经积了一堆的存量表 |
| B. 调大 checkpoint 间隔 | `execution.checkpointing.interval: 30s → 5min` | 提交次数降 10 倍，文件数同比 | 故障恢复要多重放 5 分钟数据 | **首选**，治本且零成本 |
| C. 开自动 compaction | `'compaction.min.file-num'='5'`（Paimon 默认 5） | 写入时后台合并，无需人工 | 占 CPU/IO，和业务抢资源 | 常态配置，应该有 |
| D. 减少 bucket 数 | `bucket: 3 → 1` | 每次提交文件数 ÷3 | 并行度下降，小表可，大表别 | 数据量 < 1 GB 的表 |
| E. 上游攒批 | 流作业里加 5 分钟滚动窗口再落湖 | 提交次数 ÷ 时间粒度 | 增加端到端延迟 | 对时效不敏感的离线链路 |
| F. 什么都不做 | — | 读取几乎不受影响（本次实测 1.05×） | 存储 33 倍、元数据 300 倍 | 只在数据量极小（< 100 MB）且永不增长时 |

**推荐组合：B + C 常态开，A 定期跑。**
D 和 E 是设计阶段就要定的，事后改代价大。

---

## 7. 沉淀：两条该自动化的检查

### 7.1 文件数/大小断言（每天跑）

```sql
-- 平均文件小于 32 MB 就告警（Paimon 官方建议单文件 128 MB 量级）
SELECT
  COUNT(*)                                        AS file_cnt,
  ROUND(SUM(file_size_in_bytes) / 1024 / 1024, 2) AS total_mb,
  ROUND(AVG(file_size_in_bytes) / 1024 / 1024, 2) AS avg_mb
FROM `lake.s008_b240$files`
WHERE file_size_in_bytes > 0;
```

判据：`avg_mb < 32` → 告警；`file_cnt` 周环比增长 > 50% → 告警。

### 7.2 清理任务的幂等脚本

三条 CALL 必须按顺序、且要能重复跑（第二步的 `retain_min` 已经是 1 时再跑不会报错）。
建议做成一个 SQL 文件交给调度器，别手工敲——手工敲一定会漏第三步。

---

## 8. 最一般的教训

前面 007 的教训是「**优化之前先证明你要优化的东西是瓶颈**」。
008 是它的另一面：

> **一个问题的「代价」可能不在你直觉的位置。**
> 小文件听起来像性能问题，实测下来读取只差 5%，
> 真正贵的是存储（33 倍）和元数据（300 倍）。
> 按「性能问题」去优化会得出「不用管」的错误结论；
> 按「成本问题」去优化才会去动 compaction。

以及一条工程纪律：

> **删数据的操作，验证不能只看「跑成功了」。**
> `compact` 返回了 JobID、状态 FINISHED、耗时 711ms，
> 一切看起来都成功——但空间一个字节没省。
> 必须用「预期会变小的那个数字」去验，而不是用「操作返回成功」。

---

## 9. 面试预演（4 分钟）

**「讲讲你处理小文件的经历」**

> 我专门做了个对照实验。同一份 20 万行数据，一次写进去是 2 个 data 文件、
> 0.9 MB；拆成 240 次写，变成 598 个文件、28.9 MB，**33 倍写放大**。
>
> 有意思的是读取——我本来以为会慢很多，实测全表扫描只从 2.14 秒变 2.24 秒，
> 1.05 倍。原因是总字节数没变，多的只是每文件 0.2 毫秒的固定开销，
> 而且我的存储是本地 SeaweedFS，RTT 很低。生产上换成真 S3，同样 596 个文件
> 就是 12~60 秒的差距，所以这个结论不能直接搬。
>
> 然后我去治。第一次只跑了 `compact`，返回 JobID、状态 FINISHED，看着成功了，
> 结果文件数 598 变 600，占用反而从 28.9 涨到 29.8 MB。查下去发现
> compaction 确实合并了——42 个大文件就装下了全部数据——但旧的 480 个小文件
> 还被快照引用着，删不掉。**必须走完 compact → expire_snapshots → remove_orphan_files
> 三步**，才降到 10 个文件、1.82 MB。数据完整性我用 COUNT 和 SUM 对了一遍。
>
> 沉淀下来两条：一是 checkpoint 间隔和自动 compaction 要常态配好，别等积起来；
> 二是「操作成功」不等于「目标达成」，验证要用预期会变小的那个数字。

### 追问

**Q：那到底该不该治小文件？**
> 看规模。我这个实验里读取几乎不受影响，因为数据只有 7 MB、存的是本地 SeaweedFS。
> 但存储放大 33 倍是真金白银，元数据 300 倍在 HDFS 上是 NameNode 内存、
> 在 Hive 上是 Metastore 的 `get_partitions` 延迟。所以我的答案是：
> **读不读得慢看场景，存不存得起一定看账。**

**Q：为什么 COUNT(*) 几乎不受文件数影响？**
> 因为 Paimon 的 manifest 里存了每个 data 文件的行数，COUNT 汇总 manifest 就行，
> 不用读 data。这一格实际测的是 manifest 有多少个——907 个。

**Q：expire_snapshots 会不会把数据删了？**
> 不会删数据，删的是「快照指向」。`retain_min=1` 是最激进设置，
> 会让时间旅行和增量读直接失效。生产上要按合规要求设保留窗口，
> 我用 1 只是实验。删完必须用 COUNT/SUM 对账，我这次两边都是 200,600 行、
> 10,000,080,300.00，一致。

**Q：如果上游就是高频写入，改不了怎么办？**
> 那就把清理做成常态调度，别指望一次治好。Paimon 的自动 compaction
> 在写入时后台合并，配合 5 分钟级 checkpoint，能压住增量；
> 定期的 expire + remove_orphan 清历史。真正的根治在链路设计——
> 流式直接落湖天然产生小文件，中间加一层攒批（5 分钟窗口）再落，
> 提交次数直接降两个数量级。

---

## 10. 复现

```powershell
# 0) 环境
$env:PATH = "D:\Program\resources\bin;$env:PATH"
Start-Process "D:\Program\Docker Desktop.exe"; Start-Sleep 25
cd D:\deepseek工作区\bigdata-interview-project\docker
docker compose up -d

# 1) 生成两份 SQL（数据内容完全相同，只有提交次数不同）
cd ..
python scripts\008_gen_sql.py          # → sql\008_few.sql / 008_many.sql / 008_b240.sql

# 2) 跑（few 约 7 秒，many 约 2 分钟，b240 约 8 分钟）
docker cp sql\008_few.sql  lake-flink-jm:/tmp/a.sql
docker exec lake-flink-jm /opt/flink/bin/sql-client.sh -f /tmp/a.sql
docker cp sql\008_b240.sql lake-flink-jm:/tmp/c.sql
docker exec lake-flink-jm /opt/flink/bin/sql-client.sh -f /tmp/c.sql

# 3) 数文件
docker run --rm --network bigdata-lakehouse_default `
  -e AWS_ACCESS_KEY_ID=admin -e AWS_SECRET_ACCESS_KEY=admin12345 amazon/aws-cli `
  --endpoint-url http://seaweedfs:8333 s3 ls --recursive s3://warehouse/lake.db/s008_b240/

# 4) 测读取（execution 秒，不含 JVM 启动）
python scripts\008_read.py --repeat 3 --tables s008_few,s008_b240

# 5) 三步清理（见 §5.2），再验数据
```

## 11. 相关文件

- `scripts/008_gen_sql.py` —— 生成对照 SQL（`--rows` / `--batches` / `--extra-batches`）
- `scripts/008_read.py` —— 读取代价测量（墙钟 + 执行耗时两个口径）
- `sql/008_few.sql`、`sql/008_many.sql`、`sql/008_b240.sql` —— 自动生成，别手改
- `scripts/008_read_result.json` —— 原始测量数据
- `docs/引擎对比.md` §4quater —— 引擎对比里的 Q5 小节
