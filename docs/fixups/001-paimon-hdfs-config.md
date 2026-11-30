# 001 Paimon 建 catalog 报 HdfsConfiguration 找不到，但仓库明明是 S3

> 反例标题：《修复 Paimon catalog 创建失败》 ← 看不出学到了什么

| 项 | 内容 |
|---|---|
| 发现时间 | 2026-11-30 |
| 影响范围 | Flink → Paimon 整条链路建不起来，ODS/DWD 一行都写不进去 |
| 严重级别 | P0 阻塞（链路完全断） |
| 排查耗时 | 约 1.5 小时（其中至少 1 小时在错的方向上） |
| 一句话根因 | Paimon 的 `HadoopUtils.getHadoopConfiguration()` 无条件 `new HdfsConfiguration()`，与 warehouse 是什么 scheme 完全无关 |

---

## 1. 现象

**我看到的**（Flink SQL Client 里执行建 catalog 语句）：

```sql
CREATE CATALOG paimon WITH (
  'type' = 'paimon',
  'warehouse' = 's3://warehouse/',
  's3.endpoint' = 'http://seaweedfs:8333',
  's3.access-key' = 'admin',
  's3.secret-key' = 'admin12345',
  's3.path.style.access' = 'true'
);
```

```text
java.lang.ClassNotFoundException: org.apache.hadoop.hdfs.HdfsConfiguration
Caused by: java.lang.NoClassDefFoundError: org/apache/hadoop/hdfs/HdfsConfiguration
    at org.apache.paimon.catalog.CatalogContext.<init>(CatalogContext.java:53)
    at org.apache.paimon.catalog.CatalogContext.create(CatalogContext.java:73)
    at org.apache.paimon.flink.FlinkCatalogFactory.createCatalog(FlinkCatalogFactory.java:55)
```

**为什么我认为这是问题**：我的 warehouse 是 `s3://`，S3 跟 HDFS 一点关系都没有，
凭什么要 `HdfsConfiguration`？第一反应是"类路径里少了 s3 的实现，fallback 到 HDFS 了"。

**我是怎么发现的**：手动在 sql-client 里敲建表语句，一次就炸。不是对账发现的，
是**链路根本起不来**——这种错误反而好，至少不会静默污染数据。

---

## 2. 排查过程

### 2.1 先确认问题在哪一层

只有一层可查（catalog 都没建成），但还是先确认了镜像里的基础环境：

| 检查项 | 结果 | 结论 |
|---|---|---|
| `/opt/flink/lib/` 有几个 jar | 18 个 | 都是 Flink 自带的，无 hadoop 相关 |
| `/opt/flink/opt/` 有没有 s3 | 有 `flink-s3-fs-hadoop-1.20.5.jar`（30M） | Flink 官方把 s3 放在 opt，默认不加载 |
| 基础镜像版本 | flink **1.20.5**（不是 1.20.0） | 后面 Dockerfile 抠版本号靠这个 |
| `paimon-flink-1.20-0.9.0.jar` 在不在 lib | 在 | connector 本身没问题 |

### 2.2 走错的路（三小时里两小时在这里）

**弯路一：怀疑 scheme 写错了。** 把 warehouse 从 `s3://` 改成 `s3a://`，
再改成 `nosuch://` —— **三种都报同一个错**。这一步花了 10 分钟，但价值很大：
它证明了错误跟 scheme 无关，直接排除了"fallback 到 HDFS"的假设。

**弯路二：怀疑缺 Paimon 的 S3 FileIO 实现。** 下了 `paimon-s3-0.9.0.jar`
（31,776,186 字节），`docker cp` 进两个 Flink 容器的 `/opt/flink/lib/`，重启，
**还是同一个错**。

当时觉得莫名其妙的点：jar 明明在 lib 里，类加载器怎么就看不见？
用 python 的 `zipfile` 把这个 jar 的 entry 全列出来才明白：

```text
总 entry 数: 19542
顶层只有:  org/apache/paimon/s3/S3Loader.class
           org/apache/paimon/s3/S3Loader$1.class
           org/apache/paimon/s3/S3Loader$S3PluginFileIO.class
           META-INF/services/org.apache.paimon.fs.FileIOLoader
真正的东西全在: paimon-plugin-s3/ 前缀下
    paimon-plugin-s3/org/apache/paimon/s3/S3FileIO.class
    paimon-plugin-s3/org/apache/hadoop/...        6254 项
    paimon-plugin-s3/com/amazonaws/services      2753 项
```

**这是 Paimon 的 plugin 布局，不是普通 library jar。**
类在 `paimon-plugin-s3/` 目录下，而 JVM 的 classpath 加载要求包路径从 jar 根开始，
所以 `cp 进 lib` 永远不生效。Paimon 是用自己的 `PluginManager` 从 `plugins/` 目录
以独立 classloader 加载这个 jar 的。

**弯路三：怀疑 Flink 缺 s3 支持。** 把 `/opt/flink/opt/flink-s3-fs-hadoop-1.20.5.jar`
cp 进 lib，重启 → **还是同一个错**。
后来查清楚：这个 jar 是 shaded 的，只含 `org.apache.flink.fs.s3hadoop.*` 和
`s3a` 相关类，**不含 `org.apache.hadoop.hdfs.HdfsConfiguration`**。
它能解决 `No FileSystem for scheme: s3`，解决不了这个问题——两个错长得像，根因完全不同。

### 2.3 真正的根因

到这一步我不再猜了，直接反编译。用 `javap` 看
`org.apache.paimon.utils.HadoopUtils.getHadoopConfiguration(Options)` 的字节码：

```text
28: new  #9   // class org/apache/hadoop/hdfs/HdfsConfiguration
```

**方法里无条件 `new HdfsConfiguration(loadDefaults)`，没有任何 if 判断。**
不是"scheme 是 hdfs 才走这里"，是"只要你建 catalog 就走这里"。

再回头看 `paimon-flink-1.20-0.9.0.jar` 的
`META-INF/services/org.apache.paimon.fs.FileIOLoader`，里面只注册了：

```text
org.apache.paimon.fs.local.LocalFileIOLoader
org.apache.paimon.fs.hadoop.HadoopFileIOLoader
org.apache.paimon.fs.hadoop.HadoopViewFsFileIOLoader
```

**没有 S3 loader。** 所以 `s3://` 的路径会落到 `HadoopFileIO`，
而 `HadoopFileIO` 需要 `Hadoop Configuration` 来做 endpoint / 凭证的桥接。

**机制闭环**：建 catalog → `CatalogContext.create()` → `HadoopUtils.getHadoopConfiguration()`
→ 无条件 `new HdfsConfiguration()` → 类不在 classpath → `NoClassDefFoundError`。
跟 S3 一点关系都没有，是 **Paimon 设计上「任何 catalog 都需要一份 Hadoop Configuration」的硬依赖**。

---

## 3. 方案对比

| 方案 | 做法 | 优点 | 缺点 | 成本 |
|---|---|---|---|---|
| A 补 hadoop-client-api | 下 `hadoop-client-api-3.3.4.jar`（19,458,635 字节）进 lib | 只 19M；一个 jar 解决；不动 Paimon 加载逻辑 | 引入一份 shaded hadoop | 低 |
| B 补 hadoop-client-runtime | 下 `hadoop-client-runtime-3.3.4.jar`（30,085,504 字节）进 lib | 同上，更"完整" | **里面没有 `HdfsConfiguration.class`**（unzip 验证过），放进去了也没用 | 低但无效 |
| C 走 Paimon plugin 机制 | 把 `paimon-s3` 按 plugin 目录布局放进 `plugins/` | 最"正确"，不污染 lib | 需要改镜像目录结构 + 确认 Paimon 的 plugin 搜索路径；0.9.0 的 plugin 加载对 Flink 打包方式有要求 | 中高 |
| D 换回本地文件系统 warehouse | `warehouse` 指 `file:///opt/paimon` | 零依赖 | 丢掉 S3 层，项目要讲的"湖仓存算分离"没了 | 不可接受 |

**选了 A，为什么**：

1. B 被直接排除——**3.3.4 起 hadoop-client 拆成 api + runtime 两个 shaded jar，
   `HdfsConfiguration.class` 和 `conf/Configuration.class` 都在 api 里**（我 unzip 两个 jar 逐个比对过）。
   放 runtime 是白放。
2. A 只放 api，**避免引入第二份 guava / jackson**。Flink 自己是 shaded 的，
   塞一个完整 hadoop runtime 进去，撞车风险大于收益。
3. C 更"正确"，但在 0.9.0 + flink 1.20 这个组合上要试的变量太多，
   而我当时的目标是**先让链路通**。这是有意识的取舍，不是不知道 C 更好。

> 如果这个项目要多环境部署、要升级 Paimon 版本，我会回头做 C。
> 现在硬塞 jar 的做法是"能用但不优雅"，它把版本兼容性变成了隐式约束——
> 这个代价我记在 `docker/flink/Dockerfile` 的注释里了。

---

## 4. 修复与验证

**改了什么**：`docker/flink/Dockerfile` 新增 `ARG HADOOP_VERSION=3.3.4`，
新增第 3.5 段：

```dockerfile
RUN set -eux; \
    curl -fSL --retry 5 --retry-all-errors \
      "${MAVEN_BASE}/org/apache/hadoop/hadoop-client-api/${HADOOP_VERSION}/hadoop-client-api-${HADOOP_VERSION}.jar" \
      -o /opt/flink/lib/hadoop-client-api.jar
```

**怎么证明修好了**（全部是真跑的输出）：

| 验证项 | 修复前 | 修复后 | 期望 |
|---|---|---|---|
| `CREATE CATALOG paimon` | `ClassNotFoundException: HdfsConfiguration` | `[INFO] Execute statement succeeded.` | 成功 ✅ |
| 日志里的 s3 初始化 | 无 | `s3a-file-system metrics system started` | 出现 ✅ |
| `SHOW DATABASES` | 报错 | `default_database` | 有输出 ✅ |
| 建表 + 写入 3 行 | 报错 | Job ID `96ff20533a7dc34d5f4f77f20488ae8f` | 有 Job ✅ |
| 回读 `t_probe` | — | `+I 1 / -U 1 / +U 2 / -U 2 / +U 3` | 数据真在 S3 上 ✅ |

回读那个输出是 Paimon 的 changelog 语义（流式读不会自己结束，得 kill），
但它恰好证明**数据真的落到 SeaweedFS 了**，不是在内存里转了一圈。

**回归范围**：只动了 Flink 镜像的 lib 目录，Kafka / ClickHouse / SeaweedFS 都没碰。
重启后五个容器状态重查：kafka / flink-jm / flink-tm / seaweedfs / clickhouse 全 healthy。

---

## 5. 沉淀

### 5.1 怎么防止它再发生

- [x] 固化进 `docker/flink/Dockerfile`，注释里写清「现象 / 根因 / 为什么不放 runtime」
- [x] 写进 `README.md` 的「环境踩过的坑」表（第 3 行）
- [x] 写进 `docs/引擎对比.md` §1.2 的环境说明
- [ ] 没有自动化测试（镜像构建本身没有 CI，这是这个项目的缺口）

### 5.2 我学到了什么（一句话）

**「jar 在 lib 里」不等于「类在 classpath 里」——先看 jar 内部的目录布局，
再决定是当 library 用还是当 plugin 用。**
`paimon-s3` 的 entry 全在 `paimon-plugin-s3/` 前缀下，这个事实 30 秒就能查到
（`unzip -l` / python zipfile），但我先花了半小时反复 cp + 重启。

### 5.3 如果重做会怎么改

拿到 `ClassNotFoundException` 的第一件事就是 **`javap` 反编译报错那一行所在的方法**，
看调用是不是无条件的。如果是无条件的，就别再猜参数了——去补类。
本次真正的突破点就是 `javap` 出来的那行 `28: new #9 // class HdfsConfiguration`，
之前所有猜测都是在错误的方向上打转。

---

## 6. 面试问答预演（3 分钟内）

**Q：讲一个你踩过的坑。**

> 「[背景 15 秒] 我的链路是 Kafka → Flink → Paimon → 对象存储。
> 用的是 SeaweedFS 的 S3 网关，因为 MinIO 撤了公开镜像。
>
> [现象 20 秒] 建 Paimon catalog 的时候直接报
> `ClassNotFoundException: org.apache.hadoop.hdfs.HdfsConfiguration`。
> 奇怪的是我的 warehouse 是 s3://，跟 HDFS 没关系。
>
> [排查 60 秒] 我先试了三种 scheme：s3://、s3a://、随便编一个 nosuch://，
> 报同一个错 —— 这就排除了「fallback 到 HDFS」的假设。
> 然后我以为缺 Paimon 的 S3 实现，下了 paimon-s3 的 jar 丢进 lib，没变化。
> 列了 jar 内部结构才发现，它是 Paimon 的 plugin 布局，
> 真正的类在 `paimon-plugin-s3/` 这个前缀下面，当普通 library 丢 classpath 永远加载不到。
> 又试了 Flink 自带的 flink-s3-fs-hadoop，还是不行——那个是 shaded 的，只有 s3a 类。
>
> [根因 20 秒] 最后我不猜了，直接 javap 反编译 Paimon 的
> `HadoopUtils.getHadoopConfiguration`，发现它**无条件** `new HdfsConfiguration()`。
> 也就是说 Paimon 任何 catalog 都要一份 Hadoop Configuration，
> 跟 warehouse 是什么 scheme 无关。
>
> [方案 25 秒] 三个方案：放 hadoop-client-runtime、放 hadoop-client-api、
> 或者走 Paimon 的 plugin 目录机制。runtime 里其实没有 HdfsConfiguration 这个类，
> 我 unzip 比对过；plugin 机制更正确但要试的变量太多。
> 我选了 api，19M，只放 api 避免引入第二份 guava/jackson。
>
> [结果 15 秒] 建 catalog 通过，建表写入 3 行，回读出来是 Paimon 的 changelog 序列，
> 证明数据真落到 S3 上了。
>
> [沉淀 15 秒] 固化进 Dockerfile 并写了注释。学到的是：
> **jar 在 lib 里不等于类在 classpath 里**，先看目录布局。」

**可能的追问**：

1. **为什么不直接用 Paimon 的 plugin 机制？** →
   更正确，但要确认 plugin 搜索路径和 Flink 打包方式的兼容性，当时目标是先通链路。
   如果要支持多环境/多版本，我会回头做这个，把版本约束显式化。
2. **hadoop-client-api 和 runtime 的区别？** →
   3.3.4 起拆成两个 shaded jar：api 是编译期接口 + 核心类
   （`Configuration`、`HdfsConfiguration` 都在这），runtime 是运行期实现
   （netty、协议实现等）。我这里只需要类存在，不需要真跑 HDFS，所以 api 够。
3. **这样硬塞 jar 有什么风险？** → guava / jackson 版本撞车。
   现在没撞是因为 Flink 自己 shaded 得干净，但升级 Flink 或 Paimon 时这是第一个要复查的地方。
4. **如果换成生产环境的 S3（比如 AWS）会不一样吗？** →
   不会。这个依赖跟后端存储无关，是 catalog 初始化路径上的固定开销。
   生产上我会把 Hadoop 配置显式传进去（`hadoop-conf-dir`），而不是靠默认值。
