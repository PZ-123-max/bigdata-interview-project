# Flink + Paimon + Kafka connector + S3 文件系统
# ================================================
# 为什么需要自定义镜像：官方 flink 镜像里没有这些东西，
# 而 Flink SQL 的所有 connector/catalog 都是「丢 jar 进 lib 目录」的机制。
#
# 构建：
#   cd docker
#   docker compose build flink-jobmanager
#
# 如果下载慢，把 .env 里的 MAVEN_BASE 换成 https://maven.aliyun.com/repository/central

ARG FLINK_IMAGE=flink:1.20-scala_2.12
FROM ${FLINK_IMAGE}

ARG MAVEN_BASE=https://repo1.maven.org/maven2
ARG FLINK_MINOR=1.20
ARG PAIMON_VERSION=0.9.0
ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20

USER root

# ---- 1) Paimon（湖仓表格式，Flink 的 catalog 实现）
RUN set -eux; \
    url="${MAVEN_BASE}/org/apache/paimon/paimon-flink-${FLINK_MINOR}/${PAIMON_VERSION}/paimon-flink-${FLINK_MINOR}-${PAIMON_VERSION}.jar"; \
    echo "downloading: $url"; \
    curl -fsSL --retry 3 -o /opt/flink/lib/paimon-flink.jar "$url"; \
    ls -lh /opt/flink/lib/paimon-flink.jar

# ---- 2) Kafka SQL connector（注意：要用 sql-connector 的 fat jar，不是普通 connector）
RUN set -eux; \
    url="${MAVEN_BASE}/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"; \
    echo "downloading: $url"; \
    curl -fsSL --retry 3 -o /opt/flink/lib/flink-sql-connector-kafka.jar "$url"; \
    ls -lh /opt/flink/lib/flink-sql-connector-kafka.jar

# ---- 3) S3 文件系统（Paimon 的 warehouse 放在 MinIO 上，必须有这个）
#      Flink 发行版自带这个 jar，只是放在 opt/ 下没启用，这里直接复制过去。
#      这是最容易漏的一步 —— 漏了会报 "No FileSystem for scheme: s3"
RUN set -eux; \
    src=$(ls /opt/flink/opt/flink-s3-fs-hadoop-*.jar 2>/dev/null | head -1); \
    if [ -z "$src" ]; then echo "ERROR: opt/ 下没找到 flink-s3-fs-hadoop jar"; ls /opt/flink/opt; exit 1; fi; \
    cp "$src" /opt/flink/lib/; \
    ls -lh /opt/flink/lib/flink-s3-fs-hadoop*.jar

# ---- 4) Python UDF 支持（可选，后面做数据质量校验时用得上，失败不影响主链路）
RUN set -eux; \
    ver="${FLINK_VERSION}"; \
    curl -fsSL --retry 2 -o /opt/flink/lib/flink-python.jar \
      "${MAVEN_BASE}/org/apache/flink/flink-python/${ver}/flink-python-${ver}.jar" \
      || echo "flink-python.jar 下载失败，忽略（不影响主链路）"

USER flink
