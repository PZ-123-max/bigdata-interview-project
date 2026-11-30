# =============================================================================
# replay_to_kafka.ps1  ——  把 JSONL 回放进 Kafka
# =============================================================================
# 用法（在项目根目录或任意位置都行，脚本自己会找路径）：
#   .\scripts\replay_to_kafka.ps1                    # 全量回放
#   .\scripts\replay_to_kafka.ps1 -Rows 50000        # 只回放前 5 万条
#   .\scripts\replay_to_kafka.ps1 -Topic ods_orders -Rate 2000
#
# 为什么用 kafka-console-producer 而不是 Python 客户端：
#   你机器上没装 kafka-python，多装一个依赖没必要。
#   apache/kafka 镜像里已经带了全套餐具，docker exec 进去用就行。
#   代价是回放速度受 docker exec 的 stdin 管道限制（约 3~8k 条/秒），够用。
#
# 【坑】Windows 下把中文/emoji 通过管道喂给容器的 stdin，
#   如果编码不对会变成问号。所以：
#     1) csv_to_jsonl.py 写出的是 UTF-8
#     2) 这里用 -Encoding utf8 读，再原样写进管道
#   如果数据里的中文全变成 ???，就是这一步没对上。
# =============================================================================

[CmdletBinding()]
param(
    [int]$Rows = 0,
    [string]$Topic = "ods_orders",
    [string]$JsonlPath = "",
    [switch]$RecreateTopic,
    [int]$Partitions = 3
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
if (-not $JsonlPath) { $JsonlPath = Join-Path $root "datagen\out\orders.jsonl" }
$composeFile = Join-Path $root "docker\docker-compose.yml"

# ---------------------------------------------------------------- 前置检查
Write-Host "[1/4] 检查环境 ..." -ForegroundColor Cyan

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Host "  X 找不到 docker 命令。" -ForegroundColor Red
    Write-Host "    先把 Docker Desktop 装上，装完重启终端确认 'docker version' 能跑。" -ForegroundColor Yellow
    exit 1
}

$running = docker compose -f $composeFile ps --status running --format json 2>$null
if (-not $running) {
    Write-Host "  X 容器没起来。先执行：" -ForegroundColor Red
    Write-Host "      cd docker; docker compose up -d" -ForegroundColor Yellow
    exit 1
}

if (-not (Test-Path $JsonlPath)) {
    Write-Host "  X 找不到 $JsonlPath" -ForegroundColor Red
    Write-Host "    先生成：python scripts\csv_to_jsonl.py" -ForegroundColor Yellow
    exit 1
}

$sizeMB = [math]::Round((Get-Item $JsonlPath).Length / 1MB, 2)
Write-Host "  OK docker 已就绪"
Write-Host "  OK 数据文件 $JsonlPath ($sizeMB MB)"

# ---------------------------------------------------------------- 建 topic
Write-Host "`n[2/4] 准备 topic '$Topic' ..." -ForegroundColor Cyan

$exists = docker compose -f $composeFile exec -T kafka `
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null |
    Where-Object { $_.Trim() -eq $Topic }

if ($exists -and $RecreateTopic) {
    Write-Host "  删除已存在的 topic（-RecreateTopic）..."
    docker compose -f $composeFile exec -T kafka `
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 `
        --delete --topic $Topic | Out-Null
    Start-Sleep -Seconds 3
    $exists = $null
}

if (-not $exists) {
    docker compose -f $composeFile exec -T kafka `
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 `
        --create --topic $Topic --partitions $Partitions --replication-factor 1 | Out-Null
    Write-Host "  已创建 topic，分区数 $Partitions"
} else {
    Write-Host "  topic 已存在，直接追加写"
}

# ---------------------------------------------------------------- 读文件
Write-Host "`n[3/4] 读取数据 ..." -ForegroundColor Cyan

$lines = Get-Content -Path $JsonlPath -Encoding utf8
if ($Rows -gt 0 -and $Rows -lt $lines.Count) {
    $lines = $lines[0..($Rows - 1)]
    Write-Host "  只取前 $Rows 条（-Rows 参数）"
}
Write-Host "  待发送 $($lines.Count) 条"

# ---------------------------------------------------------------- 发进去
Write-Host "`n[4/4] 回放中（Ctrl+C 可中断，已发的消息不会丢）..." -ForegroundColor Cyan

$sw = [System.Diagnostics.Stopwatch]::StartNew()

# 关键参数说明：
#   acks=1            —— leader 写入即返回。练手够用；acks=all 会让速度掉一半。
#   linger.ms=20      —— 攒 20ms 再发，批量变大、吞吐高。设 0 会变成一条一请求。
#   batch.size=65536  —— 64KB 一批，默认 16KB 偏小。
#   compression=snappy—— 压缩后网络占用小很多，200MB 数据能压到 40MB 左右。
$lines | docker compose -f $composeFile exec -T kafka `
    /opt/kafka/bin/kafka-console-producer.sh `
    --bootstrap-server localhost:9092 `
    --topic $Topic `
    --producer-property acks=1 `
    --producer-property linger.ms=20 `
    --producer-property batch.size=65536 `
    --producer-property compression.type=snappy

$sw.Stop()
$rate = if ($sw.Elapsed.TotalSeconds -gt 0) {
    [math]::Round($lines.Count / $sw.Elapsed.TotalSeconds, 0)
} else { 0 }

Write-Host "`n完成：$($lines.Count) 条，耗时 $([math]::Round($sw.Elapsed.TotalSeconds,1)) 秒，约 $rate 条/秒" -ForegroundColor Green

# ---------------------------------------------------------------- 校验
Write-Host "`n校验 topic 内的消息量 ..." -ForegroundColor Cyan
docker compose -f $composeFile exec -T kafka `
    /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell `
    --bootstrap-server localhost:9092 --topic $Topic

Write-Host @"

下一步：
  1) 打开 Flink UI 看 ODS 作业是否在跑： http://localhost:8081
  2) 在 sql-client 里核对：
       docker compose -f $composeFile exec flink-jobmanager ./bin/sql-client.sh
       SELECT COUNT(*) FROM paimon.lake.ods_orders;
     期望 = $($lines.Count)（ODS 不去重，所以等于消息数）

如果数字对不上：
  - 小于期望 → Flink 作业在回放过程中才启动，前面那段没消费到。
              停掉作业，用 -RecreateTopic + 从 earliest-offset 重新来。
  - 大于期望 → 之前已经回放过一次，offset 没重置。这是"至少一次"的正常表现，
              正好拿来讲 exactly-once：ODS 多出来，DWD 靠主键去重 + sequence.field
              合并后仍等于 196046。
"@ -ForegroundColor DarkGray
