param(
  [string]$Sql,
  [string]$Tag
)
$env:PATH = "D:\Program\resources\bin;$env:PATH"
docker cp $Sql lake-flink-jm:/tmp/run.sql | Out-Null
$out = "D:\deepseek工作区\_${Tag}.out"
$err = "D:\deepseek工作区\_${Tag}.err"
$sw = [System.Diagnostics.Stopwatch]::StartNew()
$p = Start-Process -FilePath docker -ArgumentList 'exec','lake-flink-jm','/opt/flink/bin/sql-client.sh','-f','/tmp/run.sql' `
  -RedirectStandardOutput $out -RedirectStandardError $err -PassThru -NoNewWindow
$p.WaitForExit(900000) | Out-Null
$sw.Stop()
$ok = (Get-Content $out -Encoding UTF8 -ErrorAction SilentlyContinue | Select-String 'successfully submitted|Execute statement succeeded').Count -gt 0
"$Tag wall=$([math]::Round($sw.Elapsed.TotalSeconds,2))s ok=$ok"
Get-Content $out -Encoding UTF8 -ErrorAction SilentlyContinue | Select-String -Pattern '^\|' | Select-Object -Last 12
