# start-flink-alert.ps1 - 启动 Flink 预警演示链路
# 流程：Kafka → FlinkAlertJob → ReplayProducer → flink_alerts.jsonl → 前端 /alert
# 需要：本机 Kafka(9092) 已启动，Java 21

$ErrorActionPreference = "Stop"
$env:JAVA_HOME = "D:\jdk21\jdk-21.0.11"
$root = "D:\AmazonReviews\backend-springboot"
$out = "D:\AmazonReviews\data\model_output\flink_alerts.jsonl"

New-Item -ItemType Directory -Force -Path (Split-Path $out) | Out-Null
# 清空旧预警，保证前端看到本次结果
if (Test-Path $out) { Clear-Content $out }

Write-Host "[1/3] 启动 FlinkAlertJob（独立 JVM，10s 窗口）..."
Start-Process -FilePath "powershell.exe" -ArgumentList @(
  "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command",
  "`$env:JAVA_HOME='D:\jdk21\jdk-21.0.11'; Set-Location '$root'; mvn -q compile exec:java -Dexec.mainClass=com.amazonreviews.streaming.FlinkAlertJob -Dflink.alerts.path='$out'"
) -WindowStyle Minimized

Start-Sleep -Seconds 8
Write-Host "[2/3] 启动 ReplayProducer 回放历史评论..."
Start-Process -FilePath "powershell.exe" -ArgumentList @(
  "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command",
  "`$env:JAVA_HOME='D:\jdk21\jdk-21.0.11'; Set-Location '$root'; mvn -q compile exec:java -Dexec.mainClass=com.amazonreviews.streaming.ReplayProducer"
) -WindowStyle Minimized

Write-Host "[3/3] 预警将写入 $out"
Write-Host "前端 http://localhost:5173/alert 每 2s 会刷新本次结果"
Write-Host "停止：结束 java/mvn 进程即可"
