@echo off
chcp 65001 >nul
start "FlinkAlert" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_flink_alert.sh"
