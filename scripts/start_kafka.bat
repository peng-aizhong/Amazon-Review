@echo off
chcp 65001 >nul
start "Kafka" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_kafka.sh"
