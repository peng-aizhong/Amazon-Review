@echo off
chcp 65001 >nul
start "HadoopDataNode" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_hadoop_datanode.sh"
