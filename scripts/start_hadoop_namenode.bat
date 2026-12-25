@echo off
chcp 65001 >nul
start "start_hadoop_namenode" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_hadoop_namenode.sh"
