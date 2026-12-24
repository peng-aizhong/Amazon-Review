@echo off
chcp 65001 >nul
start "HiveMetastore" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_hive_metastore.sh"
