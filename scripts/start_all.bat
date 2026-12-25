@echo off
chcp 65001 >nul
echo Starting Kafka...
start "Kafka" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_kafka.sh"
timeout /t 10 /nobreak >nul
echo Starting HDFS NameNode + DataNode + Hive Metastore...
start "HadoopNameNode" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_hadoop_namenode.sh"
timeout /t 8 /nobreak >nul
start "HadoopDataNode" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_hadoop_datanode.sh"
timeout /t 8 /nobreak >nul
start "HiveMetastore" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_hive_metastore.sh"
timeout /t 10 /nobreak >nul
echo Starting Flink alert job...
start "FlinkAlert" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_flink_alert.sh"
echo Starting backend (http://localhost:8085)...
start "Backend8085" cmd /k ""E:\Program Files\Git\bin\bash.exe" /d/AmazonReviews/scripts/start_backend.sh"
echo All started. Keep the windows open; closing a window stops that service.
timeout /t 4 /nobreak >nul
