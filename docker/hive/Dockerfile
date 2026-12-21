FROM apache/hive:3.1.3

USER root

COPY lib/mysql-connector-j-8.0.33.jar /opt/hive/lib/

RUN chown hive:root /opt/hive/lib/mysql-connector-j-8.0.33.jar \
    && chmod 644 /opt/hive/lib/mysql-connector-j-8.0.33.jar \
    && sed -i 's|$TEZ_HOME/\*:$TEZ_HOME/lib/\*:$HADOOP_CLASSPATH|$TEZ_HOME/*:$HADOOP_CLASSPATH|' /entrypoint.sh

USER hive
