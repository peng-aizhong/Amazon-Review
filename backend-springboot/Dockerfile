FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /build
ENV MAVEN_OPTS="-Xmx1200m"

COPY .mvn/settings.xml /tmp/maven-settings.xml
COPY pom.xml .
# 单独缓存依赖层。后续只改 Scala 源码时，无需重复下载 Spark/Flink 依赖。
RUN mvn -B -ntp -s /tmp/maven-settings.xml dependency:go-offline

COPY src src
RUN mvn -B -ntp -s /tmp/maven-settings.xml -DskipTests package \
    && cp target/amazon-reviews-spark-1.0-SNAPSHOT.jar /build/app.jar

FROM eclipse-temurin:21-jre

WORKDIR /app
COPY --from=build /build/app.jar /app/app.jar

ENV JAVA_OPTS="-Xms256m -Xmx1536m \
--add-opens=java.base/java.lang=ALL-UNNAMED \
--add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens=java.base/java.io=ALL-UNNAMED \
--add-opens=java.base/java.net=ALL-UNNAMED \
--add-opens=java.base/java.nio=ALL-UNNAMED \
--add-opens=java.base/java.util=ALL-UNNAMED \
--add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED \
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
--add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
--add-opens=java.base/sun.security.action=ALL-UNNAMED \
--add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"

EXPOSE 8085
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
