FROM maven:3.9.9-eclipse-temurin-21 AS builder

WORKDIR /build

COPY pom.xml ./
COPY common/pom.xml common/pom.xml
COPY collector/pom.xml collector/pom.xml
COPY flink-job/pom.xml flink-job/pom.xml
COPY rule-publisher/pom.xml rule-publisher/pom.xml
COPY risk-gateway/pom.xml risk-gateway/pom.xml

COPY common/src common/src
COPY collector/src collector/src

RUN mvn -B -pl collector -am -DskipTests package

FROM eclipse-temurin:21-jre-alpine

RUN addgroup -S app && adduser -S app -G app

WORKDIR /app

COPY --from=builder --chown=app:app /build/collector/target/collector-0.1.0-SNAPSHOT.jar /app/collector.jar

USER app

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0"

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/collector.jar \"$@\"", "--"]
