FROM maven:3.9.9-eclipse-temurin-21 AS builder

WORKDIR /build

COPY pom.xml ./
COPY common/pom.xml common/pom.xml
COPY collector/pom.xml collector/pom.xml
COPY flink-job/pom.xml flink-job/pom.xml
COPY rule-publisher/pom.xml rule-publisher/pom.xml
COPY risk-gateway/pom.xml risk-gateway/pom.xml

COPY common/src common/src
COPY rule-publisher/src rule-publisher/src

RUN mvn -B -pl rule-publisher -am -DskipTests package

FROM eclipse-temurin:21-jre-alpine

RUN addgroup -S app && adduser -S app -G app

WORKDIR /app

COPY --from=builder --chown=app:app /build/rule-publisher/target/rule-publisher-0.1.0-SNAPSHOT.jar /app/rule-publisher.jar

USER app

ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0"

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/rule-publisher.jar \"$@\"", "--"]
