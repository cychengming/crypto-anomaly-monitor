FROM maven:3.9.9-eclipse-temurin-21 AS builder

WORKDIR /build

COPY pom.xml ./
COPY common/pom.xml common/pom.xml
COPY collector/pom.xml collector/pom.xml
COPY flink-job/pom.xml flink-job/pom.xml
COPY rule-publisher/pom.xml rule-publisher/pom.xml
COPY risk-gateway/pom.xml risk-gateway/pom.xml

COPY common/src common/src
COPY flink-job/src flink-job/src

RUN mvn -B -Pcluster -pl flink-job -am -DskipTests package

FROM flink:2.3.1-java21

USER root

RUN mkdir -p /opt/flink/plugins/gs-fs-hadoop /opt/flink/usrlib && \
    cp /opt/flink/opt/flink-gs-fs-hadoop-*.jar /opt/flink/plugins/gs-fs-hadoop/ && \
    chown -R flink:flink /opt/flink/plugins/gs-fs-hadoop /opt/flink/usrlib

COPY --from=builder --chown=flink:flink /build/flink-job/target/flink-job-0.1.0-SNAPSHOT.jar /opt/flink/usrlib/flink-job.jar

USER flink
