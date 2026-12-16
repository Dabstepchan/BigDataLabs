FROM maven:3.9.9-eclipse-temurin-17-alpine AS builder
WORKDIR /build
COPY flink/jobs/pom.xml .
RUN mvn -B -q dependency:go-offline
COPY flink/jobs/src ./src
RUN mvn -B -q package -DskipTests

FROM flink:1.18.1-java17
USER root
RUN mkdir -p /opt/flink/usrlib /opt/flink/checkpoints && chown -R flink:flink /opt/flink/usrlib /opt/flink/checkpoints
COPY flink/flink-conf.yaml /opt/flink/conf/flink-conf.yaml
COPY --from=builder /build/target/streaming-reco-job.jar /opt/flink/usrlib/streaming-reco-job.jar
RUN chown flink:flink /opt/flink/conf/flink-conf.yaml /opt/flink/usrlib/streaming-reco-job.jar
USER flink
