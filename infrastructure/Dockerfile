FROM node:22.16.0-bookworm-slim AS frontend
WORKDIR /ui
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci
COPY dashboard/ ./
RUN npm run build

FROM maven:3.9.9-eclipse-temurin-21 AS build-java
WORKDIR /src
COPY pom.xml .
COPY event-schema event-schema/
COPY event-generator event-generator/
COPY pipeline-common pipeline-common/
COPY ingestion-api ingestion-api/
COPY stream-jobs stream-jobs/
COPY archive-consumer archive-consumer/
COPY analytics-api analytics-api/
COPY alert-consumer alert-consumer/
COPY integration-tests integration-tests/
COPY --from=frontend /ui/dist/ analytics-api/src/main/resources/static/
RUN --mount=type=cache,target=/root/.m2,sharing=locked mvn -B -ntp -DskipTests package

FROM eclipse-temurin:21-jre-jammy AS services
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 pulse
COPY --from=build-java /src/ingestion-api/target/app.jar /app/ingestion.jar
COPY --from=build-java /src/analytics-api/target/app.jar /app/analytics.jar
COPY --from=build-java /src/archive-consumer/target/app.jar /app/archive.jar
COPY --from=build-java /src/alert-consumer/target/app.jar /app/alerts.jar
USER 10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-jar"]

FROM flink:1.20.5-scala_2.12-java17 AS flink
USER root
# Flink discovers the bundled Prometheus reporter in plugins/metrics-prometheus.
RUN apt-get update && apt-get install -y --no-install-recommends curl jq && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /state/checkpoints/live && chown -R flink:flink /state
COPY --from=build-java /src/stream-jobs/target/app.jar /app/stream.jar
COPY infrastructure/submit-live.sh /app/submit-live.sh
