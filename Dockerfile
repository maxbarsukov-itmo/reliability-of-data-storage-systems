FROM gradle:8.14.3-jdk21 AS builder
WORKDIR /workspace
COPY settings.gradle.kts build.gradle.kts LICENSE ./
COPY src/main src/main
RUN gradle --no-daemon installDist

FROM eclipse-temurin:21-jre
COPY --from=builder /workspace/build/install/raft-kv /app
ENV RAFT_BIND=0.0.0.0
EXPOSE 8080
ENTRYPOINT ["/app/bin/raft-kv"]
