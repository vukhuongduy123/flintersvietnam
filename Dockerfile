
# syntax=docker/dockerfile:1

# Stage 1: Build JAR with Gradle on JDK 25 + Alpine
FROM eclipse-temurin:25-jdk-alpine AS builder
WORKDIR /workspace

COPY gradlew settings.gradle build.gradle ./
COPY gradle ./gradle
RUN chmod +x ./gradlew && ./gradlew dependencies --no-daemon

COPY src ./src
RUN ./gradlew shadowJar --no-daemon --stacktrace

# Stage 2: Minimal Alpine JRE runtime
FROM eclipse-temurin:25-jre-alpine AS runtime
WORKDIR /app

COPY --from=builder /workspace/build/libs/*-all.jar /app/app.jar
COPY requirement/ad_data.csv/ad_data.csv /app/input/ad_data.csv

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
CMD ["--input", "/app/input/ad_data.csv", "--output", "/app/output"]
