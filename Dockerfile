# syntax=docker/dockerfile:1

# Stage 1: Build JAR with Gradle on JDK 25 + Alpine
FROM eclipse-temurin:25-jdk-alpine AS builder
WORKDIR /workspace

COPY gradlew settings.gradle build.gradle ./
COPY gradle ./gradle
RUN chmod +x ./gradlew && ./gradlew dependencies --no-daemon

COPY src ./src
RUN ./gradlew shadowJar --no-daemon --stacktrace

# Stage 2: Minimal Alpine JRE runtime + baked input + peak RAM benchmark
FROM eclipse-temurin:25-jre-alpine AS runtime
WORKDIR /app

COPY --from=builder /workspace/build/libs/*-all.jar /app/app.jar
COPY requirement/ad_data.csv/ad_data.csv /app/input/ad_data.csv

COPY <<'EOF' /app/run-bench.sh
#!/bin/sh
set -eu

INPUT_CSV="${1:-/app/input/ad_data.csv}"
OUTPUT_DIR="${2:-/}"
if [ "$#" -ge 2 ]; then
  shift 2
elif [ "$#" -eq 1 ]; then
  shift 1
fi

START_NS=$(date +%s%N 2>/dev/null || true)

java "$@" -jar /app/app.jar --input "$INPUT_CSV" --output "$OUTPUT_DIR"
EXIT_CODE=$?

END_NS=$(date +%s%N 2>/dev/null || true)

CGROUP_PEAK_BYTES=""
if [ -r /sys/fs/cgroup/memory.peak ]; then
  CGROUP_PEAK_BYTES=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || true)
elif [ -r /sys/fs/cgroup/memory/memory.max_usage_in_bytes ]; then
  CGROUP_PEAK_BYTES=$(cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes 2>/dev/null || true)
fi

if [ -n "$CGROUP_PEAK_BYTES" ] && [ "$CGROUP_PEAK_BYTES" != "max" ]; then
  PEAK_MB=$(awk "BEGIN { printf \"%.2f\", $CGROUP_PEAK_BYTES / 1048576 }")
  echo "[BENCHMARK] Cgroup Peak RAM (container): ${PEAK_MB} MB (${CGROUP_PEAK_BYTES} bytes)"
fi

if [ -n "${START_NS:-}" ] && [ -n "${END_NS:-}" ]; then
  ELAPSED_MS=$(awk "BEGIN { printf \"%.1f\", ($END_NS - $START_NS) / 1000000 }")
  echo "[BENCHMARK] Wall Time: ${ELAPSED_MS} ms"
fi

exit "$EXIT_CODE"
EOF

RUN chmod +x /app/run-bench.sh

ENTRYPOINT ["/app/run-bench.sh"]