# Campaign CSV Benchmark (Gradle + Kotlin + Java 25)

A streaming benchmark application built with **Gradle**, **Kotlin**, and **Java 25** to process large campaign CSV datasets (including 1 GB+ files) and compute top-10 rankings by Click-Through Rate (CTR) and Cost Per Acquisition (CPA).

## Repository Structure

```text
.
├── src/
│   └── main/
│       └── kotlin/
│           └── ...                 # Kotlin source code targeting Java 25
├── output/
│   ├── top10_ctr.csv               # Top 10 campaigns ranked by CTR
│   └── top10_cpa.csv               # Top 10 campaigns ranked by CPA
├── build.gradle.kts                # Gradle Kotlin DSL build configuration (Java 25)
├── settings.gradle.kts
├── Dockerfile                      # Container build for Java 25 / Alpine (optional)
└── README.md
```

## Setup Instructions

### Prerequisites
- **JDK 25** (installed locally or available via toolchains / Docker)
- **Gradle** (or use the included Gradle Wrapper `./gradlew` / `.\gradlew.bat`)
- **Docker** (optional, if running via container).

### Local Setup
1. Clone the repository:
   ```bash
   git clone https://github.com/vukhuongduy123/flintersvietnam.git
   cd flintersvietnam
   ```
2. Verify Java 25 is available:
   ```bash
   java -version
   ```
3. Build the project with Gradle:
   ```bash
   ./gradlew build
   ```
   *(On Windows PowerShell, use `.\gradlew.bat build`.)*

## How to Run the Program

### Option 1: Run with Gradle
Run the application directly via Gradle (adjust arguments/paths as needed for your app):
```bash
./gradlew run --args="--input data/campaigns_1gb.csv --output ./"
```
*(Windows PowerShell: `.\gradlew.bat run --args="--input requirement/ad_data.csv/ad_data.csv --out-dir output"`)*

### Option 2: Run the Packaged JAR with JVM Memory Flags
Build a distribution/fat JAR and run with explicit heap settings to observe memory behavior:
```bash
./gradlew jar
java -Xms256m -Xmx512m -XX:+UseG1GC -jar build/libs/flintersvietnam-1.0-SNAPSHOT-all.jar --input requirement/ad_data.csv/ad_data.csv --output output
```

### Option 3: Run with Docker
Build the container image:
```bash
docker build -t campaign-csv-bench:java25-alpine .
```
Run the container with volume mounts for your input data and output directory:
```bash
docker run --rm \
  campaign-csv-bench:java25-alpine --input /data/campaigns_1gb.csv --out-dir /app/output
```
*(In Windows PowerShell, replace `$(pwd)` with `${PWD}`.)*

### Expected Output Files
After execution, verify the generated result files:
- `output/top10_ctr.csv` — Top 10 campaigns ordered by Click-Through Rate (`CTR`).
- `output/top10_cpa.csv` — Top 10 campaigns ordered by Cost Per Acquisition (`CPA`).

## Libraries Used

Update this list to match the exact dependencies in your `build.gradle.kts`:
- **Kotlin** (`org.jetbrains.kotlin.jvm`) — Primary implementation language targeting JVM 25.
- **Java 25** — Runtime and standard library (`java.nio`, `java.io`, streams/collections, etc.).
- **Gradle Kotlin DSL** — Build automation and dependency management.
- **de.siegmar:fastcsv:4.4.1** - CSV processing library
- **com.github.ajalt.clikt:clikt:5.2.1** - Cli parser library

## Benchmarks (1 GB File)

- **Input File Size**: ~1.0 GB (`3834792` rows)
- **CPU / RAM**: `<e.g., 8-core CPU, 16 GB RAM>`
- **OS / JVM**: `Windows 11 / OpenJDK 25`
- **Total run time**: `7094ms` 
- **Peak Heap / RSS**: `216.70MB`