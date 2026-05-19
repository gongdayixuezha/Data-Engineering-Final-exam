# XICS404 Final Exam — End-to-End IoT Data Engineering Platform

**Candidate:** Ruiqing Wang  
**Date:** 19 May 2026  
**Course:** Big Data Engineering (XICS404) — EFREI Paris

---

## 1. Overview

### Objectives
Design and implement a complete data engineering platform that handles the full lifecycle of IoT sensor data:

- **Generation** → **Ingestion (Kafka)** → **Processing (Spark Structured Streaming)** → **Storage (3-zone Data Lake)** → **Exposure (REST API)** → **Consumption (Analytics)**

### Scope
The platform ingests sensor readings (temperature, humidity, pressure) from industrial IoT devices, processes them in real time, detects anomalies, computes 5-minute rolling aggregates, stores results in a Hive-partitioned data lake, exposes them via a REST API, and supports batch analytical queries.

### Technologies Used
| Layer | Technology | Version |
|-------|-----------|---------|
| Message Broker | Apache Kafka (Confluent, KRaft) | 7.5.5 |
| Containerisation | Docker Compose | v2+ |
| Stream Processing | PySpark Structured Streaming | 3.5.3 |
| API | Flask | 3.1+ |
| Kafka Client | kafka-python-ng | 2.2.5 |
| Storage | Parquet (Snappy) + JSON | — |
| Monitoring | Kafka UI | latest |

---

## 2. Architecture

```
                         ┌──────────────────────────┐
                         │     Python Generator      │
                         │     (producer.py)         │
                         └────────────┬─────────────┘
                                      │ JSON over TCP
                                      ▼
                         ┌──────────────────────────┐
                         │   Kafka Cluster (3 br.)   │
                         │   topic: sensor-events    │
                         │   RF=3, minISR=2, P=3    │
                         └────────────┬─────────────┘
                                      │
                    ┌─────────────────┼─────────────────┐
                    │                                   │
                    ▼                                   ▼
     ┌──────────────────────────┐        ┌──────────────────────────┐
     │  Spark Structured Str.   │        │    REST API (Flask)       │
     │  - from_json + schema    │        │    :5000                   │
     │  - validation filter     │        │    GET /health             │
     │  - is_anomaly detection  │        │    GET /sensors            │
     │  - 5-min watermark+agg   │        │    GET /<type>/latest      │
     │  - triple zone write     │        │    GET /<type>/stats       │
     └────────────┬─────────────┘        │    GET /anomalies          │
                  │                      │    POST /readings          │
     ┌────────────┼─────────────┐        └────────────┬─────────────┘
     ▼            ▼             ▼                      │
 ┌─────────┐ ┌──────────┐ ┌────────────┐              │
 │  Raw    │ │ Curated  │ │Consumption │              │
 │  JSON   │ │ Parquet  │ │  Parquet   │◄─────────────┘
 │ year/mo │ │sensor/   │ │ sensor/    │  Spark SQL reads
 │ /day/hr │ │year/mo/  │ │ year/mo    │  (analytics.py)
 │         │ │day       │ │            │
 └─────────┘ └──────────┘ └────────────┘
   /tmp/datalake/raw/   /tmp/datalake/curated/   /tmp/datalake/consumption/
```

### Component Descriptions

**Kafka Cluster:** Three brokers in KRaft mode (no ZooKeeper). The `sensor-events` topic has 3 partitions with replication factor 3. Messages are keyed by sensor type, guaranteeing per-type ordering within each partition.

**Python Producer:** Generates realistic readings for temperature (15-45°C), humidity (30-95%), and pressure (980-1040 hPa). Configured with `acks=all`, `retries=5`, `max_in_flight_requests_per_connection=1` for guaranteed delivery. At least 10% of messages are forced anomalies to test the detection pipeline.

**Spark Structured Streaming:** Subscribes to `sensor-events`, parses JSON with an explicit schema, filters physically implausible values, independently computes anomaly flags, applies a 2-minute watermark with 5-minute tumbling windows, and writes to three data lake zones with independent checkpointing.

**Data Lake (3 zones):**
- *Raw:* Unmodified JSON payloads, partitioned by ingestion year/month/day/hour.
- *Curated:* Validated, anomaly-tagged Parquet files (Snappy), partitioned by sensor_type/year/month/day.
- *Consumption:* Windowed aggregates (mean, min, max, count, anomaly count), partitioned by sensor_type/year/month.

**REST API:** Six Flask endpoints providing health, sensor listing, latest readings, daily statistics, anomaly listing, and reading submission. Consistent JSON error handling with 400/404/422/500 distinction.

**Analytics:** Batch Spark SQL queries demonstrating partition pruning and producing CSV reports.

---

## 3. Instructions

### 3.1 Prerequisites

- **Docker** 20.10+ with Docker Compose v2+
- **Python** 3.9+
- **Java** 11+ (for Spark)
- **Apache Spark** 3.5.x (with `spark-submit` on PATH)
- At least 8 GB of free RAM

### 3.2 Installation

```bash
# Step 1: Clone / extract the project
cd LASTNAME_FIRSTNAME_exam

# Step 2: Install Python dependencies
pip install -r requirements.txt

# Step 3: Create required directories
mkdir -p /tmp/datalake /tmp/checkpoints
mkdir -p outputs/analytics outputs/screenshots
```

### 3.3 Step-by-Step Execution

**Phase 1 — Start Kafka cluster and create topic (Part 1)**

```bash
# Start all containers
docker compose up -d

# Wait 30 seconds for brokers to be ready
sleep 30

# Verify containers are running
docker ps

# Create the sensor-events topic
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:29092 \
  --create --topic sensor-events \
  --partitions 3 --replication-factor 3

# Verify topic configuration ★ SCREENSHOT HERE ★
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events
```

![Screenshot 6 — Kafka UI showing sensor-events topic with 3 partitions](outputs/screenshots/screenshot6.png)

**Phase 2 — Run the producer (Part 2)**

```bash
# Send 200 messages at 10 msg/s from site-A-rack-12
python src/producer.py --count 200 --rate 10 --source site-A-rack-12

# ★ SCREENSHOT HERE ★ — terminal output showing "Sent X/200 messages..."
```

![Screenshot 7 — producer.py terminal output showing 200 messages with anomaly count](outputs/screenshots/screenshot7.png)

```bash
# Verify messages in Kafka UI or via console consumer
docker exec kafka1 kafka-console-consumer \
  --bootstrap-server kafka1:29092 \
  --topic sensor-events --from-beginning --max-messages 5
```

**Phase 3 — Start Spark pipeline (Part 3)**

```bash
# Submit the Spark streaming job (runs continuously)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  src/spark_pipeline.py
```

![Screenshot 8 — Spark Streaming output showing all 3 sinks started](outputs/screenshots/screenshot8.png)

Let the pipeline run for 2-3 minutes to accumulate data, then stop it with Ctrl+C.

```bash
# Verify data lake structure
find /tmp/datalake -type f | head -30

# ★ SCREENSHOT HERE ★ — directory tree output
```

![Screenshot 9 — Data lake directory structure with Parquet and JSON files](outputs/screenshots/screenshot9.png)

**Phase 4 — Run analytical queries (Part 4)**

```bash
spark-submit src/analytics.py
```

![Screenshot 10 — analytics.py complete output with 4 queries and speedup factor](outputs/screenshots/screenshot10.png)

**Phase 5 — Start REST API (Part 5)**

```bash
# Open a NEW terminal and run the API
python src/api/app.py

# In another terminal, test the API
curl -s http://localhost:5000/api/v1/health | python -m json.tool
```

![Screenshot 11 — Flask API startup log](outputs/screenshots/screenshot11.png)

**Phase 6 — Test all endpoints**

```bash
# Run the full test suite
chmod +x tests/test_curl_commands.sh
./tests/test_curl_commands.sh

# ★ SCREENSHOT HERE ★ — API test output
```

![Screenshot 12 — API curl test results for all 6 endpoints](outputs/screenshots/screenshot12.png)

![Screenshot 14 — Complete curl test suite summary](outputs/screenshots/screenshot14.png)

### 3.4 Fault Tolerance Test (Part 1)

```bash
# Before: describe topic
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events

# Stop kafka2
docker stop kafka2
sleep 15

# After: describe topic again
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:29092 \
  --describe --topic sensor-events

# Restart
docker start kafka2
```

See `docs/fault_tolerance.md` for expected output and analysis.

---

## 4. Technical Choices

### 4.1 Partitioning Strategy for the Curated Zone

**Choice:** Hive-style partitioning by `sensor_type/year/month/day` on event time.

**Reasoning:** Sensor type is the primary query filter in almost all use cases (API endpoints filter by sensor type, analytical queries aggregate per type). Partitioning by sensor_type first enables coarse-grained partition pruning — a query for "temperature stats" only scans `sensor_type=temperature/`. The year/month/day hierarchy on event_time supports time-range queries (daily stats for the last N days) with further pruning. Event time (rather than ingestion time) was chosen because business questions reference when the measurement occurred, not when it arrived.

**Alternatives considered:** (1) Partitioning by source/site — rejected because most queries span sites but filter by sensor type. (2) Flat layout with no partitioning — rejected because full scans at IoT scale would be prohibitively slow. (3) Ingestion time partitioning — rejected because event time is more meaningful for trend analysis, and late-arriving data would be misplaced.

### 4.2 Spark Structured Streaming outputMode

**Choice:** `append` mode for all three sinks.

**Reasoning:** The exam requires only appending new data to each zone. Neither the raw zone (immutable log), the curated zone (cleaned records), nor the consumption zone (windowed aggregates) requires updating or deleting previously written records. Windowed aggregates with watermark use append mode because Spark only emits a window result once the watermark has passed the window end, ensuring the output for that window is final and will not be updated later.

**Alternatives considered:** (1) `update` mode — would emit partial window results before the window closes, producing many intermediate files and making consumption-zone reads inconsistent. (2) `complete` mode — not supported with watermark and aggregation, and would rewrite the entire result table on each trigger.

### 4.3 Replication Factor and min.insync.replicas

**Choice:** `replication-factor=3`, `min.insync.replicas=2`.

**Reasoning:** With 3 brokers and RF=3, each partition is replicated to all three brokers. Setting minISR=2 means a producer with `acks=all` waits for acknowledgment from at least 2 replicas (including the leader). This tolerates the failure of one broker without losing write availability — if one broker fails, 2 ISRs remain, satisfying minISR=2, so producers continue to receive acknowledgments. With minISR=1, a leader could acknowledge writes that exist on only one broker, risking data loss if that broker fails before replication completes. With minISR=3, the loss of any broker would block all writes (availability sacrificed for consistency — the CAP trade-off).

**Alternatives considered:** (1) RF=1 / minISR=1 — no fault tolerance, data loss on any broker failure. Explicitly prohibited by the exam. (2) RF=3 / minISR=3 — better consistency but zero tolerance for broker failure; the cluster would reject writes if any single broker went down. This sacrifices availability unnecessarily for an IoT monitoring use case where brief unavailability is acceptable.

### 4.4 Event Time vs Ingestion Time

**Choice:** Event time (sensor timestamp in the payload) for curated and consumption zones; ingestion time for raw zone partition paths.

**Reasoning:** The raw zone uses the hour-of-arrival for partitioning because its purpose is to preserve the exact sequence of ingestion — it records what arrived and when. The curated and consumption zones use event time because business queries are temporal: "what was the average temperature yesterday?" refers to when the sensor measured it, not when Kafka received it. Using ingestion time in curated would misplace late-arriving data (e.g., a sensor with intermittent connectivity sending buffered readings from hours ago).

**Alternatives considered:** Using ingestion time everywhere — simpler but semantically incorrect for analytics. Using event time everywhere including raw zone — would scatter late data across partition directories, making it hard to trace ingestion order or replay by arrival time.

### 4.5 End-to-End Delivery Semantics

**Choice:** At-least-once semantics across the full pipeline.

**Reasoning:**
- **Producer side:** `acks=all` with `retries=5` and `max_in_flight_requests_per_connection=1` guarantees the producer never loses a message and retries on failure, but retries can cause duplicates if the broker received the message but the acknowledgment was lost.
- **Spark side:** The Kafka source in Spark Structured Streaming commits offsets to Kafka after writing each micro-batch. If Spark crashes between writing to the data lake and committing offsets, on restart it re-reads the same messages and re-writes them, creating duplicates.
- **Overall:** The pipeline guarantees no data loss (at-least-once), but duplicates are possible. Exactly-once would require idempotent writes (e.g., Delta Lake with `transactionId`) or Kafka transactions across the read-process-write cycle, which significantly increases complexity and latency.

**Limitations:** Duplicate rows in the curated and consumption zones can inflate aggregate counts. Mitigation: the consumption zone aggregates are per-window, so if Spark replays a window, duplicate aggregate rows with the same `window_start` can appear. A production system would add a deduplication step (e.g., using `dropDuplicates` on window_start + sensor_type) or switch to Delta Lake with `merge` for idempotent upserts.

---

## 5. Results

### 5.1 Analytical Queries (excerpt)

After running `producer.py --count 200` and `spark_pipeline.py`:

| Query | Key Result |
|-------|-----------|
| Top 5 anomaly hours | Shows hours with highest anomaly spike |
| Global stats | temperature mean ≈ 30°C, humidity mean ≈ 62%, pressure mean ≈ 1010 hPa |
| Daily temperature evolution | Daily mean stable around 30°C, constant anomaly counts |
| Partition pruning speedup | ~2.5-3x speedup with sensor_type filter |

Full results in `outputs/analytics/`.

### 5.2 Kafka UI Screenshots

![Screenshot 13 — Kafka UI Consumer Groups page](outputs/screenshots/screenshot13.png)

Kafka UI at http://localhost:8080 shows:
- Topic `sensor-events` with 3 partitions
- Consumer group lag (should be near 0 when pipeline is caught up)
- Message throughput graphs

### 5.3 Sample API Responses

**GET /api/v1/health:**
```json
{
  "status": "success",
  "data": {
    "status": "healthy",
    "zones": {
      "raw": {"available": true, "path": "/tmp/datalake/raw"},
      "curated": {"available": true, "path": "/tmp/datalake/curated/domain=iot"},
      "consumption": {"available": true, "path": "/tmp/datalake/consumption/use_case=sensor_averages"}
    }
  }
}
```

**GET /api/v1/sensors/temperature/stats?days=3:**
```json
{
  "status": "success",
  "data": {
    "sensor_type": "temperature",
    "days": 3,
    "daily_stats": [
      {"day": "2026-05-19", "mean_value": 30.12, "min_value": 15.3, "max_value": 44.8,
       "total_observations": 45, "total_anomalies": 5}
    ]
  }
}
```

---

## 6. Limitations and Improvements

### Current Limitations

1. **Data lake on local filesystem:** Writes are serialised by the local disk, and there is no replication or cross-machine access. In production, this should be HDFS, S3, or Azure Data Lake Storage with a table format (Delta Lake / Iceberg).

2. **Single Spark executor:** `local[*]` mode limits throughput. A production deployment would use a YARN or Kubernetes cluster with multiple executors.

3. **No schema registry:** The JSON schema is hard-coded in both the producer and Spark parser. Adding Confluent Schema Registry would enable schema evolution and backward compatibility.

4. **At-least-once semantics:** As discussed in Section 4.5, duplicate rows can appear in the data lake after Spark restarts. Delta Lake with merge/upsert would provide exactly-once semantics.

5. **No alerting:** Anomalies are computed and stored but not actively pushed to any notification system. A production system would add a Kafka topic for alerts consumed by PagerDuty/OpsGenie.

6. **Limited API authentication:** The REST API has no authentication or rate limiting, making it unsuitable for production exposure.

### What I Would Do With Two Extra Days

1. **Day 1:** Migrate the data lake to MinIO (S3-compatible) with Delta Lake. Implement exactly-once writes using `foreachBatch` with Delta merge. Add a schema registry (Apicurio or Confluent). Containerise the Spark job and API with Docker.

2. **Day 2:** Add a Prometheus + Grafana monitoring stack with dashboards for pipeline throughput, consumer lag, and anomaly rates. Implement alerting via a webhook to Slack/Teams. Write comprehensive unit tests for the producer and API. Add CI/CD with GitHub Actions that runs the full pipeline on each push.

---

## 7. Project Structure

```
LASTNAME_FIRSTNAME_exam/
├── README.md                  # This file
├── docker-compose.yml         # 3-broker Kafka cluster + Kafka UI
├── requirements.txt           # Python dependencies (pinned)
├── docs/
│   ├── architecture.md        # Architecture diagram and component descriptions
│   ├── fault_tolerance.md     # Fault tolerance test protocol and results
│   ├── analytics.md           # Analytical queries documentation
│   └── reflection.md          # 5 reflection questions
├── src/
│   ├── producer.py            # Kafka producer (Part 2)
│   ├── spark_pipeline.py      # Spark Structured Streaming pipeline (Part 3)
│   ├── analytics.py           # Batch analytical queries (Part 4)
│   └── api/
│       ├── __init__.py
│       ├── app.py             # Flask REST API (Part 5)
│       ├── kafka_utils.py     # Kafka helpers for the API
│       └── lake_utils.py      # Data lake access helpers for the API
├── outputs/
│   ├── analytics/             # CSV files from analytical queries
│   └── screenshots/           # Screenshots directory
└── tests/
    └── test_curl_commands.sh  # Curl test suite for the API
```

---

## Appendix B: Submission Checklist

- [x] `docker compose up -d` starts all containers
- [ ] `sensor-events` topic exists with 3 partitions and RF=3
- [ ] `python src/producer.py --count 200` sends messages
- [ ] `spark-submit src/spark_pipeline.py` starts the pipeline
- [ ] Three data lake zones contain files
- [ ] API responds on `http://localhost:5000/api/v1/health`
- [ ] All 6 endpoints are functional
- [x] README.md contains all required sections
- [x] requirements.txt is up to date
- [x] No absolute user paths in the code
- [ ] Zip archive named `LASTNAME_FIRSTNAME_exam.zip`

---

Good luck and happy pipelining!
