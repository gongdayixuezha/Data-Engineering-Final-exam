# Architecture Document — XICS404 Final Exam

## 1. Pipeline Overview

```
+-------------------------+
| Python Generator        |
| (producer.py)           |
+-----------+-------------+
            |
            v
+-------------------------+
| Kafka Cluster (3 br.)   |
| topic: sensor-events    |
+-----------+-------------+
            |
   +--------+--------+
   |                  |
   v                  v
+-----------------------+    +-----------------------+
| Spark Structured Str. |    | REST API (Flask)       |
| - parse JSON          |    | GET /sensors           |
| - watermark + window  |    | GET /latest            |
| - anomaly detection   |    | GET /stats             |
| - Parquet sink        |    | POST /readings         |
+-----------+-----------+    +-----------+-----------+
            |                            |
            v                            v
+-----------------------+    +-----------------------+
| Data Lake (local)     |    | Kafka direct read     |
| raw / curated /       |<---| for latest readings   |
| consumption           |    +-----------------------+
+-----------------------+
         ^  |
         |  +--- Spark SQL reads for analytics
+--------------------+
| analytics.py        |
| (batch queries)     |
+--------------------+
```

## 2. Component Descriptions

### 2.1 Kafka Cluster (3 brokers, KRaft mode)
A Confluent Kafka 7.5 cluster without ZooKeeper. Three brokers (kafka1, kafka2, kafka3) form a controller quorum. The cluster is configured with replication-factor=3 and min.insync.replicas=2 for fault tolerance. Kafka UI is available at http://localhost:8080 for monitoring.

### 2.2 Python Producer
A parameterised producer that generates realistic IoT sensor readings. It produces temperature (15-45°C), humidity (30-95%), and pressure (980-1040 hPa) values. At least 10% of messages are forced anomalies. The producer uses acks=all, retries=5, and max_in_flight_requests_per_connection=1 for reliable delivery. Messages are keyed by sensor type to guarantee per-type ordering.

### 2.3 Spark Structured Streaming Pipeline
Consumes the sensor-events topic, parses JSON with an explicit schema, validates physical plausibility, computes independent anomaly detection, performs 5-minute windowed aggregations with a 2-minute watermark, and writes to three data lake zones (raw, curated, consumption) in the Hive-style partitioned layout mandated by the exam.

### 2.4 Data Lake (3 zones)
- **Raw zone**: JSON files, partitioned by ingestion year/month/day/hour. Immutable record of everything that arrived.
- **Curated zone**: Cleaned Parquet files (Snappy), partitioned by sensor_type/year/month/day. Validation and anomaly detection applied.
- **Consumption zone**: Windowed aggregates (5-min windows), Parquet, partitioned by sensor_type/year/month. Ready for dashboards and APIs.

### 2.5 REST API (Flask)
Six endpoints expose the platform:
- Health check
- Sensor type listing
- Latest reading per sensor type (from Kafka)
- Daily statistics (from Parquet data lake)
- Recent anomaly listing
- Publishing new readings to Kafka

### 2.6 Analytical Queries (analytics.py)
Spark SQL batch queries on the data lake:
- Top 5 hours by anomaly count
- Global statistics per sensor type
- Daily temperature evolution
- Partition pruning speedup demonstration
