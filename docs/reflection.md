# Reflection Questions — XICS404 Final Exam

## Q1: Crash recovery scenario

**Scenario:** Pipeline crashes after writing to raw zone but before curated zone.

**Impact on data:** The raw zone holds the ingested JSON payloads (immutable record). Since the crash happened before the curated zone write, the cleaned and anomaly-tagged records for the affected batch are lost. However, because Spark Structured Streaming tracks offset checkpointing separately for each sink, the raw sink has committed its offsets while the curated sink has not. On restart, Spark resumes the curated sink from its last committed checkpoint offset, re-reads the Kafka messages, and reprocesses them. The consumption sink, if also not written, replays from its own checkpoint.

**Checkpoint strategy:** The key is having **independent checkpoint directories per sink** (`/tmp/checkpoints/raw`, `/tmp/checkpoints/curated`, `/tmp/checkpoints/consumption`). This ensures each sink tracks its own progress independently. If Spark's `availableNow` trigger is used on restart, it processes all uncommitted offsets exactly once per sink.

**Outcome:** No permanent data loss. The raw zone will contain a brief duplicate window on replay (idempotent if the same window is re-processed), but the curated and consumption zones catch up correctly.

---

## Q2: Scaling to 50,000 messages/second

**Immediate bottlenecks:**

1. **Kafka broker throughput:** Three brokers with RF=3 means each message is written 3 times. At 50k msg/s, that's 150k write operations/s. Disk I/O on a single machine with 3 containers sharing a disk becomes the first choke point.

2. **Spark processing:** A single local[*] Spark executor processing JSON parsing, validation, and three Parquet sinks will lag behind. JSON parsing is CPU-intensive; Parquet compression adds CPU and I/O.

3. **Data lake I/O:** Writing to three zones simultaneously on local disk creates contention.

**Fixes:**
- Add more Kafka brokers (scale to 5-6) and distribute partitions across them.
- Move Spark to a clustered deployment (YARN/Kubernetes) with multiple executors.
- Replace the local filesystem data lake with HDFS or S3 (object storage) for parallel I/O.
- Increase Kafka partitions to allow more Spark parallelism (e.g., 12 partitions).
- Use columnar encoding (Parquet) from the start to reduce I/O volume.
- Consider a Delta Lake or Iceberg table format for ACID transactions and better compaction.

---

## Q3: Kafka vs Parquet as source of truth

**Kafka as source of truth:**
- *Advantages:* Real-time accessible, immutable event log, replay capability via offset reset, exactly-once semantics with transactions, strong ordering guarantees per partition.
- *Drawbacks:* Retention limited by disk (typically days to weeks), not optimised for analytical queries, no columnar projection, expensive to scan historically.

**Parquet data lake as source of truth:**
- *Advantages:* Columnar format optimised for analytical queries, partition pruning, inexpensive long-term storage, compatible with multiple engines (Spark, Presto, DuckDB).
- *Drawbacks:* Not real-time (batch micro-batches), no built-in offset tracking, eventual consistency, no replay mechanism.

**Preferred scenarios:**
- **Kafka:** When the use case requires sub-second latency, event replay, or strict ordering (e.g., fraud detection, real-time dashboards).
- **Parquet:** When the use case is historical analysis, ML training, regulatory archiving, or BI reporting.

The exam architecture uses both: Kafka for real-time ingestion and Parquet for long-term storage — a common lambda/kappa hybrid.

---

## Q4: Aberrant sensor data for 2 hours

**Detection:** The Spark pipeline's `add_anomaly_column` function flags values outside the thresholds (temp > 35°C, humidity > 90%, pressure < 990 or > 1030 hPa). If a sensor emits nonsense values continuously, the `is_anomaly` flag will be True for nearly every reading. The anomaly rate per sensor type would spike, visible in the consumption zone aggregates (Query 2 anomaly_rate_pct would jump).

**Isolation without deletion:**
1. The raw zone preserves **ALL** data, including aberrant readings — nothing is deleted.
2. In the curated zone, add a new partition column `data_quality = 'valid' | 'suspect'` based on anomaly rate over a sliding window. A sensor whose anomaly rate exceeds a configurable threshold (e.g., 80% over 10 minutes) gets tagged `suspect`.
3. The consumption zone aggregates would have a new flag `sensor_healthy = True | False`.
4. Downstream consumers (API, dashboards) can filter on `data_quality = 'valid'` to exclude suspect data without deleting it.
5. The original aberrant data remains queryable in `data_quality = 'suspect'` partitions for root-cause analysis.

---

## Q5: Adding a new sensor type `co2`

**Files to modify:**

| File | Change |
|------|--------|
| `src/producer.py` | Add `"co2": (350.0, 2000.0)` to `VALID_RANGES`, `"co2": "ppm"` to `UNITS`, `"co2": (350.0, 2000.0)` to `ANOMALY_THRESHOLDS`. Add anomaly rule for co2 (> 1500 ppm). Add `"co2"` to `sensor_types` list in `main()`. |
| `src/spark_pipeline.py` | Add co2 to the validation filter in `parse_and_validate()` (plausibility range ~300-5000 ppm). Add co2 anomaly rule in `add_anomaly_column()` (e.g., co2 > 1500 ppm). |
| `src/api/kafka_utils.py` | Add `"co2"` to `VALID_SENSOR_TYPES`. |
| `src/api/lake_utils.py` | Add `"co2"` to `VALID_SENSOR_TYPES`. |
| `src/api/app.py` | Add co2 physical plausibility range to the POST /readings validation block. |
| `README.md` | Update the data conventions table and architecture description. |
| `src/analytics.py` | Query 3 could be extended to include co2; no structural change needed. |
| `docker-compose.yml` | No change (infrastructure is sensor-agnostic). |
| `docs/architecture.md` | Update the list of sensor types. |

**No changes needed:** Kafka topic configuration (key-based partitioning on the new sensor type works out of the box), data lake layout (partitions by sensor_type automatically include co2), checkpointing.
