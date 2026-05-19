# Analytical Queries Documentation — XICS404 Final Exam

## Queries Overview

Four analytical queries are executed against the curated data lake zone using Spark SQL (via PySpark DataFrame API). This document explains each query, its expected output, and how to interpret the results.

---

## Query 1: Top 5 Hours with Highest Anomaly Count (All Sensors Combined)

**Purpose:** Identify time periods with the most operational anomalies across all sensor types. This helps operations teams pinpoint when environmental conditions were most unstable.

**SQL equivalent:**
```sql
SELECT year(event_time) as y, month(event_time) as m,
       dayofmonth(event_time) as d, hour(event_time) as h,
       COUNT(*) as anomaly_count
FROM curated
WHERE is_anomaly = true
GROUP BY y, m, d, h
ORDER BY anomaly_count DESC
LIMIT 5
```

**Expected output:** A table with year, month, day, hour, and anomaly_count columns. Hours with high anomaly counts may indicate sensor malfunction or genuine environmental events.

---

## Query 2: Global Statistics per Sensor Type

**Purpose:** Provide a summary dashboard of sensor behaviour: central tendency, dispersion, and anomaly rates.

**Metrics computed per sensor type:**
- Mean, min, max, standard deviation of values
- Total readings count
- Anomaly count and anomaly rate as a percentage

**Expected output:** One row per sensor type. Temperature typically shows the highest anomaly rate (threshold > 35°C near the upper bound of 45°C). Humidity anomalies are rare unless the producer's forced anomalies land above 90%.

---

## Query 3: Daily Evolution of Mean and Anomaly Count (Temperature)

**Purpose:** Track how the temperature mean and anomaly count change day-by-day. This time-series view is essential for trend analysis and predictive maintenance.

**Expected output:** A chronological table with year, month, day, daily_mean, and daily_anomaly_count. The mean should hover around the centre of the 15-45°C range (~30°C) since values are uniformly random. Anomaly counts should be roughly consistent day-to-day if the producer ran uniformly.

---

## Query 4: Partition Pruning Demonstration

**Purpose:** Quantify how Hive-style partitioning on `sensor_type` reduces scan volume for filtered queries.

**Methodology:**
1. Count all rows in the curated zone (full scan)
2. Count rows where `sensor_type = 'temperature'` (partition-filtered)
3. Compare execution times
4. Compute speedup factor = time_full / time_filtered

**Expected results:** With 3 equal partitions (one per sensor type), the filtered query should scan roughly 1/3 of the data. In practice, partition pruning means Spark only opens Parquet files in the `sensor_type=temperature/` directory, bypassing `sensor_type=humidity/` and `sensor_type=pressure/` entirely.

**Physical plan evidence:** The physical plan for the filtered query should contain `PartitionFilters: [isnotnull(sensor_type#...), (sensor_type#... = temperature)]` showing Spark prunes partitions at the file listing level.

**Output CSV fields:** `query`, `row_count`, `execution_time_sec`

---

## Running the Analytics

```bash
spark-submit src/analytics.py
```

Results appear in `outputs/analytics/` as CSV files:
- `q1_top5_anomaly_hours/`
- `q2_global_stats/`
- `q3_daily_temperature/`
- `q4_partition_pruning/`

---

## Screenshot Placement

![Screenshot 4 — analytics.py terminal output showing all 4 query results](../outputs/screenshots/screenshot4.png)

![Screenshot 5 — outputs/analytics/ folder showing generated CSV files](../outputs/screenshots/screenshot5.png)
