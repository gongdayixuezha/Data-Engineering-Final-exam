"""
analytics.py — Analytical Queries with Spark SQL
Part 4 of the XICS404 final exam.

Uses Spark SQL (NOT DataFrame API) to avoid cloudpickle serialization
issues with Spark 3.1.1 + Python 3.10+.

Usage:
    set PYSPARK_PYTHON=python
    spark-submit src/analytics.py
"""

import os
import time
import csv
from pyspark.sql import SparkSession


CURATED_PATH = "C:/tmp/datalake/curated/domain=iot"
OUTPUT_DIR = "outputs/analytics"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("XICS404-Analytics")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    os.makedirs(os.path.join(OUTPUT_DIR, "q1_top5_anomaly_hours"), exist_ok=True)
    os.makedirs(os.path.join(OUTPUT_DIR, "q2_global_stats"), exist_ok=True)
    os.makedirs(os.path.join(OUTPUT_DIR, "q3_daily_temperature"), exist_ok=True)
    os.makedirs(os.path.join(OUTPUT_DIR, "q4_partition_pruning"), exist_ok=True)

    # Load curated data
    print(f"[ANALYTICS] Loading curated data from {CURATED_PATH}...")
    curated = spark.read.option("mergeSchema", "true").parquet(CURATED_PATH)
    curated.createOrReplaceTempView("curated")

    row_count = spark.sql("SELECT COUNT(*) FROM curated").collect()[0][0]
    print(f"[ANALYTICS] Loaded {row_count} curated records.")

    if row_count == 0:
        print("[ANALYTICS] WARNING: No data. Run spark_pipeline.py first!")
        spark.stop()
        return

    # ---- Query 1: Top 5 hours with most anomalies ----
    print("\n" + "=" * 60)
    print("QUERY 1: Top 5 hours with highest anomaly count")
    print("=" * 60)
    q1 = spark.sql("""
        SELECT
            year(event_time) as yr,
            month(event_time) as mo,
            dayofmonth(event_time) as dy,
            hour(event_time) as hr,
            COUNT(*) as anomaly_count
        FROM curated
        WHERE is_anomaly = true
        GROUP BY yr, mo, dy, hr
        ORDER BY anomaly_count DESC
        LIMIT 5
    """)
    q1.show(truncate=False)
    q1.write.mode("overwrite").option("header", "true").csv(
        os.path.join(OUTPUT_DIR, "q1_top5_anomaly_hours"))

    # ---- Query 2: Global stats per sensor type ----
    print("\n" + "=" * 60)
    print("QUERY 2: Global statistics per sensor type")
    print("=" * 60)
    q2 = spark.sql("""
        SELECT
            sensor_type,
            ROUND(AVG(value), 3) as mean,
            ROUND(MIN(value), 3) as min,
            ROUND(MAX(value), 3) as max,
            ROUND(STDDEV(value), 3) as stddev,
            COUNT(*) as total_readings,
            SUM(CAST(is_anomaly AS INT)) as anomaly_count,
            ROUND(SUM(CAST(is_anomaly AS INT)) / COUNT(*) * 100, 2) as anomaly_rate_pct
        FROM curated
        GROUP BY sensor_type
        ORDER BY sensor_type
    """)
    q2.show(truncate=False)
    q2.write.mode("overwrite").option("header", "true").csv(
        os.path.join(OUTPUT_DIR, "q2_global_stats"))

    # ---- Query 3: Daily temperature evolution ----
    print("\n" + "=" * 60)
    print("QUERY 3: Daily mean & anomaly count for temperature")
    print("=" * 60)
    q3 = spark.sql("""
        SELECT
            year(event_time) as yr,
            month(event_time) as mo,
            dayofmonth(event_time) as dy,
            ROUND(AVG(value), 3) as daily_mean,
            SUM(CAST(is_anomaly AS INT)) as daily_anomaly_count
        FROM curated
        WHERE sensor_type = 'temperature'
        GROUP BY yr, mo, dy
        ORDER BY yr, mo, dy
    """)
    q3.show(50, truncate=False)
    q3.write.mode("overwrite").option("header", "true").csv(
        os.path.join(OUTPUT_DIR, "q3_daily_temperature"))

    # ---- Query 4: Partition pruning demonstration ----
    print("\n" + "=" * 60)
    print("QUERY 4: Partition pruning demonstration")
    print("=" * 60)

    t0 = time.time()
    count_all = spark.sql("SELECT COUNT(*) FROM curated").collect()[0][0]
    t_all = time.time() - t0

    t0 = time.time()
    count_temp = spark.sql(
        "SELECT COUNT(*) FROM curated WHERE sensor_type = 'temperature'"
    ).collect()[0][0]
    t_temp = time.time() - t0

    print(f"  Full scan count:     {count_all} rows in {t_all:.4f}s")
    print(f"  Filtered (temp):     {count_temp} rows in {t_temp:.4f}s")
    speedup = t_all / t_temp if t_temp > 0 else float("inf")
    print(f"  Speedup factor:      {speedup:.2f}x")

    with open(os.path.join(OUTPUT_DIR, "q4_partition_pruning", "results.csv"),
              "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["query", "row_count", "execution_time_sec"])
        w.writerow(["full_scan", count_all, round(t_all, 4)])
        w.writerow(["temperature_filtered", count_temp, round(t_temp, 4)])
        w.writerow(["speedup_factor", f"{speedup:.2f}x", ""])

    print("\n[DONE] All 4 queries completed.")
    print(f"Results saved to {OUTPUT_DIR}/")
    spark.stop()


if __name__ == "__main__":
    main()
