"""
spark_pipeline.py — Spark Structured Streaming Pipeline
Part 3 of the XICS404 final exam.

Consumes sensor-events from Kafka, parses JSON, validates, detects anomalies,
computes 5-minute windowed aggregations, and writes three data lake zones:
  raw, curated, consumption.

Usage:
    set PYSPARK_PYTHON=python
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.1 src/spark_pipeline.py
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, BooleanType
)
from pyspark.sql.functions import (
    col, from_json, to_timestamp, from_unixtime,
    window, avg, min as spark_min, max as spark_max,
    count, sum as spark_sum, when, lit, year, month,
    dayofmonth, hour, date_format
)


# ---------------------------------------------------------------------------
# Paths — use C:/tmp for Windows compatibility
# ---------------------------------------------------------------------------
RAW_PATH = "C:/tmp/datalake/raw/source=kafka/topic=sensor-events"
CURATED_PATH = "C:/tmp/datalake/curated/domain=iot"
CONSUMPTION_PATH = "C:/tmp/datalake/consumption/use_case=sensor_averages"

CHECKPOINT_RAW = "C:/tmp/checkpoints/raw"
CHECKPOINT_CURATED = "C:/tmp/checkpoints/curated"
CHECKPOINT_CONSUMPTION = "C:/tmp/checkpoints/consumption"

# ---------------------------------------------------------------------------
# JSON schema — must match the producer contract
# ---------------------------------------------------------------------------
SENSOR_SCHEMA = StructType([
    StructField("sensor", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("unit", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("source", StringType(), True),
    StructField("anomaly", BooleanType(), True),
])


def create_spark_session():
    """Create a local Spark session with checkpointing enabled."""
    return (
        SparkSession.builder
        .appName("XICS404-SparkStreaming-Pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_from_kafka(spark):
    """Subscribe to sensor-events in streaming mode. Spark 3.1.1 compatible."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092,localhost:9094,localhost:9096")
        .option("subscribe", "sensor-events")
        .load()
    )


def parse_and_validate(raw_df):
    """
    Parse JSON payloads, extract event_time, and filter invalid records.
    """
    parsed = (
        raw_df
        .select(
            from_json(col("value").cast("string"), SENSOR_SCHEMA).alias("data"),
            col("timestamp").alias("kafka_ts"),
        )
        .select("data.*", "kafka_ts")
        .withColumn("event_time",
            to_timestamp(from_unixtime(col("timestamp") / 1000)))
        .drop("timestamp")
    )

    # Filter out physically implausible values
    validated = parsed.filter(
        (col("sensor").isin("temperature", "humidity", "pressure")) &
        (col("value").isNotNull()) &
        (
            ((col("sensor") == "temperature") & (col("value").between(-50.0, 80.0))) |
            ((col("sensor") == "humidity")    & (col("value").between(0.0, 100.0))) |
            ((col("sensor") == "pressure")    & (col("value").between(500.0, 1100.0)))
        )
    )
    return validated


def add_anomaly_column(df):
    """
    Compute is_anomaly INDEPENDENTLY of the producer's self-declared flag.
    Rules: temp > 35 C, humidity > 90%, pressure < 990 or > 1030 hPa.
    """
    return df.withColumn(
        "is_anomaly",
        when(
            ((col("sensor") == "temperature") & (col("value") > 35.0)) |
            ((col("sensor") == "humidity") & (col("value") > 90.0)) |
            ((col("sensor") == "pressure") & (col("value") < 990.0)) |
            ((col("sensor") == "pressure") & (col("value") > 1030.0)),
            lit(True)
        ).otherwise(lit(False))
    )


def write_raw_zone(df):
    """Raw zone: JSON files, partitioned by ingestion year/month/day/hour."""
    out_df = (
        df.select(
            col("sensor"), col("value"), col("unit"),
            col("event_time"), col("source"),
            col("is_anomaly"), col("kafka_ts"),
            year(col("event_time")).alias("year"),
            month(col("event_time")).alias("month"),
            dayofmonth(col("event_time")).alias("day"),
            hour(col("event_time")).alias("hour"),
        )
    )
    return (
        out_df.writeStream
        .format("json")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_RAW)
        .option("path", RAW_PATH)
        .partitionBy("year", "month", "day", "hour")
        .trigger(processingTime="30 seconds")
        .start()
    )


def write_curated_zone(df):
    """Curated zone: Parquet (snappy), partitioned by sensor_type/year/month/day."""
    out_df = (
        df.select(
            col("sensor").alias("sensor_type"),
            col("value"), col("unit"), col("event_time"),
            col("source"), col("is_anomaly"),
            year(col("event_time")).alias("year"),
            month(col("event_time")).alias("month"),
            dayofmonth(col("event_time")).alias("day"),
        )
    )
    return (
        out_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_CURATED)
        .option("compression", "snappy")
        .option("path", CURATED_PATH)
        .partitionBy("sensor_type", "year", "month", "day")
        .trigger(processingTime="30 seconds")
        .start()
    )


def write_consumption_zone(df):
    """Consumption zone: 5-min windowed aggregates, Parquet, by sensor_type."""
    aggregated = (
        df
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            window(col("event_time"), "5 minutes"),
            col("sensor").alias("sensor_type"),
        )
        .agg(
            avg("value").alias("mean_value"),
            spark_min("value").alias("min_value"),
            spark_max("value").alias("max_value"),
            count("value").alias("num_observations"),
            spark_sum(col("is_anomaly").cast("int")).alias("num_anomalies"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("sensor_type"),
            col("mean_value"), col("min_value"), col("max_value"),
            col("num_observations"), col("num_anomalies"),
            year(col("window.start")).alias("year"),
            month(col("window.start")).alias("month"),
        )
    )

    return (
        aggregated.writeStream
        .format("parquet")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_CONSUMPTION)
        .option("compression", "snappy")
        .option("path", CONSUMPTION_PATH)
        .partitionBy("sensor_type", "year", "month")
        .trigger(processingTime="60 seconds")
        .start()
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("[PIPELINE] Reading from Kafka topic sensor-events...")
    kafka_df = read_from_kafka(spark)

    print("[PIPELINE] Parsing and validating records...")
    validated_df = parse_and_validate(kafka_df)

    print("[PIPELINE] Computing independent anomaly detection...")
    enriched_df = add_anomaly_column(validated_df)

    print("[PIPELINE] Starting raw zone sink...")
    raw_query = write_raw_zone(enriched_df)

    print("[PIPELINE] Starting curated zone sink...")
    curated_query = write_curated_zone(enriched_df)

    print("[PIPELINE] Starting consumption zone sink...")
    consumption_query = write_consumption_zone(enriched_df)

    print("[PIPELINE] All sinks started. Waiting for data (do NOT close this window)...")
    print(f"  Raw:         {RAW_PATH}")
    print(f"  Curated:     {CURATED_PATH}")
    print(f"  Consumption: {CONSUMPTION_PATH}")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
