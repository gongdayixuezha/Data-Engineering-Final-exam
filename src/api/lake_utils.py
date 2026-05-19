"""
lake_utils.py — Data lake access helpers for the REST API.
Part 5 of the XICS404 final exam.

Reads Parquet files from the curated and consumption zones
to serve the sensor statistics endpoints.
"""

import os
import glob
import pandas as pd

# Same paths used by spark_pipeline.py
CURATED_PATH = "C:/tmp/datalake/curated/domain=iot"
CONSUMPTION_PATH = "C:/tmp/datalake/consumption/use_case=sensor_averages"

VALID_SENSOR_TYPES = {"temperature", "humidity", "pressure"}


def _read_parquet_dir(path: str) -> pd.DataFrame:
    """Read all Parquet files under a directory into a pandas DataFrame."""
    if not os.path.isdir(path):
        return pd.DataFrame()
    parquet_files = glob.glob(os.path.join(path, "**", "*.parquet"), recursive=True)
    if not parquet_files:
        return pd.DataFrame()
    return pd.read_parquet(path)


def get_daily_stats(sensor_type: str, days: int = 7) -> list[dict]:
    """
    Return daily statistics (from consumption zone) for the last N days.

    Uses the consumption zone aggregates already computed by Spark.
    Falls back to curated zone if consumption zone is empty.
    """
    if sensor_type not in VALID_SENSOR_TYPES:
        return []

    sensor_path = os.path.join(CONSUMPTION_PATH, f"sensor_type={sensor_type}")
    if not os.path.isdir(sensor_path):
        # Fallback: build stats from curated zone
        return _stats_from_curated(sensor_type, days)

    try:
        df = pd.read_parquet(sensor_path)
        if df.empty:
            return _stats_from_curated(sensor_type, days)

        # Filter last N days
        df["window_start"] = pd.to_datetime(df["window_start"])
        cutoff = pd.Timestamp.now() - pd.Timedelta(days=days)
        df = df[df["window_start"] >= cutoff]

        if df.empty:
            return []

        df["day"] = df["window_start"].dt.date
        daily = (
            df.groupby("day")
            .agg(
                mean_value=("mean_value", "mean"),
                min_value=("min_value", "min"),
                max_value=("max_value", "max"),
                total_observations=("num_observations", "sum"),
                total_anomalies=("num_anomalies", "sum"),
            )
            .reset_index()
        )
        daily["day"] = daily["day"].astype(str)
        return daily.to_dict(orient="records")
    except Exception:
        return []


def _stats_from_curated(sensor_type: str, days: int) -> list[dict]:
    """Build daily stats directly from the curated Parquet files."""
    sensor_path = os.path.join(CURATED_PATH, f"sensor_type={sensor_type}")
    if not os.path.isdir(sensor_path):
        return []

    try:
        df = pd.read_parquet(sensor_path)
        if df.empty:
            return []

        df["event_time"] = pd.to_datetime(df["event_time"])
        cutoff = pd.Timestamp.now() - pd.Timedelta(days=days)
        df = df[df["event_time"] >= cutoff]

        if df.empty:
            return []

        df["day"] = df["event_time"].dt.floor("D")
        daily = (
            df.groupby("day")
            .agg(
                mean_value=("value", "mean"),
                min_value=("value", "min"),
                max_value=("value", "max"),
                total_observations=("value", "count"),
                total_anomalies=("is_anomaly", lambda x: int(x.sum()) if x.dtype == bool else 0),
            )
            .reset_index()
        )
        daily["day"] = daily["day"].astype(str)
        for col in ["mean_value", "min_value", "max_value"]:
            daily[col] = daily[col].round(3)
        return daily.to_dict(orient="records")
    except Exception:
        return []


def get_recent_anomalies(sensor_type: str | None = None, limit: int = 20) -> list[dict]:
    """
    Return the most recent anomalies from the curated zone.
    If sensor_type is None, returns anomalies for all sensor types.
    """
    anomalies = []
    types_to_search = [sensor_type] if sensor_type else list(VALID_SENSOR_TYPES)

    for st in types_to_search:
        sensor_path = os.path.join(CURATED_PATH, f"sensor_type={st}")
        if not os.path.isdir(sensor_path):
            continue
        try:
            df = pd.read_parquet(sensor_path)
            if df.empty or "is_anomaly" not in df.columns:
                continue
            df_anom = df[df["is_anomaly"] == True].copy()
            if "event_time" in df_anom.columns:
                df_anom = df_anom.sort_values("event_time", ascending=False)
            df_anom["sensor_type"] = st
            for _, row in df_anom.iterrows():
                anomalies.append({
                    "sensor": st,
                    "value": float(row.get("value", float("nan"))),
                    "unit": row.get("unit", ""),
                    "event_time": str(row.get("event_time", "")),
                    "source": row.get("source", ""),
                })
        except Exception:
            continue

    anomalies.sort(key=lambda x: x.get("event_time", ""), reverse=True)
    return anomalies[:limit]


def get_health() -> dict:
    """Return health status of the data lake."""
    zones = {}
    for name, path in [("raw", "C:/tmp/datalake/raw"),
                       ("curated", CURATED_PATH),
                       ("consumption", CONSUMPTION_PATH)]:
        exists = os.path.isdir(path)
        zones[name] = {
            "available": exists,
            "path": path,
        }
    return {"status": "healthy", "zones": zones}
