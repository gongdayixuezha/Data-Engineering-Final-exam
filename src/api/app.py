"""
app.py — Flask REST API
Part 5 of the XICS404 final exam.

Exposes the data platform through a REST interface:
  GET  /api/v1/health
  GET  /api/v1/sensors
  GET  /api/v1/sensors/<type>/latest
  GET  /api/v1/sensors/<type>/stats?days=N
  GET  /api/v1/anomalies?sensor=<type>&limit=N
  POST /api/v1/readings

Usage:
    python src/api/app.py
"""

import time
import sys
import os

# Ensure src/ is on the path so we can import from api/
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from flask import Flask, request, jsonify

# Import our helper modules — use relative-style for the package
# (When run as a script, we need the parent on sys.path)
try:
    from api.kafka_utils import (
        VALID_SENSOR_TYPES,
        get_latest_reading,
        publish_reading,
    )
    from api.lake_utils import (
        get_daily_stats,
        get_recent_anomalies,
        get_health,
    )
except ImportError:
    # Fallback: run as `python app.py` from inside src/api/
    from lake_utils import (
        get_daily_stats,
        get_recent_anomalies,
        get_health,
    )
    from kafka_utils import (
        VALID_SENSOR_TYPES,
        get_latest_reading,
        publish_reading,
    )

app = Flask(__name__)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _json_response(data, status=200):
    """Build a consistent JSON envelope."""
    return jsonify({"status": "success" if status < 400 else "error", "data": data}), status


def _error_response(message: str, status: int,
                    details: dict | None = None):
    """Build a consistent JSON error envelope."""
    body = {"status": "error", "message": message}
    if details:
        body["details"] = details
    return jsonify(body), status


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.route("/api/v1/health", methods=["GET"])
def health():
    """Health check — returns platform status."""
    health_data = get_health()
    return _json_response(health_data, 200)


@app.route("/api/v1/sensors", methods=["GET"])
def list_sensors():
    """List available sensor types."""
    return _json_response({
        "sensor_types": sorted(list(VALID_SENSOR_TYPES)),
        "count": len(VALID_SENSOR_TYPES),
    }, 200)


@app.route("/api/v1/sensors/<sensor_type>/latest", methods=["GET"])
def latest_reading(sensor_type: str):
    """Get the latest Kafka reading for a given sensor type."""
    # Input validation — must be a known sensor type
    if sensor_type not in VALID_SENSOR_TYPES:
        return _error_response(
            f"Invalid sensor type: '{sensor_type}'. "
            f"Must be one of {sorted(VALID_SENSOR_TYPES)}.",
            400,
        )

    reading = get_latest_reading(sensor_type)
    if reading is None:
        return _error_response(
            f"No reading found for sensor type '{sensor_type}'.",
            404,
        )

    return _json_response({"reading": reading}, 200)


@app.route("/api/v1/sensors/<sensor_type>/stats", methods=["GET"])
def sensor_stats(sensor_type: str):
    """Get daily statistics for a sensor type over the last N days."""
    # Input validation — sensor type
    if sensor_type not in VALID_SENSOR_TYPES:
        return _error_response(
            f"Invalid sensor type: '{sensor_type}'. "
            f"Must be one of {sorted(VALID_SENSOR_TYPES)}.",
            400,
        )

    # Input validation — days parameter
    days_str = request.args.get("days", "7")
    try:
        days = int(days_str)
    except (ValueError, TypeError):
        return _error_response(
            f"Parameter 'days' must be an integer, got '{days_str}'.",
            400,
        )

    if days < 1 or days > 90:
        return _error_response(
            f"Parameter 'days' must be between 1 and 90, got {days}.",
            400,
        )

    stats = get_daily_stats(sensor_type, days=days)
    if not stats:
        return _error_response(
            f"No statistics available for sensor type '{sensor_type}' "
            f"in the last {days} days.",
            404,
        )

    return _json_response({
        "sensor_type": sensor_type,
        "days": days,
        "daily_stats": stats,
    }, 200)


@app.route("/api/v1/anomalies", methods=["GET"])
def list_anomalies():
    """List recent anomalies, optionally filtered by sensor type."""
    sensor_type = request.args.get("sensor")
    limit_str = request.args.get("limit", "20")

    # Validate sensor type if provided
    if sensor_type and sensor_type not in VALID_SENSOR_TYPES:
        return _error_response(
            f"Invalid sensor type: '{sensor_type}'. "
            f"Must be one of {sorted(VALID_SENSOR_TYPES)}.",
            400,
        )

    # Validate limit
    try:
        limit = int(limit_str)
    except (ValueError, TypeError):
        return _error_response(
            f"Parameter 'limit' must be an integer, got '{limit_str}'.",
            400,
        )
    if limit < 1 or limit > 100:
        return _error_response(
            f"Parameter 'limit' must be between 1 and 100, got {limit}.",
            400,
        )

    anomalies = get_recent_anomalies(sensor_type=sensor_type, limit=limit)
    return _json_response({
        "anomalies": anomalies,
        "count": len(anomalies),
        "sensor_filter": sensor_type,
    }, 200)


@app.route("/api/v1/readings", methods=["POST"])
def post_reading():
    """Publish a new sensor reading to Kafka."""
    body = request.get_json(silent=True)
    if body is None:
        return _error_response(
            "Request body must be valid JSON.",
            400,
        )

    # Validate required fields
    sensor = body.get("sensor", "")
    value = body.get("value")
    unit = body.get("unit", "")

    errors = []
    if sensor not in VALID_SENSOR_TYPES:
        errors.append(
            f"sensor must be one of {sorted(VALID_SENSOR_TYPES)}, got '{sensor}'."
        )

    if value is None or not isinstance(value, (int, float)):
        errors.append("'value' is required and must be a number.")
    else:
        # Semantic validation
        if sensor == "temperature" and not (-50.0 <= value <= 80.0):
            errors.append("temperature value physically implausible.")
        elif sensor == "humidity" and not (0.0 <= value <= 100.0):
            errors.append("humidity value physically implausible.")
        elif sensor == "pressure" and not (500.0 <= value <= 1100.0):
            errors.append("pressure value physically implausible.")

    if not unit or not isinstance(unit, str):
        errors.append("'unit' is required and must be a string.")

    if errors:
        # 422 for semantically invalid (well-formed JSON but bad values)
        # 400 for missing required fields
        has_missing = any("required" in e.lower() for e in errors)
        status_code = 400 if has_missing else 422
        return _error_response(
            "Validation failed.",
            status_code,
            details={"errors": errors},
        )

    # Build complete message
    msg = {
        "sensor": sensor,
        "value": float(value),
        "unit": unit,
        "timestamp": int(time.time() * 1000),
        "source": body.get("source", "api-client"),
        "anomaly": False,
    }

    success = publish_reading(msg)
    if not success:
        return _error_response(
            "Failed to publish reading to Kafka.",
            500,
        )

    return _json_response({"published": msg}, 201)


# ---------------------------------------------------------------------------
# Global error handlers
# ---------------------------------------------------------------------------

@app.errorhandler(404)
def not_found(error):
    return _error_response("The requested URL was not found on this server.", 404)


@app.errorhandler(405)
def method_not_allowed(error):
    return _error_response("The HTTP method is not allowed for this URL.", 405)


@app.errorhandler(500)
def internal_error(error):
    app.logger.error(f"Internal server error: {error}")
    return _error_response("An internal server error occurred.", 500)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    app.logger.setLevel("INFO")
    app.run(host="0.0.0.0", port=5000, debug=False)
