#!/bin/bash
# test_curl_commands.sh — API test suite for XICS404 final exam
# Run this after starting the API: python src/api/app.py
#
# Usage:
#   chmod +x tests/test_curl_commands.sh
#   ./tests/test_curl_commands.sh

BASE_URL="http://localhost:5000"

echo "============================================"
echo " XICS404 REST API — Curl Test Suite"
echo "============================================"

# ------------------------------------------------------------------
# Test 1: Health check
# ------------------------------------------------------------------
echo ""
echo "--- Test 1: GET /api/v1/health ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/health" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/health"

# ------------------------------------------------------------------
# Test 2: List sensor types
# ------------------------------------------------------------------
echo ""
echo "--- Test 2: GET /api/v1/sensors ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/sensors" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/sensors"

# ------------------------------------------------------------------
# Test 3: Latest reading for temperature (200/404)
# ------------------------------------------------------------------
echo ""
echo "--- Test 3: GET /api/v1/sensors/temperature/latest ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/sensors/temperature/latest" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/sensors/temperature/latest"

# ------------------------------------------------------------------
# Test 4: Stats for temperature, last 3 days (200)
# ------------------------------------------------------------------
echo ""
echo "--- Test 4: GET /api/v1/sensors/temperature/stats?days=3 ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/sensors/temperature/stats?days=3" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/sensors/temperature/stats?days=3"

# ------------------------------------------------------------------
# Test 4b: Stats with invalid days (400)
# ------------------------------------------------------------------
echo ""
echo "--- Test 4b: GET /api/v1/sensors/temperature/stats?days=200 (expect 400) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/sensors/temperature/stats?days=200" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/sensors/temperature/stats?days=200"

# ------------------------------------------------------------------
# Test 4c: Stats with non-numeric days (400)
# ------------------------------------------------------------------
echo ""
echo "--- Test 4c: GET /api/v1/sensors/temperature/stats?days=abc (expect 400) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/sensors/temperature/stats?days=abc" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/sensors/temperature/stats?days=abc"

# ------------------------------------------------------------------
# Test 5: List anomalies (200)
# ------------------------------------------------------------------
echo ""
echo "--- Test 5: GET /api/v1/anomalies?limit=5 ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/anomalies?limit=5" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/anomalies?limit=5"

# ------------------------------------------------------------------
# Test 5b: Anomalies by sensor type (200)
# ------------------------------------------------------------------
echo ""
echo "--- Test 5b: GET /api/v1/anomalies?sensor=temperature&limit=3 ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/anomalies?sensor=temperature&limit=3" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/anomalies?sensor=temperature&limit=3"

# ------------------------------------------------------------------
# Test 5c: Invalid sensor type (400)
# ------------------------------------------------------------------
echo ""
echo "--- Test 5c: GET /api/v1/anomalies?sensor=co2&limit=5 (expect 400) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/anomalies?sensor=co2&limit=5" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/anomalies?sensor=co2&limit=5"

# ------------------------------------------------------------------
# Test 6: POST a reading (201)
# ------------------------------------------------------------------
echo ""
echo "--- Test 6: POST /api/v1/readings (valid reading) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" \
  -X POST "$BASE_URL/api/v1/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":22.5,"unit":"C","source":"test-script"}' \
  | python3 -m json.tool 2>/dev/null || curl -s -X POST "$BASE_URL/api/v1/readings" -H "Content-Type: application/json" -d '{"sensor":"temperature","value":22.5,"unit":"C","source":"test-script"}'

# ------------------------------------------------------------------
# Test 6b: POST invalid sensor (400)
# ------------------------------------------------------------------
echo ""
echo "--- Test 6b: POST /api/v1/readings (invalid sensor, expect 400) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" \
  -X POST "$BASE_URL/api/v1/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"light","value":500,"unit":"lux"}' \
  | python3 -m json.tool 2>/dev/null || curl -s -X POST "$BASE_URL/api/v1/readings" -H "Content-Type: application/json" -d '{"sensor":"light","value":500,"unit":"lux"}'

# ------------------------------------------------------------------
# Test 6c: POST implausible value (422)
# ------------------------------------------------------------------
echo ""
echo "--- Test 6c: POST /api/v1/readings (implausible value, expect 422) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" \
  -X POST "$BASE_URL/api/v1/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":999.0,"unit":"C"}' \
  | python3 -m json.tool 2>/dev/null || curl -s -X POST "$BASE_URL/api/v1/readings" -H "Content-Type: application/json" -d '{"sensor":"temperature","value":999.0,"unit":"C"}'

# ------------------------------------------------------------------
# Test 6d: POST missing fields (400)
# ------------------------------------------------------------------
echo ""
echo "--- Test 6d: POST /api/v1/readings (missing fields, expect 400) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" \
  -X POST "$BASE_URL/api/v1/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature"}' \
  | python3 -m json.tool 2>/dev/null || curl -s -X POST "$BASE_URL/api/v1/readings" -H "Content-Type: application/json" -d '{"sensor":"temperature"}'

# ------------------------------------------------------------------
# Test 7: 404 for unknown URL
# ------------------------------------------------------------------
echo ""
echo "--- Test 7: GET /api/v1/unknown (expect 404) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" "$BASE_URL/api/v1/unknown" | python3 -m json.tool 2>/dev/null || curl -s "$BASE_URL/api/v1/unknown"

# ------------------------------------------------------------------
# Test 8: 405 for wrong method
# ------------------------------------------------------------------
echo ""
echo "--- Test 8: POST /api/v1/health (expect 405) ---"
curl -s -w "\nHTTP_STATUS: %{http_code}\n" -X POST "$BASE_URL/api/v1/health" | python3 -m json.tool 2>/dev/null || curl -s -X POST "$BASE_URL/api/v1/health"

echo ""
echo "============================================"
echo " Test suite completed"
echo "============================================"
