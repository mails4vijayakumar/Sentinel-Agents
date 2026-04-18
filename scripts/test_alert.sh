#!/bin/bash
# scripts/test_alert.sh — Fire a test Dynatrace webhook
# Usage: ./scripts/test_alert.sh [payment-service|prod-server-03|postgres-primary]

set -e

ENTITY=${1:-payment-service}
AGENT1_URL=${AGENT1_URL:-http://localhost:8001}
SECRET=${DYNATRACE_WEBHOOK_SECRET:-changeme-dt-webhook-secret}

declare -A PAYLOADS

PAYLOADS[payment-service]='{
  "problemId": "PROB-TEST-'$(date +%s)'",
  "state": "OPEN",
  "severity": "ERROR",
  "impactLevel": "APPLICATION",
  "eventType": "FAILURE_RATE_INCREASED",
  "displayName": "Failure rate increased on payment-service",
  "url": "https://acme.live.dynatrace.com/problems/PROB-TEST",
  "affectedEntities": [{"entityId": "SERVICE-abc123", "name": "payment-service"}],
  "tags": [{"key": "team", "value": "backend"}]
}'

PAYLOADS[prod-server-03]='{
  "problemId": "PROB-TEST-'$(date +%s)'",
  "state": "OPEN",
  "severity": "AVAILABILITY",
  "impactLevel": "INFRASTRUCTURE",
  "eventType": "HOST_UNAVAILABILITY",
  "displayName": "Host unavailability on prod-server-03",
  "url": "https://acme.live.dynatrace.com/problems/PROB-TEST",
  "affectedEntities": [{"entityId": "HOST-xyz789", "name": "prod-server-03"}],
  "tags": []
}'

PAYLOADS[postgres-primary]='{
  "problemId": "PROB-TEST-'$(date +%s)'",
  "state": "OPEN",
  "severity": "ERROR",
  "impactLevel": "SERVICES",
  "eventType": "DATABASE_CONNECTION_FAILURE",
  "displayName": "DB connection failure on postgres-primary",
  "url": "https://acme.live.dynatrace.com/problems/PROB-TEST",
  "affectedEntities": [{"entityId": "HOST-pg001", "name": "postgres-primary"}],
  "tags": []
}'

PAYLOAD=${PAYLOADS[$ENTITY]}

if [ -z "$PAYLOAD" ]; then
  echo "Unknown entity: $ENTITY"
  echo "Valid options: payment-service, prod-server-03, postgres-primary"
  exit 1
fi

echo "→ Sending test alert for: $ENTITY"
echo "→ Target: $AGENT1_URL/webhook/dynatrace"
echo ""

RESPONSE=$(curl -s -w "\n%{http_code}" \
  -X POST "$AGENT1_URL/webhook/dynatrace" \
  -H "Content-Type: application/json" \
  -H "X-Dynatrace-Token: $SECRET" \
  -d "$PAYLOAD")

HTTP_CODE=$(echo "$RESPONSE" | tail -1)
BODY=$(echo "$RESPONSE" | head -n -1)

echo "Response ($HTTP_CODE):"
echo "$BODY" | python3 -m json.tool 2>/dev/null || echo "$BODY"

if [ "$HTTP_CODE" = "200" ]; then
  RUN_ID=$(echo "$BODY" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('pipeline_run_id',''))" 2>/dev/null)
  if [ -n "$RUN_ID" ]; then
    echo ""
    echo "✓ Pipeline started — run ID: $RUN_ID"
    echo "  Dashboard: http://localhost:3000"
    echo "  API:       http://localhost:3000/api/runs/$RUN_ID"
  fi
fi
