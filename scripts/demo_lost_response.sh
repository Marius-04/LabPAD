#!/usr/bin/env bash
# Increment 2 critical scenario on the full docker compose stack:
# the gateway performs the remote operation, but its response is lost (arrives after the caller's timeout).
# Usage: ./scripts/demo_lost_response.sh   (requires .env)
set -euo pipefail
cd "$(dirname "$0")/.."

psql() { docker compose exec -T postgres sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -tA -c \"$1\""; }
step() { printf '\n=== %s ===\n' "$1"; }

step "1. Initial state: full stack, gateway with fault injection enabled"
GATEWAY_FAULTS_ENABLED=true docker compose up -d --build --wait --wait-timeout 180
sleep 2

step "2. Inject: next gateway response is held 2500 ms after COMMIT (client attempt timeout 800 ms)"
curl -s -X PUT localhost:8002/admin/faults -H 'Content-Type: application/json' \
  -d '{"loseNextResponses":1,"loseResponseDelayMs":2500}'; echo

CORR="demo-lost-$(date +%s)"
RESP=$(curl -s -X POST localhost:8000/v1/orders \
  -H 'Content-Type: application/json' -H "Idempotency-Key: demo-$CORR" -H "X-Correlation-ID: $CORR" \
  -d '{"customerId":"customer-42","items":[{"sku":"SKU-RED-MUG","quantity":1}]}')
echo "$RESP"
ORDER_ID=$(echo "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["orderId"])')
sleep 5

step "3. Observe: client log (timeout -> retry with same key -> replay)"
docker compose logs --no-log-prefix consumer-notifications | grep "$CORR" | grep -E 'gateway_call|message_processed' || true
step "   gateway log (effect committed, response delayed, replay served)"
docker compose logs --no-log-prefix notification-gateway | grep "$CORR" | grep -v http_request || true

step "4. Final state"
psql "SELECT 'gateway deliveries for order=' || count(*) FROM gateway.deliveries WHERE order_id='$ORDER_ID'"
psql "SELECT 'local notifications=' || count(*) || ' replayed=' || bool_and(gateway_replayed) FROM notifications.sent WHERE order_id='$ORDER_ID'"
psql "SELECT 'same delivery id locally and remotely=' || (s.gateway_delivery_id = d.delivery_id) FROM notifications.sent s JOIN gateway.deliveries d ON d.order_id = s.order_id::text WHERE s.order_id='$ORDER_ID'"

step "5. Reset faults"
curl -s -X PUT localhost:8002/admin/faults -H 'Content-Type: application/json' -d '{}'; echo
