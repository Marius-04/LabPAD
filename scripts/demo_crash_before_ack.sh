#!/usr/bin/env bash
# Reproduces the critical scenario of increment 1 on the full docker compose stack:
# the inventory consumer commits its effect and dies before ACK.
# Usage: ./scripts/demo_crash_before_ack.sh   (requires .env, see .env.example)
set -euo pipefail
cd "$(dirname "$0")/.."

psql() { docker compose exec -T postgres psql -U "${POSTGRES_USER:-pad}" -d "${POSTGRES_DB:-pad}" -tA -c "$1"; }
step() { printf '\n=== %s ===\n' "$1"; }

step "1. Initial state: stack up, inventory consumer armed with FAIL_POINT=crash_after_commit_before_ack"
INVENTORY_FAIL_POINT=crash_after_commit_before_ack docker compose up -d --build --wait \
  postgres rabbitmq order-service consumer-inventory consumer-notifications
sleep 2
psql "SELECT 'reservations=' || count(*) FROM inventory.reservations"
RESTARTS_BEFORE=$(docker inspect -f '{{.RestartCount}}' "$(docker compose ps -q consumer-inventory)")

step "2. Inject: create one order (2 line items)"
CORR="demo-crash-$(date +%s)"
RESP=$(curl -s -X POST localhost:8000/v1/orders \
  -H 'Content-Type: application/json' -H "Idempotency-Key: demo-$CORR" -H "X-Correlation-ID: $CORR" \
  -d '{"customerId":"customer-42","items":[{"sku":"SKU-RED-MUG","quantity":2},{"sku":"SKU-TEA","quantity":1}]}')
echo "$RESP"
ORDER_ID=$(echo "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["orderId"])')

step "3. Observe: consumer crashed after COMMIT; docker restarts it; broker redelivers"
for _ in $(seq 1 30); do
  RESTARTS=$(docker inspect -f '{{.RestartCount}}' "$(docker compose ps -q consumer-inventory)")
  [ "$RESTARTS" -gt "$RESTARTS_BEFORE" ] && break; sleep 1
done
sleep 3
echo "container restarts: $RESTARTS_BEFORE -> $RESTARTS"
docker compose logs --no-log-prefix consumer-inventory | grep "$CORR" || true

step "4. Final state"
psql "SELECT 'reservations for order=' || count(*) FROM inventory.reservations WHERE order_id='$ORDER_ID'"
psql "SELECT 'processed_messages=' || count(*) || ' outcome=' || string_agg(outcome, ',') FROM inventory.processed_messages WHERE correlation_id='$CORR'"
psql "SELECT 'notifications sent=' || count(*) FROM notifications.sent WHERE order_id='$ORDER_ID'"
curl -s "localhost:8000/v1/orders/$ORDER_ID"; echo

step "5. Disarm fault injection"
docker compose up -d consumer-inventory
