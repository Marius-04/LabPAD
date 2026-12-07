#!/usr/bin/env bash
# End-to-end verification of a running stack (used by `make verify` and by CI).
# Exit code 0 = the nominal flow works through every component.
set -euo pipefail
cd "$(dirname "$0")/.."
API=${API:-http://localhost:8000}
PY=${PY:-python3}
fail() { echo "SMOKE FAIL: $*"; exit 1; }
psql() { docker compose exec -T postgres sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -tA -c \"$1\""; }

echo "1/5 every container healthy"
UNHEALTHY=$(docker compose ps --format '{{.Name}} {{.Health}}' | awk '$2 != "healthy" {print $1}')
[ -z "$UNHEALTHY" ] || fail "not healthy: $UNHEALTHY"

echo "2/5 API readiness through nginx"
curl -sf "$API/health/ready" >/dev/null || fail "order-service not ready"

echo "3/5 create order"
CORR="smoke-$(date +%s)-$RANDOM"
RESP=$(curl -sf -X POST "$API/v1/orders" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $CORR" -H "X-Correlation-ID: $CORR" \
  -d '{"customerId":"smoke","items":[{"sku":"SKU-TEA","quantity":2}]}') || fail "POST /v1/orders"
ORDER_ID=$(echo "$RESP" | $PY -c 'import json,sys; print(json.load(sys.stdin)["orderId"])')
curl -sf "$API/v1/orders/$ORDER_ID" | grep -q '"status":"CREATED"' || fail "GET order"

echo "4/5 asynchronous effects (inventory + notification via gateway)"
for _ in $(seq 1 30); do
  R=$(psql "SELECT count(*) FROM inventory.reservations WHERE order_id='$ORDER_ID'")
  N=$(psql "SELECT count(*) FROM notifications.sent WHERE order_id='$ORDER_ID' AND gateway_delivery_id IS NOT NULL")
  [ "$R" = "1" ] && [ "$N" = "1" ] && break
  sleep 1
done
[ "$R" = "1" ] || fail "reservation missing ($R)"
[ "$N" = "1" ] || fail "notification missing ($N)"

echo "5/5 one correlationId across components"
$PY scripts/trace.py "$CORR" --since 5m | head -1
COMPONENTS=$($PY scripts/trace.py "$CORR" --since 5m | head -1 | sed -E 's/.* across ([0-9]+) components.*/\1/')
[ "$COMPONENTS" -ge 5 ] || fail "correlationId seen in only $COMPONENTS components"

echo "SMOKE OK (order $ORDER_ID, correlationId $CORR)"
