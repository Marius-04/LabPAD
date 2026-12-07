#!/usr/bin/env bash
# Increment 4 failure scenarios on the running stack, each with: initial state, injection,
# observation (diagnose), recovery, final state.
# Usage: ./scripts/chaos.sh latency|broker-down|saturation
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
API=http://localhost:8000
step() { printf '\n### [%s] %s\n' "$(date -u +%H:%M:%S)" "$1"; }
psql() { docker compose exec -T postgres sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -tA -c \"$1\""; }
gw_faults() { curl -s -X PUT localhost:8002/admin/faults -H 'Content-Type: application/json' -d "$1"; echo; }
status() { docker compose exec -T "$1" python -c "import urllib.request,json;d=json.load(urllib.request.urlopen('http://localhost:8081/health/status'));print(json.dumps({k:d[k] for k in ('status','checks','backlog','saturated','avgProcessingMs','estimatedDrainS','processed')}))"; }
ready() { curl -s "$API/health/ready"; echo; }
orders() {  # orders <n> <prefix>
  for i in $(seq 1 "$1"); do
    curl -s -o /dev/null -w '%{http_code} ' -X POST "$API/v1/orders" -H 'Content-Type: application/json' \
      -H "Idempotency-Key: $2-$i" -H "X-Correlation-ID: $2-$i" \
      -d "{\"customerId\":\"chaos\",\"items\":[{\"sku\":\"SKU-$(printf %05d $((RANDOM % 5000 + 1)))\",\"quantity\":1}]}"
  done; echo
}
consistency() {  # every created order has exactly one reservation set and one remote delivery
  psql "SELECT 'orders=' || (SELECT count(*) FROM orders.orders WHERE correlation_id LIKE '$1-%')
     || ' inventory_processed=' || (SELECT count(*) FROM inventory.processed_messages WHERE correlation_id LIKE '$1-%')
     || ' notifications=' || (SELECT count(*) FROM notifications.sent s JOIN orders.orders o ON o.order_id=s.order_id WHERE o.correlation_id LIKE '$1-%')
     || ' gateway_deliveries=' || (SELECT count(*) FROM gateway.deliveries WHERE correlation_id LIKE '$1-%')"
}
need_gateway_faults() { GATEWAY_FAULTS_ENABLED=true docker compose up -d --wait notification-gateway >/dev/null 2>&1; }

case "${1:-}" in
latency)
  RUN="chaos-lat-$(date +%s)"
  need_gateway_faults
  step "Initial state"; status consumer-notifications
  step "Inject: notification gateway answers after 1200 ms (> client attempt timeout 800 ms)"
  gw_faults '{"latencyMs":1200}'
  orders 5 "$RUN"
  sleep 12
  step "Observe: diagnose (warnings point at the gateway call)"
  $PY scripts/diagnose.py --since 1m | sed -n '/Application health/,/== RabbitMQ/p;/Warnings/,$p' || true
  step "Observe: trace of one request"; $PY scripts/trace.py "$RUN-1" --since 5m | head -14 || true
  step "Recover: remove latency"; gw_faults '{}'
  sleep 15
  step "Final state"; status consumer-notifications; consistency "$RUN"
  ;;
broker-down)
  RUN="chaos-mq-$(date +%s)"
  step "Initial state"; ready; status consumer-inventory
  step "Inject: stop RabbitMQ"
  docker compose stop rabbitmq >/dev/null 2>&1; sleep 4
  trap 'docker compose start rabbitmq >/dev/null 2>&1' EXIT   # never leave the broker down
  step "Observe: API still accepts orders (outbox), readiness degraded, consumers not ready"
  orders 10 "$RUN"
  ready
  status consumer-inventory || true
  psql "SELECT 'outbox unpublished=' || count(*) FROM orders.outbox WHERE published_at IS NULL"
  sleep 16
  docker compose ps --format '{{.Name}} {{.Health}}' | grep consumer
  docker compose logs --no-log-prefix --since 30s order-service consumer-inventory 2>/dev/null \
    | grep -E 'message_publish_failed|consumer_connection_lost|broker_connection_lost' | head -4 | cut -c1-260 || true
  step "Recover: start RabbitMQ (consumers reconnect with backoff, outbox drains)"
  docker compose start rabbitmq >/dev/null 2>&1
  for _ in $(seq 1 60); do
    U=$(psql "SELECT count(*) FROM orders.outbox WHERE published_at IS NULL")
    H=$(docker compose ps --format '{{.Health}}' consumer-inventory consumer-notifications | sort -u)
    [ "$U" = "0" ] && [ "$H" = "healthy" ] && break; sleep 2
  done
  sleep 5
  step "Final state"; ready; status consumer-inventory; consistency "$RUN"
  ;;
saturation)
  RUN="chaos-sat-$(date +%s)"
  need_gateway_faults
  step "Initial state"; status consumer-notifications; status consumer-inventory
  step "Inject: gateway 150 ms per call + burst of orders -> notifications worker saturates"
  gw_faults '{"latencyMs":150}'
  $PY scripts/loadtest.py --label "$RUN" --duration 4 --concurrency 8 | $PY -c \
    'import json,sys; r=json.load(sys.stdin); o=r["operations"]["POST /v1/orders"]; print("orders sent:", o["requests"], "p99 ms:", o["p99"])'
  sleep 7
  step "Observe: notifications backlog / saturation, inventory unaffected (separate queue)"
  status consumer-notifications; status consumer-inventory
  docker compose logs --no-log-prefix --since 30s consumer-notifications | grep consumer_saturated | head -1 || true
  step "Recover: remove the latency; backlog drains"
  gw_faults '{}'
  for _ in $(seq 1 60); do
    B=$(status consumer-notifications | $PY -c 'import json,sys; print(json.load(sys.stdin)["backlog"])')
    [ "$B" = "0" ] && break; sleep 2
  done
  sleep 6
  step "Final state"; status consumer-notifications
  docker compose logs --no-log-prefix --since 3m consumer-notifications | grep consumer_saturation_cleared | head -1 || true
  psql "SELECT 'duplicate remote deliveries=' || count(*) FROM (SELECT idempotency_key FROM gateway.deliveries GROUP BY 1 HAVING count(*)>1) d"
  ;;
*) echo "usage: $0 latency|broker-down|saturation"; exit 2;;
esac
