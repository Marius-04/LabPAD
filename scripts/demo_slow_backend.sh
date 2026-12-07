#!/usr/bin/env bash
# Increment 3 critical scenario: the catalog backend becomes slow / unavailable under load.
# Runs the same load in 4 phases through nginx and writes p50/p95/p99 to docs/lab3/evidence/.
# Usage: ./scripts/demo_slow_backend.sh [duration_s] [concurrency]
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION=${1:-20}
CONC=${2:-40}
OUT=docs/lab3/evidence/loadtest.jsonl
REPORT=docs/lab3/evidence/latency-report.md
PY=${PY:-.venv/bin/python}
: > "$OUT"

faults() { curl -s -X PUT localhost:8080/catalog/admin/faults -H 'Content-Type: application/json' -d "$1" >/dev/null; }
mode() {  # recreate order-service replicas with RESILIENCE_MODE=$1; nginx re-resolves replica IPs on restart
  RESILIENCE_MODE=$1 CATALOG_FAULTS_ENABLED=true docker compose up -d --wait order-service >/dev/null 2>&1
  docker compose restart nginx >/dev/null 2>&1; sleep 3
}
phase() { echo ">>> $1"; $PY scripts/loadtest.py --label "$1" --duration "$DURATION" --concurrency "$CONC" --out "$OUT" >/dev/null; }

echo "Starting full stack (catalog fault injection enabled)"
CATALOG_FAULTS_ENABLED=true docker compose up -d --build --wait >/dev/null 2>&1
docker compose exec -T redis redis-cli FLUSHALL >/dev/null

mode on;  faults '{}';                     phase "1-baseline (resilience on, catalog healthy)"
mode off; faults '{"latencyMs":1500}';     phase "2-catalog slow 1.5s, resilience OFF"
mode on;  faults '{"latencyMs":1500}';     phase "3-catalog slow 1.5s, resilience ON"
          faults '{"unavailable":true}';   phase "4-catalog down, resilience ON"
faults '{}'; sleep 6;                      phase "5-recovered (resilience on)"

{
  echo "# Lab 3 — latență sub încărcare (POST /v1/orders prin nginx)"
  echo
  echo "Generat de \`scripts/demo_slow_backend.sh\` la $(date -u +%Y-%m-%dT%H:%M:%SZ): ${CONC} utilizatori concurenți, ${DURATION}s per fază,"
  echo "80% POST (1 SKU aleator din 5000), 20% GET. Catalog: 2 replici × 8 workeri. Order Service: 2 replici. Latențe în ms."
  echo
  echo "| Fază | Cereri | RPS | p50 | p95 | p99 | max | Succes | Status |"
  echo "|---|---|---|---|---|---|---|---|---|"
  $PY -c "
import json,sys; sys.path.insert(0,'scripts')
from loadtest import markdown_row
for line in open('$OUT'): print(markdown_row(json.loads(line)))
"
  echo
  echo "## GET /v1/orders/{id} (cache Redis, independent de catalog)"
  echo
  echo "| Fază | Cereri | RPS | p50 | p95 | p99 | max | Succes | Status |"
  echo "|---|---|---|---|---|---|---|---|---|"
  $PY -c "
import json,sys; sys.path.insert(0,'scripts')
from loadtest import markdown_row
for line in open('$OUT'): print(markdown_row(json.loads(line), 'GET /v1/orders/{id}'))
"
  echo
  echo "## Sursa prețului pentru comenzile acceptate"
  echo
  $PY -c "
import json
for line in open('$OUT'):
    r = json.loads(line); print(f\"- {r['label']}: {r['priceSource']}\")
"
} > "$REPORT"
cat "$REPORT"
