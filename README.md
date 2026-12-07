# PAD — sistem distribuit rezilient de procesare a comenzilor

Proiect longitudinal, Programarea aplicațiilor distribuite. Același sistem este extins în 4 incremente.

| Increment | Tag | Stare |
|---|---|---|
| 1. Comunicare fiabilă și mesagerie | `lab1-v1.0` | implementat |
| 2. RPC, contracte și integrare | `lab2-v1.0` | implementat |
| 3. Cache, încărcare și reziliență | `lab3-v1.0` | implementat |
| 4. Livrare cloud-native și diagnostic | `lab4-v1.0` | — |

**Stack:** Python 3.13, FastAPI, PostgreSQL 17, RabbitMQ 4 (cozi quorum), Redis 7, nginx, aio-pika, psycopg 3, httpx, pytest, Docker Compose.

## Structură
```
contracts/            contractele (OpenAPI HTTP, JSON Schema pentru mesaje, exemple)
src/pad/common/       config, logs JSON, envelope, topologie broker, politică retry
src/pad/order_service API + outbox relay
src/pad/consumers/    runtime consumator idempotent + consumer A (inventory) și B (notifications) + client HTTP gateway
src/pad/gateway/      Notification Gateway — serviciu extern simulat (lab 2)
src/pad/catalog/      Catalog Service — prețuri, 2 replici (lab 3)
deploy/nginx/         reverse proxy / API gateway (lab 3)
tests/unit|contract|integration
docs/lab1/            diagramă, ADR, dovada scenariului de eșec, garanții și limite
scripts/              demo reproductibil pentru scenariul critic
```

## Pornire
Cerințe: Docker (cu Compose), Python ≥ 3.12, `make`.

```bash
make setup          # venv + dependențe; creează .env din .env.example
make up             # postgres, rabbitmq, order-service, consumer-inventory, consumer-notifications
```

API pe `http://localhost:8000` (prin nginx), RabbitMQ management pe `http://localhost:15672` (credențialele din `.env`).

```bash
curl -s -X POST localhost:8000/v1/orders \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: my-request-0001' -H 'X-Correlation-ID: demo-1' \
  -d '{"customerId":"c-42","items":[{"sku":"SKU-RED-MUG","quantity":2}]}'
curl -s localhost:8000/v1/orders/<orderId>
curl -s -X POST localhost:8000/v1/orders/<orderId>/cancel
curl -s localhost:8000/health/ready
make logs           # loguri JSON, filtrabile după correlationId
```

## Teste
```bash
make test-unit          # unit + contract, fără infrastructură
make test-integration   # pornește postgres+rabbitmq, oprește containerele aplicației, rulează integrare + scenarii de eșec
make demo-crash         # scenariul critic pe stack-ul complet din Docker
```
Testele de integrare pornesc serviciile ca procese reale (crash-ul este un `os._exit` real) și se
sar automat dacă PostgreSQL/RabbitMQ nu sunt accesibile.

Notă macOS: dacă proiectul stă într-un folder sincronizat iCloud (ex. Desktop), Python 3.13 ignoră
fișierul `.pth` al instalării editabile (marcat „hidden”); Makefile-ul și pytest setează `PYTHONPATH=src`.

## Documentație increment 1
- [Diagramă componente + secvență](docs/lab1/diagram.md)
- [ADR-0001 Outbox tranzacțional + consumator idempotent](docs/lab1/adr/0001-idempotent-consumer-and-transactional-outbox.md)
- [Dovada scenariului de eșec](docs/lab1/failure-scenario.md) · [log capturat](docs/lab1/evidence/crash-before-ack.log)
- [Garanții și limite](docs/lab1/guarantees.md)
- [Contracte și reguli de compatibilitate](contracts/README.md)

## Documentație increment 2
- [Diagramă + secvențe (răspuns pierdut, deadline)](docs/lab2/diagram.md)
- [ADR-0002 Deadline, idempotency key, versiuni paralele](docs/lab2/adr/0002-remote-call-deadline-and-idempotency-key.md)
- [Dovada scenariului de eșec](docs/lab2/failure-scenario.md) · [log capturat](docs/lab2/evidence/lost-response.log)
- [Garanții și limite](docs/lab2/guarantees.md)
- Contract: [notification-gateway.yaml](contracts/http/notification-gateway.yaml)

Demo: `make demo-lost-response`. Gateway-ul ascultă pe `http://localhost:8002`.

## Documentație increment 3
- [Diagrame: componente, decizia de preț, circuit breaker](docs/lab3/diagram.md)
- [ADR-0003 Cache cu stale, breaker, bulkhead, deadline](docs/lab3/adr/0003-cache-breaker-bulkhead-for-catalog.md)
- [Dovada scenariului de eșec + p50/p95/p99](docs/lab3/failure-scenario.md) · [raport](docs/lab3/evidence/latency-report.md)
- [Garanții și limite](docs/lab3/guarantees.md)

Demo: `make demo-slow-backend` (~2 min). SKU-uri disponibile: `SKU-RED-MUG`, `SKU-TEA`, `SKU-COFFEE`, `SKU-PLATE`, `SKU-00001`…`SKU-05000`.

## Configurare
Toate valorile vin din variabile de mediu — vezi [.env.example](.env.example). `.env` nu este versionat.
Variabilele `INVENTORY_FAIL_POINT` / `NOTIFICATIONS_FAIL_POINT` (`crash_after_commit_before_ack`,
`transient_always`) sunt exclusiv pentru injectarea controlată a eșecurilor.
