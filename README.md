# PAD — sistem distribuit rezilient de procesare a comenzilor

Proiect longitudinal, Programarea aplicațiilor distribuite. Același sistem este extins în 4 incremente;
fiecare increment este marcat printr-un tag git.

| Increment | Tag | Problema rezolvată | Documentație |
|---|---|---|---|
| 1. Comunicare fiabilă și mesagerie | `lab1-v1.0` | crash după efect, înainte de ACK | [docs/lab1](docs/lab1/) |
| 2. RPC, contracte și integrare | `lab2-v1.0` | răspuns pierdut după operația la distanță | [docs/lab2](docs/lab2/) |
| 3. Cache, încărcare și reziliență | `lab3-v1.0` | backend lent sau căzut sub încărcare (p50/p95/p99) | [docs/lab3](docs/lab3/) |
| 4. Livrare cloud-native și diagnostic | `lab4-v1.0` | latență, broker căzut, worker saturat | [docs/lab4](docs/lab4/) |

**Stack:** Python 3.13, FastAPI, PostgreSQL 17, RabbitMQ 4 (cozi quorum), Redis 7, nginx, aio-pika, psycopg 3,
httpx, pytest, Docker Compose, GitHub Actions.

## Arhitectura

```
Client ──► nginx :8000 ──► Order Service ×2 ──► PostgreSQL (orders + outbox)
                │              │   │
                │              │   └─ cache Redis (comenzi, prețuri) ── catalog prin nginx :8080 ──► Catalog ×2
                │              └─ outbox relay ──► RabbitMQ (orders.events)
                │                                     ├──► consumer-inventory      (rezervări)
                │                                     └──► consumer-notifications ──HTTP──► Notification Gateway
```
Diagrame detaliate: [lab1](docs/lab1/diagram.md) · [lab2](docs/lab2/diagram.md) · [lab3](docs/lab3/diagram.md) · [lab4](docs/lab4/diagram.md)

**Site (deploy pe GitHub Pages):** https://marius-04.github.io/LabPAD/ — vezi [docs/lab4/deploy.md](docs/lab4/deploy.md).

## Pornire rapidă
Cerințe: Docker Desktop, Python ≥ 3.12, `make`.

```bash
make setup     # venv + dependențe, .env din .env.example, secrete aleatoare în ./secrets
make up        # build + pornire; așteaptă ca toate cele 11 containere să fie healthy
make verify    # smoke test end-to-end
make down      # oprire (datele rămân); make clean-data șterge și volumele
```
Procedura completă (verificare, diagnostic, oprire, rotirea secretelor): **[docs/lab4/runbook.md](docs/lab4/runbook.md)**.

```bash
curl -s -X POST localhost:8000/v1/orders \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: my-request-0001' -H 'X-Correlation-ID: demo-1' \
  -d '{"customerId":"c-42","items":[{"sku":"SKU-RED-MUG","quantity":2}]}'
curl -s localhost:8000/v1/orders/<orderId>
curl -s -X POST localhost:8000/v1/orders/<orderId>/cancel
make trace ID=demo-1     # drumul cererii prin toate componentele
make diagnose            # starea întregului sistem
```
SKU-uri: `SKU-RED-MUG`, `SKU-TEA`, `SKU-COFFEE`, `SKU-PLATE`, `SKU-00001`…`SKU-05000`.

## Teste
```bash
make test-unit          # unit + contract (fără infrastructură)
make test-integration   # integrare + scenarii de eșec (procese reale, crash-uri reale)
```
CI: [.github/workflows/ci.yml](.github/workflows/ci.yml) — unit/contract → integrare → e2e (build, stack complet, smoke, verificare secrete).

## Scenarii de eșec reproductibile
| Comandă | Increment | Dovadă capturată |
|---|---|---|
| `make demo-crash` | 1 | [crash-before-ack.log](docs/lab1/evidence/crash-before-ack.log) |
| `make demo-lost-response` | 2 | [lost-response.log](docs/lab2/evidence/lost-response.log) |
| `make demo-slow-backend` | 3 | [latency-report.md](docs/lab3/evidence/latency-report.md) |
| `make chaos-latency` / `chaos-broker-down` / `chaos-saturation` | 4 | [docs/lab4/evidence](docs/lab4/evidence/) |

## Structură
```
contracts/            contracte: OpenAPI (order API, notification gateway), JSON Schema (evenimente, gateway), exemple
src/pad/common/       config + secrete, loguri JSON, envelope, topologie broker, retry, breaker, bulkhead, cache, health server
src/pad/order_service API, outbox relay, client catalog
src/pad/consumers/    runtime consumator idempotent (+ health), inventory, notifications, client gateway
src/pad/gateway/      Notification Gateway — serviciu extern simulat
src/pad/catalog/      Catalog Service — prețuri
deploy/nginx/         reverse proxy / API gateway
scripts/              demo-uri, chaos, loadtest, smoke, diagnose, trace, init-secrets
tests/                unit · contract · integration
docs/labN/            diagramă, ADR, dovada scenariului de eșec, garanții și limite (+ runbook în lab4)
```

## Decizii arhitecturale (ADR)
1. [Outbox tranzacțional + consumator idempotent](docs/lab1/adr/0001-idempotent-consumer-and-transactional-outbox.md)
2. [Deadline, idempotency key, versiuni paralele](docs/lab2/adr/0002-remote-call-deadline-and-idempotency-key.md)
3. [Cache cu stale, breaker, bulkhead, deadline](docs/lab3/adr/0003-cache-breaker-bulkhead-for-catalog.md)
4. [Livrare reproductibilă, secrete, health](docs/lab4/adr/0004-reproducible-delivery-secrets-health.md)

## Note
- Pe macOS, dacă proiectul stă într-un folder sincronizat cu iCloud (de exemplu Desktop), Python 3.13 ignoră fișierul `.pth`
  al instalării editabile. Makefile-ul și pytest setează `PYTHONPATH=src`, iar în PyCharm folderul `src` trebuie marcat ca *Sources Root*.
- Redis-ul proiectului este expus pe portul **6380** al gazdei, ca să nu intre în conflict cu un Redis instalat local.
- Variabilele `*_FAULTS_ENABLED` și `*_FAIL_POINT` sunt exclusiv pentru injectarea controlată a eșecurilor.
