# Runbook — pornire, verificare, diagnostic, oprire

Toate comenzile se rulează din rădăcina repository-ului. `make help` listează toate țintele.

## 0. Cerințe
Docker Desktop (cu Compose v2), Python ≥ 3.12, `make`. Porturi libere: 8000 (API) și, doar pe localhost:
5432, 5672, 15672, 6380, 8002, 8080.

## 1. Prima pornire
```bash
make setup      # .venv + dependențe, .env din .env.example, secrete aleatoare în ./secrets
make up         # build imagine + pornire; așteaptă ca TOATE containerele să fie healthy (max 180 s)
make verify     # smoke test end-to-end: health, comandă, efecte asincrone, correlationId în ≥ 5 componente
```
Rezultatul așteptat: `SMOKE OK (order …, correlationId …)`.

## 2. Verificare continuă
| Comandă | Ce arată |
|---|---|
| `make status` | containere și starea health (Docker) |
| `make diagnose` | health per replică (ready/degraded/not_ready, checks), cozi (ready/unacked/consumers, DLQ ne-goale), outbox nepublicat, warnings/erori grupate pe componentă și eveniment |
| `make trace ID=<correlationId>` | cronologia unei cereri prin toate componentele |
| `make logs` | loguri JSON în timp real |
| http://localhost:15672 | RabbitMQ management (user/parolă: `.env` RABBITMQ_USER / `secrets/rabbitmq_password`) |

## 3. Diagnostic: simptom → cauză probabilă → acțiune
| Simptom în `make diagnose` | Cauză probabilă | Acțiune |
|---|---|---|
| API `not_ready`, `database: down` | PostgreSQL indisponibil | `docker compose logs postgres`, `docker compose restart postgres` |
| API `degraded`, `broker: down`; `outbox unpublished` crește | RabbitMQ indisponibil | `docker compose start rabbitmq`; outbox-ul se golește singur |
| API `degraded`, `catalog: down`; 503 `CATALOG_UNAVAILABLE` | catalog lent sau căzut, breaker deschis | `docker compose logs catalog`; se recuperează automat (half-open după 5 s) |
| consumer `not_ready`, `broker: down` | RabbitMQ indisponibil | ca mai sus; consumatorul se reconectează cu backoff |
| consumer `saturated: true`, backlog mare | dependență lentă (ex.: gateway) sau volum mare | warnings: `gateway_call` / `deadline_exceeded`; scalare: `docker compose up -d --scale consumer-notifications=3` |
| coadă `*.dlq` ne-goală | mesaj neprocesabil sau încercări epuizate | inspectare în management UI (headers `x-error-code`, `x-error-message`), corectare, apoi redrive manual (shovel/move) |
| coadă `*.order-events` cu `consumers=0` | consumatorul nu rulează | `make status`, `docker compose logs consumer-…` |
| warnings `cache_unavailable` | Redis indisponibil | sistemul merge fără cache (fail-open); `docker compose restart redis` |

## 4. Injectarea controlată a eșecurilor
```bash
make chaos-latency       # latență la gateway → retry, deadline, recuperare
make chaos-broker-down   # RabbitMQ oprit → outbox, degraded, recuperare
make chaos-saturation    # worker saturat → backlog, saturated, izolare
make demo-crash          # lab 1 · make demo-lost-response  # lab 2 · make demo-slow-backend  # lab 3
```

## 5. Oprire
```bash
make down         # oprește și șterge containerele; datele (volume) rămân
make clean-data   # oprește și șterge și volumele (PostgreSQL, RabbitMQ)
```
Consumatorii se opresc controlat la SIGTERM: termină mesajul curent (≤ 10 s) și închid conexiunile.
Docker așteaptă `stop_grace_period: 15s`.

## 6. Rotirea secretelor
```bash
make clean-data && ./scripts/init-secrets.sh --force && make up
```
(PostgreSQL folosește parola doar la inițializarea volumului, deci volumele trebuie recreate.)

## 7. Teste
```bash
make test-unit          # fără infrastructură
make test-integration   # pornește doar postgres/rabbitmq/redis; oprește containerele aplicației
```
