# Dovada scenariilor de eșec — latență, indisponibilitate, saturare

Toate trei rulează pe stack-ul complet (`make up`) și sunt reproductibile cu `make chaos-latency`,
`make chaos-broker-down` și `make chaos-saturation`. Ieșirile capturate sunt în [evidence/](evidence/).
Testele automate echivalente sunt în `tests/integration/test_operability.py` și `test_rpc_scenarios.py`.

## 1. Latență injectată în serviciul extern — [evidence/chaos-latency.log](evidence/chaos-latency.log)

| Element | Descriere |
|---|---|
| **Starea inițială** | toate containerele `healthy`; consumer-notifications `ready`, backlog 0 |
| **Injectare** | gateway: `latencyMs=1200`, peste timeout-ul clientului de 800 ms; 5 comenzi noi |
| **Observat** | API-ul răspunde 201 imediat (efectul e asincron). `make diagnose` arată replicile `ready`, dar avgProcessingMs = 2210 la notificări, iar warning-urile sunt grupate: 16× `gateway_call` (consumer-notifications), 16× `deadline_exceeded` (gateway), 5× `message_retry_scheduled`. `make trace` arată pentru o cerere: nginx → order-service → outbox → inventory (OK) → gateway 504 `DEADLINE_EXCEEDED` → retry. |
| **Recuperare** | latența este eliminată; retry-urile din coadă reușesc |
| **Starea finală** | `orders=5 inventory_processed=5 notifications=5 gateway_deliveries=5`, fără duplicate și fără pierderi |
| **Garanție** | latența dependenței nu se propagă în API; munca expirată la gateway e anulată fără efect; diagnosticul indică direct componenta |
| **Neacoperit** | o latență permanentă duce mesajele în DLQ după 5 încercări (≈ 15 s de backoff); redrive-ul din DLQ e manual |

## 2. Brokerul indisponibil — [evidence/chaos-broker-down.log](evidence/chaos-broker-down.log)

| Element | Descriere |
|---|---|
| **Starea inițială** | API `ready` (`broker: up`), consumatorii `ready` |
| **Injectare** | `docker compose stop rabbitmq`; 10 comenzi noi |
| **Observat** | Toate cele 10 comenzi au primit **201**: evenimentele așteaptă în outbox (`unpublished=10`). API-ul e `degraded` (`broker: down`, HTTP 200, rămâne în rotație). Consumatorii sunt `not_ready` (`broker: down`, `consuming: no`), iar Docker îi marchează `unhealthy`. Loguri: `broker_connection_lost`, `message_publish_failed` (cu backoff), `consumer_connection_lost` cu retry de 0,5 → 1 → 2 → 4 s. |
| **Recuperare** | `docker compose start rabbitmq`: relay-ul se reconectează (`broker_reconnected`), consumatorii se reconectează din bucla cu backoff, outbox-ul se golește |
| **Starea finală** | API `ready`, consumatorii `ready`, `orders=10 inventory_processed=10 notifications=10 gateway_deliveries=10` |
| **Garanție** | nicio comandă acceptată nu își pierde evenimentul (outbox); recuperarea e automată, fără intervenție manuală |
| **Neacoperit** | pierderea volumului RabbitMQ în timp ce existau mesaje neconsumate (nod unic, fără replicare) |

## 3. Saturarea unui worker — [evidence/chaos-saturation.log](evidence/chaos-saturation.log)

| Element | Descriere |
|---|---|
| **Starea inițială** | ambii consumatori `ready`, backlog 0 |
| **Injectare** | gateway: 150 ms per apel, plus încărcare de 4 s cu 8 utilizatori (1841 de comenzi) |
| **Observat** | API-ul e neafectat (p99 37,7 ms). consumer-notifications: `backlog=1606`, `saturated=true`, `avgProcessingMs=162`, `estimatedDrainS=260`, dar **`status: ready`** (nu e repornit). Log `consumer_saturated` (backlog 451 > prag 50). consumer-inventory, pe coada lui separată: backlog 0 (**izolare**). |
| **Recuperare** | latența e eliminată; backlog-ul se golește în ≈ 5 s (`consumer_saturation_cleared`) |
| **Starea finală** | backlog 0, `saturated=false`, `duplicate remote deliveries=0` |
| **Garanție** | saturarea este observabilă și cuantificată (backlog, timp de golire) și nu se propagă: API-ul și ceilalți consumatori nu sunt afectați; nu apar duplicate |
| **Neacoperit** | fără autoscaling: capacitatea crește doar manual (`docker compose up --scale consumer-notifications=3`, sigur datorită dedup-ului, dar fără ordonare între instanțe) |
