# Lab 3 — latență sub încărcare (POST /v1/orders prin nginx)

Generat de `scripts/demo_slow_backend.sh` la 2026-12-07T20:08:50Z: 40 utilizatori concurenți, 20s per fază,
80% POST (1 SKU aleator din 5000), 20% GET. Catalog: 2 replici × 8 workeri. Order Service: 2 replici. Latențe în ms.

| Fază | Cereri | RPS | p50 | p95 | p99 | max | Succes | Status |
|---|---|---|---|---|---|---|---|---|
| 1-baseline (resilience on, catalog healthy) | 3081 | 153.7 | 144.5 | 619.7 | 1019.4 | 2046.0 | 100.0% | 201:3081 |
| 2-catalog slow 1.5s, resilience OFF | 248 | 10.2 | 3135.1 | 4545.1 | 4692.3 | 4696.9 | 100.0% | 201:248 |
| 3-catalog slow 1.5s, resilience ON | 3882 | 193.1 | 109.2 | 497.8 | 846.7 | 1734.7 | 87.1% | 201:3383, 503:499 |
| 4-catalog down, resilience ON | 4374 | 217.8 | 96.7 | 430.4 | 712.9 | 1696.9 | 82.1% | 201:3589, 503:785 |
| 5-recovered (resilience on) | 4165 | 207.8 | 103.6 | 465.9 | 741.8 | 2099.7 | 100.0% | 201:4165 |

## GET /v1/orders/{id} (cache Redis, independent de catalog)

| Fază | Cereri | RPS | p50 | p95 | p99 | max | Succes | Status |
|---|---|---|---|---|---|---|---|---|
| 1-baseline (resilience on, catalog healthy) | 802 | 40.0 | 122.5 | 602.7 | 992.9 | 1327.9 | 100.0% | 200:802 |
| 2-catalog slow 1.5s, resilience OFF | 55 | 2.3 | 19.5 | 53.2 | 56.6 | 56.6 | 100.0% | 200:55 |
| 3-catalog slow 1.5s, resilience ON | 1021 | 50.8 | 108.0 | 452.1 | 704.6 | 1184.4 | 100.0% | 200:1021 |
| 4-catalog down, resilience ON | 1121 | 55.8 | 97.2 | 418.1 | 656.8 | 1423.7 | 100.0% | 200:1121 |
| 5-recovered (resilience on) | 1094 | 54.6 | 87.7 | 446.7 | 708.0 | 1322.3 | 100.0% | 200:1094 |

## Sursa prețului pentru comenzile acceptate

- 1-baseline (resilience on, catalog healthy): {'origin': 2305, 'cache': 776}
- 2-catalog slow 1.5s, resilience OFF: {'origin': 248}
- 3-catalog slow 1.5s, resilience ON: {'stale': 3383}
- 4-catalog down, resilience ON: {'stale': 3589}
- 5-recovered (resilience on): {'stale': 28, 'origin': 2825, 'cache': 1312}
