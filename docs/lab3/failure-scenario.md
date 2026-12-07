# Dovada scenariului de eșec — backend lent sau indisponibil sub încărcare

Reproducere: `make demo-slow-backend`, cu stack complet, nginx, 40 de utilizatori concurenți și 20 s pe fază.
Teste automate: `tests/integration/test_resilience_scenarios.py`.
Rezultate brute: [evidence/loadtest.jsonl](evidence/loadtest.jsonl) · tabel: [evidence/latency-report.md](evidence/latency-report.md).

| Element | Descriere |
|---|---|
| **Starea inițială** | 2 replici Order Service și 2 replici Catalog (8 workeri fiecare) în spatele nginx; Redis gol; `RESILIENCE_MODE=on`; încărcare constantă de 40 de utilizatori virtuali (80% POST, 20% GET). |
| **Injectarea eșecului** | `PUT :8080/catalog/admin/faults {"latencyMs":1500}` (catalog lent), apoi `{"unavailable":true}` (catalog căzut). Defectul este partajat prin Redis, deci ambele replici îl aplică. |
| **Comportament observat** | Fără protecție (`RESILIENCE_MODE=off`): p50 3135 ms, p99 4692 ms, **10 RPS**, adică toate cererile așteaptă după catalog. Cu protecție: timeout-uri, apoi `circuit_state_changed → open`, apoi `catalog_fallback outcome=stale_price` sau `fail_fast`. **p99 847 ms, 193 RPS**. GET-urile rămân la 100% succes. |
| **Mecanism de recuperare** | Fault-ul este eliminat; după 5 s breaker-ul trece în `half_open`, sonda reușește, apoi revine la `closed`. Cererile abandonate nu mai blochează workerii, datorită deadline-ului propagat (catalogul le abandonă cu 504). |
| **Starea finală** | Faza 5: 100% succes, 208 RPS, p99 742 ms, prețuri din nou din `origin`/`cache`; readiness `catalog: up`. |
| **Garanția obținută** | Latența Order Service este limitată de politica proprie (timeout × încercări + bulkhead), nu de dependență. Fiecare cerere primește repede fie o comandă cu preț cunoscut (fresh sau stale), fie un 503 explicit, reîncercabil cu aceeași cheie. |
| **Ce NU este acoperit** | SKU-uri niciodată văzute cu catalogul căzut (răspuns 503); prețuri modificate în ultima oră (stale); saturarea Order Service însuși (CPU) — vezi lab 4; Redis căzut în același timp cu catalogul (nu există stale). |

## Măsurători (POST /v1/orders, ms)

| Fază | RPS | p50 | p95 | p99 | Succes |
|---|---|---|---|---|---|
| 1. baseline | 153.7 | 144.5 | 619.7 | 1019.4 | 100% |
| 2. catalog lent, **fără** reziliență | **10.2** | **3135.1** | **4545.1** | **4692.3** | 100% (dar lent) |
| 3. catalog lent, **cu** reziliență | 193.1 | 109.2 | 497.8 | 846.7 | 87.1% (13% → 503 rapid) |
| 4. catalog căzut, cu reziliență | 217.8 | 96.7 | 430.4 | 712.9 | 82.1% |
| 5. după revenire | 207.8 | 103.6 | 465.9 | 741.8 | 100% |

Observații:
- Baseline-ul are un p99 mai mare decât fazele 3–5: în baseline toate prețurile vin de la catalog (cache rece),
  iar pe laptop CPU-ul este partajat de toate containerele. În fazele 3–4 lucrul cu catalogul este evitat (stale/fail fast).
- În faza 2, GET-urile sunt rapide, dar puține: utilizatorii virtuali sunt blocați în POST-uri lente (model închis), deci tot sistemul pare oprit.

## Scenarii verificate automat
| Test | Verifică |
|---|---|
| `test_slow_catalog_under_load_degrades_fast_and_recovers` | 40 de cereri concurente cu catalog la 2 s: latența maximă < 1,5 s, breaker deschis, apoi închis după revenire |
| `test_known_prices_are_served_stale_when_catalog_is_down` | fallback stale, 503 rapid pentru SKU necunoscut în cache, readiness 200 `degraded` |
| `test_without_resilience_the_slow_backend_leaks_into_every_request` | baseline: 16 cereri cu 8 workeri × 1 s, a doua serie de cereri așteaptă ≈ 2 s |
| `test_order_is_priced_and_read_through_cache_with_invalidation` | cache MISS → HIT, invalidare imediată după cancel |
| `test_replay_does_not_depend_on_catalog` | replay-ul cu aceeași cheie merge cu catalogul căzut |
| `tests/unit/test_resilience.py` | stările breaker-ului, bulkhead-ul, retry, stale, 404 care nu deschide breaker-ul |
