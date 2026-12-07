# Increment 3 — garanții și limite

## Garanții
| Proprietate | Mecanism | Verificare |
|---|---|---|
| Latență limitată când dependența e lentă | timeout 300 ms × 2 încercări, breaker, bulkhead cu așteptare de 50 ms | `test_slow_catalog_*`, raportul p50/p95/p99 |
| Fără retry storm | backoff exponențial cu jitter; breaker-ul oprește apelurile cât timp e deschis | `test_timeouts_are_retried_then_breaker_opens_and_fails_fast` |
| Concurența limitată | bulkhead 20 / replică în Order Service; 8 workeri / replică în catalog; `limit_conn` în nginx | `test_bulkhead_rejects_*` |
| Degradare controlată și explicită | preț stale (`X-Price-Source: stale`) sau 503 `CATALOG_UNAVAILABLE` cu `Retry-After` | `test_known_prices_are_served_stale_*` |
| Recuperare automată | half-open cu o singură sondă; deadline propagat ⇒ munca abandonată e eliminată | `test_slow_catalog_*_recovers` |
| Cache consistent după scriere | invalidare după COMMIT la cancel; TTL ca plasă de siguranță | `test_order_is_priced_and_read_through_cache_with_invalidation` |
| Load balancing | nginx round-robin peste 2 replici; replica care eșuează e scoasă temporar (`max_fails`) | `X-Served-By` din catalog, câmpul `upstream` din logurile nginx |
| Evoluție compatibilă a contractului de eveniment | `unitPriceCents` și `totalCents` adăugate ca opționale, tot în schemaVersion 1 | `tests/contract` |

## Limite
1. Starea breaker-ului este per replică și nu e partajată.
2. Prețul stale are o vechime de cel mult 1 h; pentru un SKU niciodată văzut nu există fallback.
3. nginx nu re-rezolvă DNS-ul replicilor la runtime: după ce replicile sunt recreate, nginx trebuie repornit.
4. Fereastra de cursă din cache-aside este limitată de TTL (30 s).
5. Măsurătorile sunt făcute local (Docker Desktop pe laptop), deci valorile absolute depind de mașină. Relevante sunt raporturile dintre faze.
6. Cache-ul de prețuri nu este invalidat când se schimbă un preț în catalog: consistența e eventuală, cu întârziere de cel mult 30 s.
