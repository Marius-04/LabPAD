# ADR-0003: Degradare controlată la dependența de catalog — cache cu stale, circuit breaker, bulkhead, deadline

**Status:** acceptat · **Data:** 2026-12-07 · **Increment:** lab3

## Context
Crearea unei comenzi depinde sincron de Catalog Service (prețuri). Catalogul are o capacitate limitată
(8 cereri simultane pe replică). Când devine lent, fiecare cerere a Order Service așteaptă după el:
cererile se adună, conexiunile și workerii se ocupă, iar latența devine latența dependenței (măsurat: p50 3,1 s, 10 RPS).
Citirile comenzilor nu ar trebui să sufere din cauza catalogului.

## Decizie
1. **Reverse proxy nginx** ca API gateway (:8000) și ca proxy intern (:8080). Face round-robin peste câte 2 replici,
   are health check pasiv (`max_fails`), timeout-uri și `limit_req`/`limit_conn`. `proxy_next_upstream` se aplică doar
   la erori de conexiune, iar POST nu este reîncercat de proxy.
2. **Cache Redis, cache-aside**:
   - prețuri: copie *fresh* cu TTL 30 s și copie *stale* cu TTL 1 h, folosită ca fallback;
   - comenzi: TTL 30 s, **invalidate după COMMIT-ul** fiecărei schimbări de stare.
   Redis este fail-open: dacă cade, sistemul devine mai lent, dar rămâne corect.
3. **Protecția apelului**:
   - deadline: timeout de 300 ms pe încercare, cu 2 încercări, backoff și jitter;
   - **circuit breaker**: se deschide după 5 eșecuri consecutive, rămâne deschis 5 s, apoi încearcă o sondă half-open;
   - **bulkhead**: maximum 20 de apeluri simultane, așteptare de maximum 50 ms pentru un loc;
   - fallback: preț stale, iar dacă nu există, **503 rapid** cu `Retry-After`. Clientul poate reîncerca în siguranță cu aceeași `Idempotency-Key`.
4. **Propagarea deadline-ului și load shedding în catalog**: munca al cărei `X-Request-Timeout-Ms` a expirat este
   abandonată (504). Fără asta, cererile abandonate de client țineau workerii ocupați și blocau sonda de recuperare
   a breaker-ului. Am descoperit problema în testul de recuperare.
5. Un replay al unei comenzi existente este servit din DB **fără** să apeleze catalogul.

## Alternative analizate
| Alternativă | De ce nu |
|---|---|
| Doar timeout | limitează așteptarea fiecărei cereri, dar continuă să lovească un backend căzut și îl împiedică să-și revină |
| Retry agresiv fără breaker | amplifică încărcarea pe un backend deja saturat (retry storm) |
| Cache în nginx (`proxy_cache`) | nu are cunoștință de domeniu (stale per SKU, invalidare după COMMIT); ar dubla nivelul de cache |
| Cache local în proces | inconsistent între replici, iar invalidarea după cancel nu ar ajunge la celelalte replici |
| Respingerea comenzii la orice problemă a catalogului | disponibilitate mai mică decât e necesar: prețul de acum ≤ 1 h e acceptabil pentru acest domeniu |
| Write-through pentru comenzi | ar complica tranzacția; cache-aside cu TTL scurt și invalidare e suficient |

## Consecințe
+ Cu catalogul lent de 1,5 s: p99 **847 ms** față de 4692 ms fără protecție, iar throughput-ul **193 RPS** față de 10.
  Cu catalogul căzut: 82% dintre comenzi acceptate (stale), restul cu 503 rapid, și citirile 100% disponibile ([raport](../evidence/latency-report.md)).
+ Recuperare automată: după revenirea catalogului, sonda half-open închide breaker-ul.
− Prețul stale poate fi vechi de până la 1 h: este o decizie de business documentată, iar clientul vede `X-Price-Source`.
− Starea breaker-ului este per replică: fiecare replică învață separat.
− Fereastra de cursă tipică pentru cache-aside: un GET care citește din DB înainte de cancel și scrie în cache după
  invalidare poate servi o stare veche cel mult `ORDER_CACHE_TTL_S` secunde.

## Limita cunoscută
nginx open-source rezolvă numele replicilor doar la pornire: dacă replicile sunt recreate, nginx trebuie repornit
(lab 4: documentat în runbook). Limitele (5 eșecuri, 5 s, 20 de apeluri simultane, 300 ms) sunt calibrate pe măsurători locale,
nu pe un mediu de producție.
