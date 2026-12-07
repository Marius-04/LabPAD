# ADR-0002: Apel la distanță cu deadline explicit, idempotency key și versiuni paralele

**Status:** acceptat · **Data:** 2026-12-07 · **Increment:** lab2

## Context
Consumatorul de notificări trebuie să ceară unui serviciu extern (Notification Gateway) trimiterea unei
notificări. Efectul este la distanță și nu poate intra în tranzacția locală. Un apel care expiră nu spune
dacă operația s-a produs: răspunsul se poate pierde **după** ce furnizorul a executat-o.
Contractul furnizorului trebuie să evolueze (v2) fără să rupă clienții existenți.

## Decizie
1. **Idempotency key stabil**: `Idempotency-Key = notif-<messageId>`. Rămâne același la retry-ul HTTP, la retry-ul
   din coadă și la relivrarea după crash. Furnizorul îl stochează sub `UNIQUE`. Aceeași cheie și același body
   returnează livrarea inițială (200, `Idempotent-Replayed: true`). Aceeași cheie cu alt body întoarce 409.
2. **Deadline explicit pe două niveluri**: timeout per încercare (800 ms) și buget total (3 s). Bugetul rămas
   se trimite în `X-Request-Timeout-Ms`. Serverul rulează munca de dinainte de COMMIT sub acel buget
   și o **anulează** (rollback, 504) dacă nu o poate termina.
3. **Retry doar pentru rezultate reîncercabile**: timeout, eroare de conexiune, 502/503/504, cu backoff exponențial
   și jitter, maximum 3 încercări în buget. 4xx este permanent: mesajul merge direct în DLQ. După epuizarea bugetului,
   `TransientError` predă controlul mecanismului de retry asincron din lab 1.
4. **Versionare prin URL, v1 și v2 servite în paralel**. v2 este incompatibilă (destinatar imbricat, cheie
   obligatorie), deci a primit o versiune nouă. v1 este înghețată și marcată `deprecated`. Clientul preferă v2 și
   face **fallback** la v1 la 404 (furnizor mai vechi).
5. **Tolerant reader**: clientul citește doar `deliveryId`, `apiVersion` și header-ul de replay, iar câmpurile noi sunt ignorate.

## Alternative analizate
| Alternativă | De ce nu |
|---|---|
| Retry fără cheie | duplicat garantat la răspuns pierdut (demonstrat: `test_naive_client_duplicates_the_remote_effect`) |
| Fără retry la timeout | notificare pierdută dacă furnizorul nu a primit cererea |
| Interogare „a reușit?” înainte de retry (GET by orderId) | cursă: operația poate fi încă în curs; necesită oricum un identificator stabil |
| gRPC cu deadline nativ | aceleași garanții, dar adaugă generare de cod și tooling; HTTP + header ajunge pentru un apel |
| Versionare prin header (`Accept-Version`) | mai greu de observat în loguri și proxy; URL e explicit |
| Fallback „marchează trimis fără apel” | ar ascunde o pierdere de efect; preferăm retry și apoi DLQ |

## Consecințe
+ Răspunsul pierdut **nu dublează** efectul. Probat de `test_lost_response_after_remote_commit_is_resolved_by_idempotency_key` și de `make demo-lost-response`.
+ Munca anulată de deadline nu lasă efecte (`test_deadline_cancels_remote_work_that_cannot_finish`).
− Apelul HTTP are loc în interiorul tranzacției locale a consumatorului, care e ținută deschisă până la 3 s.
− Furnizorul trebuie să păstreze cheile cel puțin cât fereastra maximă de retry (retry + DLQ redrive).

## Limita cunoscută
Garanția depinde de furnizor: dacă acesta nu respectă `Idempotency-Key` (sau o uită după expirarea
retenției), ambiguitatea rămâne. Anularea se bazează pe bugetul transmis, nu pe detectarea deconectării clientului:
o operație poate fi COMMIT-ată chiar înainte de expirare, iar răspunsul tot poate întârzia (exact scenariul tratat prin cheie).
