# Dovada scenariului de eșec — răspunsul se pierde după efectuarea operației la distanță

Reproducere: `make demo-lost-response` (stack complet) sau `make test-integration`
(`tests/integration/test_rpc_scenarios.py`). Ieșirea capturată: [evidence/lost-response.log](evidence/lost-response.log).

| Element | Descriere |
|---|---|
| **Starea inițială** | Stack complet; gateway pornit cu `GATEWAY_FAULTS_ENABLED=true`; client în mod `safe`, timeout per încercare 800 ms, buget 3 s. |
| **Injectarea eșecului** | `PUT /admin/faults {"loseNextResponses":1,"loseResponseDelayMs":2500}`, apoi `POST /v1/orders`. Gateway-ul face COMMIT pentru livrare și ține răspunsul 2,5 s. |
| **Comportament observat** | Clientul: `gateway_call outcome=timeout_ambiguous` (823 ms), apoi `attempt=2` → `outcome=replayed status=200`, același `deliveryId`. Gateway-ul: `notification_sent`, `fault_injected_lost_response`, apoi `notification_replayed`. Toate liniile au același `correlationId`. |
| **Mecanism de recuperare** | Retry cu backoff și jitter folosind aceeași `Idempotency-Key = notif-<messageId>`. `INSERT ... ON CONFLICT(idempotency_key)` găsește livrarea, compară hash-ul body-ului și o returnează. |
| **Starea finală** | `gateway.deliveries` = **1**; `notifications.sent` = 1, cu `gateway_replayed = true` și același `deliveryId` ca la distanță. Mesajul este ACK-uit. |
| **Garanția obținută** | Un singur efect la distanță per mesaj, chiar dacă rezultatul unui apel a fost necunoscut; fiecare apel are un deadline explicit. |
| **Ce NU este acoperit** | un furnizor care nu implementează idempotency key; expirarea retenției cheilor la furnizor; un body diferit trimis cu aceeași cheie (409 duce mesajul în DLQ și cere intervenție). |

## Contra-exemplu
`test_naive_client_duplicates_the_remote_effect`: același fault, client `GATEWAY_CLIENT_MODE=naive` (fără cheie)
→ **2 livrări** la furnizor pentru un singur eveniment.

## Scenarii conexe verificate automat
| Test | Eșec | Rezultat |
|---|---|---|
| `test_deadline_cancels_remote_work_that_cannot_finish` | furnizor mai lent (1500 ms) decât bugetul (500 ms) | gateway `deadline_exceeded`, 0 livrări; după revenire, 1 livrare |
| `test_provider_unavailable_is_retried_then_recovers` | 503 PROVIDER_UNAVAILABLE | retry HTTP, apoi retry în coadă; după revenire, 1 livrare, DLQ gol |
| `test_v2_requires_idempotency_key_and_v1_stays_compatible` | evoluția contractului | v2 fără cheie → 400; v1 minimal acceptat; cheie refolosită cu alt body → 409 |
| `tests/unit/test_gateway_client.py` | timeout, 503, 4xx, buget, 404 pe v2 | politica de retry, fallback v1, tolerant reader |
| `test_without_dedup_the_same_crash_duplicates_the_effect` | crash înainte de ACK, fără dedup | 2 rânduri locale, dar **1 livrare** la distanță datorită cheii |
