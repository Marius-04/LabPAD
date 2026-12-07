# Increment 1 — garanții și limite

## Garanții
| Proprietate | Cum este obținută | Verificare |
|---|---|---|
| Fiecare solicitare are identificator stabil | `Idempotency-Key` obligatoriu, UNIQUE în `orders.orders`; replay → 200 cu aceeași comandă, body diferit → 409 | `test_create_is_idempotent_by_key` |
| Fiecare mesaj are id + versiune de schemă | envelope `messageId`, `schemaVersion`, `occurredAt` UTC; validare JSON Schema la consum | `tests/contract` |
| Niciun eveniment pierdut după COMMIT-ul comenzii | outbox tranzacțional + publisher confirms + `mandatory` | `test_events_wait_in_outbox_until_routable` |
| Același efect nu se produce necontrolat de mai multe ori | dedup pe `messageId` în aceeași tranzacție cu efectul; ACK după COMMIT | `test_crash_after_commit_before_ack_has_no_duplicate_effect`, `test_duplicate_publication_is_absorbed` |
| Mesaj neprocesabil nu se repetă la infinit | permanente → DLQ; tranzitorii → max `len(RETRY_DELAYS_MS)` retry-uri; crash loop → `x-delivery-limit` | `test_poison_*`, `test_transient_*`, `test_crash_loop_*` |
| Retry doar când semantica permite | clasificare Permanent/Transient; efectul e în tranzacție → rollback complet înainte de retry | `test_transient_failure_*` (0 efecte parțiale) |
| Backoff + jitter | cozi `<consumer>.retry.<tier>` cu TTL per mesaj = delay × (1 ± jitter) | `test_retry_policy.py`, `test_transient_failure_is_retried_*` |
| Același correlationId peste tot | header HTTP → outbox → proprietăți AMQP + envelope → `processed_messages` → toate logurile | `test_nominal_flow_propagates_correlation_id` |
| Configurație/secrete externe | doar variabile de mediu; `.env` în `.gitignore`; `.env.example` fără valori reale | review |

## Ce înseamnă „exactly once” aici
Nu se afirmă exactly-once **delivery**. Se afirmă și se testează: **livrare at-least-once + efect aplicat
o singură dată per (`messageId`, consumator)**, cu condiția ca efectul să fie scris în aceeași bază de date,
în aceeași tranzacție cu înregistrarea de dedup.

## Ordering
- RabbitMQ păstrează FIFO într-o coadă; consumatorul procesează secvențial (prefetch folosit doar pentru throughput de rețea).
- Ordinea se **pierde** la retry (mesajul trece printr-o coadă de retry) și la relay-uri multiple.
- Compensare: `orderVersion` monoton per comandă; evenimentele cu versiune ≤ ultima aplicată sunt `stale_skipped`.
  Limită: un `created` întârziat după `cancelled` este ignorat — corect pentru inventar, dar consumatorul de
  notificări nu folosește versiunea și va trimite ambele notificări în ordine inversă.

## Limite cunoscute
1. Relay-ul ține tranzacția DB deschisă pe durata publicării unui batch (simplu, dar blochează rândurile; acceptabil la volumul din lab).
2. Dacă doar o parte din cozile consumatorilor există, mesajul e rutat parțial și rândul e marcat publicat: un consumator pornit ulterior pentru prima dată nu primește evenimentele anterioare. Cozile sunt durabile, deci problema apare doar la prima pornire.
3. `processed_messages` crește nelimitat (retenția trebuie să depășească fereastra maximă de redelivery).
4. Dead-lettering-ul cozilor quorum este at-most-once (implicit RabbitMQ); mesajul din DLQ poate fi pierdut dacă brokerul cade exact în acel moment.
5. O singură instanță PostgreSQL și un singur nod RabbitMQ — fără replicare în acest increment.
6. DLQ-ul nu are încă un mecanism de re-procesare (redrive) — operațional, manual prin management UI.
