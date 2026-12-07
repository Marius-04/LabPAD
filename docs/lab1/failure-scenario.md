# Dovada scenariului de eșec — consumatorul cade după efect, înainte de ACK

Reproducere: `make demo-crash` (stack complet în Docker) sau `make test-integration`
(teste automate cu procese reale). Ieșirea capturată: [evidence/crash-before-ack.log](evidence/crash-before-ack.log).

| Element | Descriere |
|---|---|
| **Starea inițială** | Stack pornit; `consumer-inventory` rulează cu `FAIL_POINT=crash_after_commit_before_ack`, restart policy `unless-stopped`. Coada `inventory.order-events` goală. |
| **Injectarea eșecului** | `POST /v1/orders` cu 2 articole. Consumatorul aplică efectul (2 rânduri în `inventory.reservations` + rând în `processed_messages`), face COMMIT, apoi `os._exit(3)` **înainte de ACK**. |
| **Comportament observat** | Log `fault_injected_crash` (`outcome=effect_committed_not_acked`). Brokerul detectează închiderea conexiunii și repune mesajul în coadă. Docker repornește containerul (`RestartCount 0 → 1`). Mesajul este relivrat cu `redelivered=true`, același `messageId` și `correlationId`. |
| **Mecanism de recuperare** | La relivrare, `INSERT processed_messages ... ON CONFLICT DO NOTHING` nu inserează nimic → efectul nu este reaplicat; consumatorul confirmă (log `message_processed`, `outcome=duplicate_ignored`). |
| **Starea finală** | `reservations` pentru comandă = **2** (nu 4); `processed_messages` = 1 (`outcome=applied`); coada goală; notificări = 1. |
| **Garanția obținută** | Livrare at-least-once + efect aplicat **o singură dată per `messageId` per consumator**, pentru efecte în baza de date a consumatorului. |
| **Ce NU este acoperit** | efecte externe netranzacționale (e-mail real, API terț); pierderea bazei de date a consumatorului; ștergerea `processed_messages`; doi producători care emit același eveniment logic cu `messageId` diferite (dedup-ul e pe `messageId`, nu pe conținut). |

## Contra-exemplu (de ce este necesar mecanismul)
`test_without_dedup_the_same_crash_duplicates_the_effect`: același crash, cu `DEDUP=off` pe consumatorul
de notificări → **2 notificări** pentru un singur eveniment. La inventory, verificarea `orderVersion`
oprește duplicatul chiar și fără dedup (`test_inventory_version_check_is_a_second_line_of_defence`).

## Scenarii conexe verificate automat (`tests/integration/test_failure_scenarios.py`)
| Test | Eșec injectat | Rezultat verificat |
|---|---|---|
| `test_duplicate_publication_is_absorbed` | același mesaj publicat de 2 ori (relay crash după confirm) | 1 efect, al doilea `duplicate_ignored` |
| `test_poison_message_goes_to_dlq_without_retry` | JSON invalid / `schemaVersion=2` / payload invalid | DLQ imediat, `x-attempts=1`, cod de eroare în header |
| `test_transient_failure_is_retried_with_backoff_then_dead_lettered` | dependență mereu indisponibilă | 3 retry-uri (100/200/300 ms ±10%), apoi DLQ `RETRIES_EXHAUSTED`, 0 efecte |
| `test_transient_failure_recovers_when_dependency_returns` | dependența revine în timpul backoff-ului | procesat la încercarea 2, 1 efect, DLQ gol |
| `test_out_of_order_events_do_not_resurrect_a_cancelled_order` | `cancelled v2` sosește înainte de `created v1` | comandă `CANCELLED`, 0 rezervări |
| `test_crash_loop_is_stopped_by_delivery_limit` | mesaj care omoară procesul la fiecare livrare | după `x-delivery-limit` → DLQ, nu buclă infinită |
| `test_events_wait_in_outbox_until_routable` | nu există încă nicio coadă legată | broker returnează mesajul, rândul rămâne în outbox, livrat ulterior |
