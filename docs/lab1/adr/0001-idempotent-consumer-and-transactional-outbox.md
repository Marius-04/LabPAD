# ADR-0001: Livrare at-least-once cu outbox tranzacțional și consumator idempotent

**Status:** acceptat · **Data:** 2026-12-07 · **Increment:** lab1

## Context
Order Service trebuie să înregistreze comanda și să publice un eveniment; consumatorii trebuie să aplice
efecte locale (rezervare stoc, notificare). Între baza de date și broker nu există tranzacție comună.
Orice componentă poate cădea între doi pași: după COMMIT și înainte de publish (eveniment pierdut),
după publish și înainte de marcarea rândului (publicare dublă), după efect și înainte de ACK (redelivery).

## Decizie
1. **Producer — transactional outbox.** Comanda și evenimentul (rând în `orders.outbox`) se scriu în aceeași
   tranzacție. Un relay publică rândurile nepublicate cu *publisher confirms* și `mandatory=true`
   și le marchează publicate numai după confirmare. Garanție: **at-least-once**, același `messageId` la republicare.
2. **Consumer — idempotent consumer.** În aceeași tranzacție locală: `INSERT processed_messages(messageId)
   ON CONFLICT DO NOTHING` + efectul; ACK numai după COMMIT. Duplicatele sunt confirmate fără efect.
3. **Erori clasificate**: permanente → DLQ imediat; tranzitorii → retry limitat (cozi de retry cu TTL per mesaj,
   backoff exponențial + jitter ±20%) → DLQ; crash loop → `x-delivery-limit` al cozii quorum → DLQ.
4. **Ordering**: nu se presupune ordine globală; `orderVersion` monoton per comandă, consumatorul ignoră
   evenimentele cu versiune ≤ ultima aplicată.

## Alternative analizate
| Alternativă | De ce nu |
|---|---|
| Publish direct după COMMIT | crash între COMMIT și publish → eveniment pierdut definitiv |
| 2PC / XA între PostgreSQL și RabbitMQ | RabbitMQ nu suportă XA; cuplare și blocări |
| ACK înainte de efect (at-most-once) | crash după ACK → efect pierdut |
| Efect idempotent „natural” (UNIQUE pe order_id) | valabil doar pentru unele efecte; notificările nu au cheie naturală |
| Kafka + tranzacții EOS | exactly-once doar în interiorul Kafka; efectul în PostgreSQL rămâne neacoperit |
| `nack(requeue=true)` pentru retry | fără întârziere și fără limită → buclă fierbinte |

## Consecințe
+ Efect **efectiv o singură dată per `messageId` per consumator**, demonstrat de teste (`tests/integration/test_failure_scenarios.py`).
+ Nicio pierdere de eveniment după COMMIT-ul comenzii; mesajele nerutabile rămân în outbox.
− Latență suplimentară (polling outbox, implicit 200 ms); tabelă `processed_messages` care crește (necesită retenție).
− Retry-ul prin coada de retry pierde ordinea relativă → compensat prin `orderVersion`.

## Limita cunoscută
Garanția acoperă doar efecte în **aceeași bază de date** cu tabela de dedup. Un efect extern
(e-mail, API terț — increment 2) nu poate fi inclus în tranzacție: acolo este nevoie de idempotency key la serviciul extern.
Dedup-ul nu are expirare: dacă `processed_messages` este curățată, un mesaj foarte vechi re-livrat ar fi re-aplicat.
