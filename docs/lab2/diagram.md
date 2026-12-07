# Increment 2 — diagrame

## Componente (nou: Notification Gateway, apel sincron HTTP)

```mermaid
flowchart LR
    C[Client] --> API[Order Service]
    API --> DB[(PostgreSQL)]
    API -- outbox relay --> X{{orders.events}}
    X --> QA[[inventory.order-events]] --> CA[Consumer A<br/>inventory]
    X --> QB[[notifications.order-events]] --> CB[Consumer B<br/>notifications]
    CB -- "POST /v2/notifications<br/>Idempotency-Key = notif-&lt;messageId&gt;<br/>X-Request-Timeout-Ms, X-Correlation-ID<br/>timeout/încercare 800 ms, buget total 3 s" --> GW[Notification Gateway<br/>serviciu extern simulat]
    GW --> GDB[(schema gateway<br/>deliveries, UNIQUE idempotency_key)]
    CB -. "v2 → 404 ⇒ fallback v1" .-> GW
    CB -. "buget epuizat ⇒ TransientError ⇒<br/>coada de retry (lab 1)" .-> QB
```

## Secvența scenariului critic: răspunsul se pierde după efectuarea operației

```mermaid
sequenceDiagram
    autonumber
    participant CB as Consumer notifications
    participant GW as Notification Gateway
    participant G as DB gateway
    CB->>GW: POST /v2/notifications (key K, timeout 800 ms)
    GW->>G: INSERT delivery(K) — COMMIT
    Note over GW: fault: răspunsul e ținut 2500 ms
    Note over CB: 800 ms → timeout: rezultat NECUNOSCUT
    CB->>CB: backoff 100 ms ± jitter
    CB->>GW: POST /v2/notifications (aceeași cheie K)
    GW->>G: INSERT ... ON CONFLICT(K) → există, același hash
    GW-->>CB: 200 + Idempotent-Replayed: true, același deliveryId
    CB->>CB: salvează notificarea locală (gateway_replayed = true), COMMIT, ACK
    GW--xCB: răspunsul întârziat al primului apel (conexiune deja abandonată)
```

## Deadline și anulare

```mermaid
sequenceDiagram
    participant CB as Consumer
    participant GW as Gateway
    CB->>GW: POST (X-Request-Timeout-Ms: 500)
    Note over GW: asyncio.timeout(500 ms) în jurul muncii de dinainte de COMMIT
    Note over GW: furnizor lent (1500 ms) ⇒ anulare ⇒ rollback
    GW-->>CB: 504 DEADLINE_EXCEEDED (sau clientul a renunțat deja)
    Note over CB,GW: niciun efect, retry sigur
```
