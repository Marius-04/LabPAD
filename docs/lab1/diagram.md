# Increment 1 — diagrame

## Componente și topologie

```mermaid
flowchart LR
    C[Client] -- "POST /v1/orders<br/>Idempotency-Key, X-Correlation-ID" --> API[Order Service<br/>FastAPI]
    API -- "1 tranzacție:<br/>orders + outbox" --> DB[(PostgreSQL<br/>schema orders)]
    R[Outbox relay<br/>în Order Service] -- "SELECT ... FOR UPDATE SKIP LOCKED" --> DB
    R -- "publish, mandatory,<br/>publisher confirm" --> X{{exchange<br/>orders.events<br/>topic}}
    X -- "order.*" --> QA[[inventory.order-events<br/>quorum, delivery-limit]]
    X -- "order.*" --> QB[[notifications.order-events<br/>quorum, delivery-limit]]
    QA --> CA[Consumer A<br/>inventory]
    QB --> CB[Consumer B<br/>notifications]
    CA -- "dedup + efect<br/>1 tranzacție" --> DBA[(schema inventory)]
    CB -- "dedup + efect<br/>1 tranzacție" --> DBB[(schema notifications)]
    CA -. "eroare tranzitorie" .-> RA[[inventory.retry.0..n<br/>TTL per mesaj + jitter]]
    RA -. "expirare → DLX" .-> QA
    CA -. "eroare permanentă /<br/>încercări epuizate" .-> DA[[inventory.dlq]]
    QA -. "delivery-limit depășit<br/>(crash loop)" .-> DA
```

(Consumer B are aceeași structură de retry/DLQ: `notifications.retry.*`, `notifications.dlq`.)

## Secvența scenariului critic: crash după efect, înainte de ACK

```mermaid
sequenceDiagram
    autonumber
    participant B as RabbitMQ
    participant C as Consumer inventory
    participant D as PostgreSQL (inventory)
    B->>C: deliver(messageId=M, redelivered=false)
    C->>D: BEGIN
    C->>D: INSERT processed_messages(M) → 1 rând nou
    C->>D: INSERT reservations (efect)
    C->>D: COMMIT
    Note over C: FAIL_POINT: os._exit(3)<br/>ACK nu este trimis
    B-->>B: conexiune închisă → M redevine "ready"
    Note over C: Docker restart: unless-stopped
    B->>C: deliver(M, redelivered=true)
    C->>D: BEGIN
    C->>D: INSERT processed_messages(M) ON CONFLICT DO NOTHING → 0 rânduri
    C->>D: COMMIT (fără efect)
    C->>B: ACK(M)
    Note over D: rezervări = 1 set, processed_messages = 1
```
