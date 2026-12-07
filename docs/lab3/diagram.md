# Increment 3 — diagrame

## Componente (nou: nginx, Redis, Catalog Service, replici)

```mermaid
flowchart LR
    C[Client / loadtest] -- ":8000" --> N["nginx (API gateway)<br/>round-robin, limit_req/limit_conn,<br/>timeouts, next_upstream (doar erori conexiune)"]
    N --> O1[Order Service #1]
    N --> O2[Order Service #2]
    O1 & O2 -- "GET order: cache-aside<br/>TTL 30 s, invalidare la cancel" --> R[(Redis)]
    O1 & O2 -- "prețuri: fresh 30 s / stale 1 h" --> R
    O1 & O2 -- "breaker → bulkhead(20) →<br/>timeout 300 ms × 2 încercări, backoff+jitter<br/>X-Request-Timeout-Ms" --> NI["nginx :8080 (intern)"]
    NI --> K1[Catalog #1<br/>8 workeri]
    NI --> K2[Catalog #2<br/>8 workeri]
    K1 & K2 --> KDB[(schema catalog)]
    K1 & K2 -. "faults partajate" .-> R
    O1 & O2 --> DB[(PostgreSQL)]
    O1 & O2 -- outbox --> MQ{{RabbitMQ}} --> CONS[Consumatori lab 1/2]
```

## Decizia de preț (Order Service → Catalog)

```mermaid
flowchart TD
    A[POST /v1/orders] --> K{cheie deja văzută?}
    K -- da --> RP[200 replay — fără catalog]
    K -- nu --> F{fresh în cache?}
    F -- da --> OK[preț din cache]
    F -- nu --> B{breaker închis<br/>sau sondă half-open?}
    B -- nu --> S
    B -- da --> BH{loc în bulkhead?}
    BH -- nu --> S
    BH -- da --> H[GET catalog, timeout 300 ms, max 2 încercări]
    H -- 200 --> W[scrie fresh + stale] --> OK2[preț origin]
    H -- 404 --> U[422 UNKNOWN_SKU — nu e eșec al dependenței]
    H -- timeout/5xx --> BF[breaker.record_failure] --> S{există stale?}
    S -- da --> ST[preț stale — comanda e acceptată]
    S -- nu --> FF[503 CATALOG_UNAVAILABLE rapid + Retry-After]
```

## Mașina de stări a circuit breaker-ului

```mermaid
stateDiagram-v2
    [*] --> closed
    closed --> open: 5 eșecuri consecutive
    open --> half_open: după 5 s
    half_open --> closed: sonda reușește
    half_open --> open: sonda eșuează
```
