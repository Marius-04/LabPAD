# Increment 4 — livrare și operare

## Deployment (Docker Compose) cu secrete, health checks și ordinea de pornire

```mermaid
flowchart TB
    subgraph host[Mașina gazdă]
      ENV[.env<br/>doar configurație]
      SEC[./secrets/*<br/>generat de make secrets<br/>git-ignored, 0444]
    end
    subgraph net[Rețeaua compose 'pad']
      PG[(postgres<br/>POSTGRES_PASSWORD_FILE<br/>volum pgdata)]
      MQ{{rabbitmq<br/>conf.d/20-credentials.conf<br/>volum rabbitmqdata}}
      RD[(redis)]
      OS1[order-service ×2<br/>/health/ready :8000]
      CAT[catalog ×2<br/>/health/ready :8000]
      GW[notification-gateway<br/>/health/ready :8000]
      CI[consumer-inventory<br/>/health/* :8081]
      CN[consumer-notifications<br/>/health/* :8081]
      NG[nginx :8000 public<br/>:8080 localhost]
    end
    SEC -. "/run/secrets/postgres_password" .-> PG & OS1 & CAT & GW & CI & CN
    SEC -. "/run/secrets/rabbitmq_password" .-> OS1 & CI & CN
    SEC -. "rabbitmq.conf" .-> MQ
    ENV -. "variabile de mediu" .-> OS1 & CAT & GW & CI & CN
    PG & MQ & RD -- "service_healthy" --> OS1
    PG & RD -- "service_healthy" --> CAT
    OS1 & CAT -- "service_healthy" --> NG
    GW -- "service_healthy" --> CN
```

## Semantica endpoint-urilor de sănătate

| Endpoint | Întrebare | 200 | 503 |
|---|---|---|---|
| `/health/live` | procesul rulează și event loop-ul răspunde? | `alive` | – (dacă nu răspunde: restart) |
| `/health/ready` (API) | poate servi trafic? | `ready`, sau `degraded` (broker/cache/catalog indisponibile temporar, dar cererile încă se pot servi) | `not_ready` (DB indisponibilă) |
| `/health/ready` (consumer) | consumă mesaje acum? | `ready` | `starting`, `not_ready` (broker/DB jos), `stopping` |
| `/health/status` (consumer) | cât de încărcat e? | backlog, `saturated`, avgProcessingMs, estimatedDrainS, outcomes | – |

Probele nu fac operații costisitoare și nu modifică starea. Consumatorii răspund din starea pe care o actualizează
deja (verificare DB și backlog la fiecare 5 s, în fundal).

## Diagnostic

```mermaid
flowchart LR
    S[simptom] --> D[make diagnose]
    D -->|replica not_ready / degraded| H[checks: database / broker / cache / catalog]
    D -->|coadă cu backlog, consumers=0| Q[consumer căzut sau saturat]
    D -->|outbox unpublished crește| B[broker indisponibil]
    D -->|warnings grupate pe component și event| E[evenimentul dominant]
    E --> T[make trace ID=correlationId]
    T --> TL[cronologia cererii prin nginx, API, broker, consumatori, gateway]
```
