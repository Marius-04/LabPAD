# ADR-0004: Livrare reproductibilă — o imagine, configurație externă, secrete din fișiere, health în trei stări

**Status:** acceptat · **Data:** 2026-12-07 · **Increment:** lab4

## Context
Sistemul are 11 containere (5 servicii aplicative, dintre care 2 cu câte 2 replici, plus PostgreSQL, RabbitMQ,
Redis și nginx). Până acum parolele stăteau în `.env` și ajungeau în variabilele de mediu ale containerelor
(vizibile cu `docker inspect`). Health check-urile existau doar pentru API, iar consumatorii nu puteau fi interogați.
Pornirea depindea de ordinea în care ajungeau serviciile să fie disponibile. Diagnosticul cerea citirea manuală
a logurilor din 6 servicii.

## Decizie
1. **O singură imagine** (`pad-app`) pentru toate serviciile Python, cu comanda diferită per serviciu. Rulează ca
   utilizator non-root. `.dockerignore` exclude `.env`, `secrets/`, `.git`, `tests`, `docs`.
2. **Configurație externă** în `.env` (versionat doar `.env.example`, fără secrete). **Secretele** sunt generate local
   (`make secrets`, valori aleatoare) în `./secrets` (git-ignored) și montate ca *Docker secrets* în `/run/secrets`.
   Aplicația citește `*_FILE`, iar PostgreSQL folosește `POSTGRES_PASSWORD_FILE`. RabbitMQ primește un fișier de
   configurare montat în `conf.d`. Nicio parolă nu apare în env, imagini sau loguri; job-ul CI `e2e` verifică asta.
3. **Health în trei niveluri**: `live` (procesul trăiește), `ready` (poate face treaba acum) și `status`
   (detalii: backlog, saturare). Saturarea **nu** face un worker `not_ready`, pentru că repornirea lui ar agrava backlog-ul.
   O dependență secundară indisponibilă face API-ul `degraded` (200), nu `not_ready`.
4. **Pornire ordonată prin `depends_on: service_healthy`**. nginx pornește după replici, ca să le rezolve pe toate.
5. **Oprire controlată**: la SIGTERM, consumatorul termină mesajul în curs (maximum 10 s), apoi închide. Ce nu a primit
   ACK este relivrat și absorbit de dedup. `stop_grace_period: 15s`.
6. **CI** (GitHub Actions), pe aceeași procedură ca local: unit și contract → integrare (infrastructură prin compose,
   secrete generate per rulare) → e2e (build, `up --wait`, `smoke.sh`, verificarea că secretele nu apar nicăieri).
7. **Diagnostic** prin instrumente read-only: `make diagnose` (sănătate per replică, cozi, outbox, warnings grupate)
   și `make trace ID=…` (cronologia unei cereri după `correlationId`).

## Alternative analizate
| Alternativă | De ce nu |
|---|---|
| Parole în `.env` / variabile de mediu | vizibile în `docker inspect`, în dump-uri de proces și ușor de lipit în capturi |
| Vault / cloud secret manager | corect în producție, dar disproporționat pentru un mediu local reproductibil; interfața `*_FILE` rămâne aceeași |
| Kubernetes (kind/minikube) | aceleași concepte (probe, secrets), dar costul de pornire și de debugging e mult mai mare pentru evaluare |
| Un singur `/health` binar | nu poate distinge „pornește” / „dependență jos temporar” / „saturat”; ar duce la restart-uri inutile |
| Imagine separată per serviciu | build mai lent, fără beneficiu: codul comun e același |
| Prometheus + Grafana | util, dar logurile structurate cu correlationId și `/health/status` acoperă scenariile cerute; e un pas următor |

## Consecințe
+ `make up` → toate containerele `healthy`; `make verify` → flux end-to-end verificat în 5 componente.
+ Cele 3 scenarii de eșec sunt diagnosticate din `make diagnose` fără citirea manuală a logurilor (vezi failure-scenario.md).
− Secretele există în clar pe disc, în `./secrets` (permisiuni 0444 pentru a fi citibile de utilizatorul non-root
  din container, directorul este 0700). În producție ar fi înlocuite de un secret manager.
− Schimbarea parolelor cere recrearea volumelor de date (PostgreSQL inițializează parola o singură dată).

## Limita cunoscută
Docker Compose nu repornește automat un container `unhealthy`; repornește doar la ieșirea procesului. Un orchestrator
(Kubernetes) ar folosi liveness pentru restart și readiness pentru scoaterea din load balancer. nginx nu folosește
readiness-ul aplicației (doar health check pasiv).
