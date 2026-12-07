# Increment 4 — garanții și limite

## Garanții
| Proprietate | Mecanism | Verificare |
|---|---|---|
| Pornire reproductibilă | `make setup && make up`; `depends_on: service_healthy`; `--wait` | CI job `e2e`, `make verify` |
| Configurație externă | `.env` (din `.env.example`), nimic specific mediului în cod sau imagine | `test_env_example_contains_no_secret_values` |
| Secrete în afara codului, imaginilor și logurilor | Docker secrets + `*_FILE`; `.gitignore`, `.dockerignore` | `test_secrets_and_env_are_git_ignored`, `test_docker_build_context_excludes_secrets`, verificarea din CI `e2e` |
| Health: pornit / gata / dependență indisponibilă | `live` / `ready` (`starting`, `ready`, `degraded`, `not_ready`, `stopping`) / `status` | `test_consumer_health_endpoints`, `chaos-broker-down` |
| Probe ieftine, fără efecte | consumatorii răspund din starea deja calculată; API-ul face un `SELECT 1` cu timeout de 1 s | review cod `health_server.py`, `runtime.py` |
| Saturarea e vizibilă, nu cauzează restart | `saturated`, `backlog`, `estimatedDrainS`; readiness rămâne 200 | `test_saturation_is_reported_but_does_not_make_the_worker_unready` |
| Oprire controlată | SIGTERM → termină mesajul curent → exit 0 | `test_graceful_shutdown_on_sigterm` |
| Loguri structurate, diagnosticabile | JSON: ts UTC, level, component, event, correlationId, messageId/requestId, outcome, durationMs, error; nginx JSON cu upstream | `make trace`, `make diagnose`, `test_json_log_line_contains_diagnostic_fields` |
| CI | unit/contract → integrare → e2e | `.github/workflows/ci.yml` |

## Limite
1. Docker Compose nu repornește containerele `unhealthy` (doar pe cele care ies).
2. Secretele sunt fișiere locale în clar (0444 într-un director 0700). Nu există rotire automată.
3. Nod unic pentru PostgreSQL, RabbitMQ și Redis: nu există toleranță la pierderea unui nod sau a unui volum.
4. Nu există metrici agregate (Prometheus) și nici alertare: observabilitatea se bazează pe loguri, health și `diagnose`.
5. CI-ul nu a putut fi rulat în acest mediu (nu există remote GitHub). Workflow-ul reproduce exact pașii verificați local.
