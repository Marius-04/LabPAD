# Increment 2 — garanții și limite

## Garanții
| Proprietate | Mecanism | Verificare |
|---|---|---|
| Apelul la distanță are deadline explicit | timeout per încercare și buget total; `X-Request-Timeout-Ms` propagat | `test_total_budget_limits_attempts`, `test_deadline_*` |
| Anulare | serverul rulează munca de dinainte de COMMIT sub bugetul primit; la expirare face rollback și răspunde 504 | `test_deadline_cancels_remote_work_that_cannot_finish` |
| Retry numai când semantica permite | doar la timeout, eroare de conexiune și 502/503/504, cu aceeași cheie; 4xx permanent | `test_4xx_is_permanent_and_not_retried` |
| Ambiguitatea rezultatului tratată explicit | idempotency key stabil, replay recunoscut prin `Idempotent-Replayed` | `test_lost_response_*`, demo |
| Contracte versionate | v1 înghețat și v2 servite în paralel; scheme în `contracts/http/notification-gateway/` | `tests/contract/test_gateway_contract.py` |
| Compatibilitate | v1 minimal încă acceptat; clientul ignoră câmpurile noi din răspuns | `test_tolerant_reader_*`, `test_server_models_*` |
| Fallback | v2 → v1 la 404; după epuizarea bugetului: retry asincron (lab 1), apoi DLQ | `test_falls_back_to_v1_when_v2_missing` |
| Semantica erorilor face parte din contract | tabelul status / cod / retry? / efect? din `notification-gateway.yaml` | `test_error_codes_used_by_client_are_in_contract` |
| correlationId end-to-end | header → logurile gateway → `gateway.deliveries.correlation_id` | `test_lost_response_*` |

## Limite
1. Gateway-ul este un serviciu extern **simulat**, în aceeași instanță PostgreSQL, pe o schemă separată.
2. Tranzacția consumatorului rămâne deschisă pe durata apelului (până la 3 s).
3. Anularea nu se declanșează la deconectarea clientului, ci doar la expirarea bugetului transmis.
4. Fault injection-ul este în memoria procesului gateway (o singură instanță) și se poate activa doar cu `GATEWAY_FAULTS_ENABLED=true`.
5. Fallback-ul de versiune e memorat per proces: după ce trece pe v1, clientul nu reîncearcă v2 până la restart.
