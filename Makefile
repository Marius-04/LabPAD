PY := .venv/bin/python
export PYTHONPATH := src
APP_SERVICES := nginx order-service catalog consumer-inventory consumer-notifications notification-gateway

.PHONY: help setup secrets infra up verify status diagnose trace down clean-data \
        test test-unit test-integration \
        demo-crash demo-lost-response demo-slow-backend loadtest chaos-latency chaos-broker-down chaos-saturation \
        logs clean

help:             ## list targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed -E 's/:.*## /\t/' | expand -t 22

# ---------------- lifecycle (docs/lab4/runbook.md) ----------------
setup:            ## venv + deps, .env from .env.example, generated secrets
	python3 -m venv .venv && .venv/bin/pip install -q -e '.[dev]'
	@test -f .env || (cp .env.example .env && echo "created .env from .env.example")
	./scripts/init-secrets.sh

secrets:          ## (re)generate missing secrets in ./secrets (never committed)
	./scripts/init-secrets.sh

infra:            ## only PostgreSQL + RabbitMQ + Redis (for integration tests)
	docker compose up -d --wait postgres rabbitmq redis

up: secrets       ## build images and start the full stack, wait until every container is healthy
	docker compose up -d --build --wait --wait-timeout 180

verify:           ## end-to-end smoke test of the running stack
	PY=$(PY) ./scripts/smoke.sh

status:           ## containers and their health
	docker compose ps --format 'table {{.Name}}\t{{.State}}\t{{.Health}}\t{{.Status}}'

diagnose:         ## health per replica, queues, outbox, recent warnings/errors
	$(PY) scripts/diagnose.py --since 5m

trace:            ## timeline of one request: make trace ID=<correlationId>
	$(PY) scripts/trace.py $(ID)

logs:             ## follow structured logs of the application services
	docker compose logs -f $(APP_SERVICES)

down:             ## stop and remove containers (data volumes are kept)
	docker compose down

clean-data:       ## stop and remove containers AND data volumes
	docker compose down -v

# ---------------- tests ----------------
test-unit:        ## unit + contract tests, no infrastructure needed
	$(PY) -m pytest tests/unit tests/contract -q

test-integration: secrets infra  ## integration + failure scenarios (app containers stopped: tests run their own processes)
	-docker compose stop $(APP_SERVICES)
	$(PY) -m pytest tests/integration -q

test: test-unit test-integration

# ---------------- failure scenarios / evidence ----------------
demo-crash:       ## lab 1: consumer crashes after commit, before ACK
	./scripts/demo_crash_before_ack.sh

demo-lost-response: ## lab 2: response lost after the remote operation committed
	./scripts/demo_lost_response.sh

demo-slow-backend: ## lab 3: catalog slow/down under load, p50/p95/p99 in 5 phases
	./scripts/demo_slow_backend.sh 20 40

loadtest:         ## one load run against the running stack
	$(PY) scripts/loadtest.py --duration 20 --concurrency 40

chaos-latency:    ## lab 4: latency injected into the notification gateway
	./scripts/chaos.sh latency

chaos-broker-down: ## lab 4: RabbitMQ unavailable, then restored
	./scripts/chaos.sh broker-down

chaos-saturation: ## lab 4: notifications worker saturated by a slow dependency
	./scripts/chaos.sh saturation

clean:
	rm -rf .venv build .pytest_cache **/__pycache__
