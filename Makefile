PY := .venv/bin/python
export PYTHONPATH := src

.PHONY: setup infra up down test test-unit test-integration demo-crash demo-lost-response logs clean

setup:            ## create venv + install deps
	python3 -m venv .venv && .venv/bin/pip install -q -e '.[dev]'
	@test -f .env || (cp .env.example .env && echo "created .env from .env.example - edit the passwords")

infra:            ## only PostgreSQL + RabbitMQ (for integration tests)
	docker compose up -d --wait postgres rabbitmq

up:               ## full stack
	docker compose up -d --build --wait

down:
	docker compose down -v

test-unit:        ## unit + contract tests, no infrastructure needed
	$(PY) -m pytest tests/unit tests/contract -q

test-integration: infra  ## integration + failure scenarios (app containers are stopped so they don't share queues)
	-docker compose stop order-service consumer-inventory consumer-notifications notification-gateway
	$(PY) -m pytest tests/integration -q

test: test-unit test-integration

demo-crash:       ## reproduce crash-after-commit-before-ACK on the full stack
	set -a && . ./.env && set +a && ./scripts/demo_crash_before_ack.sh

demo-lost-response: ## lab 2: response lost after the remote operation committed
	set -a && . ./.env && set +a && ./scripts/demo_lost_response.sh

logs:
	docker compose logs -f order-service consumer-inventory consumer-notifications notification-gateway

clean:
	rm -rf .venv build .pytest_cache **/__pycache__
