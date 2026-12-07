"""Integration fixtures: real PostgreSQL + RabbitMQ (docker compose up -d postgres rabbitmq).
Services under test run as real OS processes so a crash (os._exit) is a real crash."""
from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import aio_pika
import httpx
import psycopg
import pytest

ROOT = Path(__file__).resolve().parents[2]
API_PORT = 8011
GATEWAY_PORT = 8013
CATALOG_PORT = 8012
CONSUMER_QUEUES = ["inventory", "notifications"]


def _load_dotenv() -> dict[str, str]:
    env = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            if line.strip() and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


DOTENV = _load_dotenv()
DATABASE_URL = os.environ.get("DATABASE_URL") or DOTENV.get("DATABASE_URL", "")
AMQP_URL = os.environ.get("AMQP_URL") or DOTENV.get("AMQP_URL", "")
REDIS_URL = os.environ.get("REDIS_URL") or DOTENV.get("REDIS_URL", "redis://localhost:6379/0")


def _port_open(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("localhost", port)) == 0


def pytest_collection_modifyitems(config, items):
    if _port_open(5432) and _port_open(5672) and _port_open(6379) and DATABASE_URL and AMQP_URL:
        return
    skip = pytest.mark.skip(reason="infra not running: make infra (postgres, rabbitmq, redis) and create .env")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


def wait_until(predicate, timeout=20.0, interval=0.1, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}")


class Proc:
    def __init__(self, name: str, args: list[str], env: dict[str, str], log_dir: Path):
        self.name = name
        self.log_path = log_dir / f"{name}-{int(time.time() * 1000)}.log"
        self._log = open(self.log_path, "w")
        self.p = subprocess.Popen(args, env=env, stdout=self._log, stderr=subprocess.STDOUT, cwd=ROOT)

    def logs(self) -> list[dict]:
        out = []
        for line in self.log_path.read_text().splitlines():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
        return out

    def events(self, name: str) -> list[dict]:
        return [l for l in self.logs() if l.get("event") == name]

    def stop(self):
        if self.p.poll() is None:
            self.p.terminate()
            try:
                self.p.wait(5)
            except subprocess.TimeoutExpired:
                self.p.kill()
        self._log.close()


class Stack:
    """Starts/stops order-service and consumers; inspects DB and broker."""

    def __init__(self, log_dir: Path):
        self.log_dir = log_dir
        self.procs: list[Proc] = []
        self.base_env = {**os.environ, **DOTENV, "DATABASE_URL": DATABASE_URL, "AMQP_URL": AMQP_URL,
                         "RETRY_DELAYS_MS": "100,200,300", "RETRY_JITTER": "0.1", "LOG_LEVEL": "INFO",
                         "OUTBOX_POLL_INTERVAL_MS": "50", "FAIL_POINT": "none", "DEDUP": "on",
                         "PYTHONUNBUFFERED": "1", "PYTHONPATH": str(ROOT / "src"),
                         "GATEWAY_URL": f"http://localhost:{GATEWAY_PORT}", "GATEWAY_FAULTS_ENABLED": "true",
                         "GATEWAY_ATTEMPT_TIMEOUT_MS": "500", "GATEWAY_TOTAL_BUDGET_MS": "2000",
                         "REDIS_URL": REDIS_URL, "CATALOG_URL": f"http://localhost:{CATALOG_PORT}",
                         "CATALOG_FAULTS_ENABLED": "true", "RESILIENCE_MODE": "on"}
        self.gateway: Proc | None = None
        self.catalog: Proc | None = None

    def _wait_http(self, url: str, what: str):
        def ready():
            try:
                return httpx.get(url, timeout=1).status_code == 200
            except httpx.HTTPError:
                return False
        wait_until(ready, 30, what=what)

    def start_catalog(self, **env) -> Proc:
        proc = Proc("catalog", [sys.executable, "-m", "uvicorn", "pad.catalog.app:app",
                                "--port", str(CATALOG_PORT), "--log-level", "warning"],
                    {**self.base_env, **env}, self.log_dir)
        self.procs.append(proc)
        self.catalog = proc
        self._wait_http(f"http://localhost:{CATALOG_PORT}/health/ready", "catalog ready")
        return proc

    def catalog_faults(self, **faults):
        httpx.put(f"http://localhost:{CATALOG_PORT}/admin/faults", json=faults, timeout=2).raise_for_status()

    def start_api(self, **env) -> Proc:
        if self.catalog is None:
            self.start_catalog()
        proc = Proc("order-service", [sys.executable, "-m", "uvicorn", "pad.order_service.app:app",
                                      "--port", str(API_PORT), "--log-level", "warning"],
                    {**self.base_env, **env}, self.log_dir)
        self.procs.append(proc)

        def ready():
            try:
                return httpx.get(f"http://localhost:{API_PORT}/health/ready", timeout=1).status_code == 200
            except httpx.HTTPError:
                return False
        wait_until(ready, 30, what="order-service ready")
        return proc

    def start_gateway(self, **env) -> Proc:
        proc = Proc("gateway", [sys.executable, "-m", "uvicorn", "pad.gateway.app:app",
                                "--port", str(GATEWAY_PORT), "--log-level", "warning"],
                    {**self.base_env, **env}, self.log_dir)
        self.procs.append(proc)
        self.gateway = proc

        def ready():
            try:
                return httpx.get(f"http://localhost:{GATEWAY_PORT}/health/ready", timeout=1).status_code == 200
            except httpx.HTTPError:
                return False
        wait_until(ready, 30, what="gateway ready")
        return proc

    def gateway_faults(self, **faults):
        r = httpx.put(f"http://localhost:{GATEWAY_PORT}/admin/faults", json=faults, timeout=2)
        r.raise_for_status()

    def start_consumer(self, name: str, wait_ready: bool = True, **env) -> Proc:
        if name == "notifications" and self.gateway is None:
            self.start_gateway()
        proc = Proc(name, [sys.executable, "-m", f"pad.consumers.{name}"], {**self.base_env, **env}, self.log_dir)
        self.procs.append(proc)
        if wait_ready:
            wait_until(lambda: proc.events("consumer_started"), 30, what=f"{name} started")
        return proc

    @property
    def api(self) -> httpx.Client:
        return httpx.Client(base_url=f"http://localhost:{API_PORT}", timeout=5)

    def sql(self, query: str, params=()):
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            cur = conn.execute(query, params)
            return cur.fetchall() if cur.description else []

    def scalar(self, query: str, params=()):
        return self.sql(query, params)[0][0]

    def publish_raw(self, body: bytes, routing_key: str, message_id: str | None = None, correlation_id: str = "test"):
        async def _go():
            conn = await aio_pika.connect(AMQP_URL)
            async with conn:
                ch = await conn.channel(publisher_confirms=True)
                ex = await ch.get_exchange("orders.events")
                await ex.publish(aio_pika.Message(body=body, message_id=message_id, correlation_id=correlation_id,
                                                  type=routing_key, delivery_mode=2), routing_key=routing_key)
        asyncio.run(_go())

    def publish(self, envelope: dict):
        self.publish_raw(json.dumps(envelope).encode(), envelope["messageType"], envelope["messageId"],
                         envelope["correlationId"])

    def queue_depth(self, queue: str) -> int:
        async def _go():
            conn = await aio_pika.connect(AMQP_URL)
            async with conn:
                ch = await conn.channel()
                q = await ch.declare_queue(queue, passive=True)
                return q.declaration_result.message_count
        return asyncio.run(_go())

    def drain(self, queue: str) -> list[aio_pika.abc.AbstractIncomingMessage]:
        async def _go():
            conn = await aio_pika.connect(AMQP_URL)
            got = []
            async with conn:
                ch = await conn.channel()
                q = await ch.declare_queue(queue, passive=True)
                while (m := await q.get(fail=False, no_ack=True)) is not None:
                    got.append(m)
            return got
        return asyncio.run(_go())

    def reset(self):
        import redis
        redis.from_url(REDIS_URL).flushdb()
        async def _delete_queues():
            conn = await aio_pika.connect(AMQP_URL)
            async with conn:
                for c in CONSUMER_QUEUES:
                    names = [f"{c}.order-events", f"{c}.dlq"] + [f"{c}.retry.{i}" for i in range(10)]
                    for n in names:
                        ch = await conn.channel()
                        try:
                            await ch.queue_delete(n)
                        except Exception:  # noqa: BLE001 - did not exist
                            pass
        asyncio.run(_delete_queues())
        for schema, tables in {"orders": ["outbox", "orders"],
                               "inventory": ["processed_messages", "order_state", "reservations"],
                               "notifications": ["processed_messages", "sent"],
                               "gateway": ["deliveries"]}.items():
            for t in tables:
                try:
                    self.sql(f"TRUNCATE {schema}.{t}")
                except psycopg.errors.UndefinedTable:
                    pass
                except psycopg.errors.InvalidSchemaName:
                    pass

    def stop_all(self):
        for p in self.procs:
            p.stop()


@pytest.fixture
def stack(tmp_path):
    s = Stack(tmp_path)
    s.reset()
    yield s
    s.stop_all()
    if os.environ.get("KEEP_LOGS"):
        dest = ROOT / "build" / "test-logs"
        dest.mkdir(parents=True, exist_ok=True)
        for p in s.procs:
            (dest / p.log_path.name).write_text(p.log_path.read_text())
