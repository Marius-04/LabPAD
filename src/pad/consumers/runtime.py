"""Idempotent consumer runtime shared by all consumers.

Per delivery:
  1. parse + validate the envelope against the contract        (fail -> PermanentError -> DLQ)
  2. ONE DB transaction:
       INSERT processed_messages(message_id) ON CONFLICT DO NOTHING
       if the row already existed -> duplicate, no effect
       else apply the effect (handler)
     COMMIT
  3. ACK
A crash between 2 and 3 causes a redelivery; step 2 then sees the messageId and only ACKs.
=> effect applied once per messageId (within this consumer's DB), delivery is at-least-once.
"""
from __future__ import annotations

import asyncio
import logging
import os
import random
import signal
import time
from collections import Counter, deque
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Awaitable, Callable

import aio_pika
import psycopg
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from pad.common.broker import QueueNames, declare_consumer_topology
from pad.common.config import Settings
from pad.common.db import create_pool, run_migration
from pad.common.envelope import parse_body
from pad.common.errors import PermanentError, TransientError
from pad.common.health_server import serve as serve_health
from pad.common.logging import correlation_id_var, log, message_id_var, setup_logging
from pad.common.retry import RetryPolicy

Handler = Callable[[AsyncConnection, dict[str, Any]], Awaitable[str]]

CRASH_EXIT_CODE = 3


@dataclass(frozen=True)
class ConsumerSpec:
    name: str            # queue prefix and log component, e.g. "inventory"
    health_port: int     # default local port for /health/* (containers use HEALTH_PORT=8081)
    db_schema: str       # PostgreSQL schema owning processed_messages + effect tables
    sql_package: str
    sql_file: str
    handler: Handler


class Consumer:
    def __init__(self, spec: ConsumerSpec, settings: Settings, pool: AsyncConnectionPool):
        self.spec = spec
        self.settings = settings
        self.pool = pool
        self.policy = RetryPolicy(settings.retry_delays_ms, settings.retry_jitter)
        self.names = QueueNames(spec.name)
        self.logger = logging.getLogger(f"pad.consumer.{spec.name}")
        self.dedup_enabled = os.environ.get("DEDUP", "on") != "off"  # "off" only to demonstrate the failure
        # ---- observable state for /health/* (increment 4) ----
        self.checks = {"broker": "connecting", "database": "unknown", "consuming": "no"}
        self.ever_ready = False
        self.processed = 0
        self.outcomes: Counter[str] = Counter()
        self.durations_ms: deque[float] = deque(maxlen=100)
        self.last_message_at: float | None = None
        self.in_flight = False
        self.backlog: int | None = None
        self.saturated = False
        self.saturation_backlog = int(os.environ.get("SATURATION_BACKLOG", "50"))
        self.stopping = False

    # ---- delivery handling -------------------------------------------------------------
    async def process(self, message: AbstractIncomingMessage, channel: AbstractChannel) -> str:
        attempt = int((message.headers or {}).get("x-attempt", 1))
        correlation_id_var.set(message.correlation_id)
        message_id_var.set(message.message_id)
        started = time.perf_counter()
        fields = {"attempt": attempt, "redelivered": message.redelivered, "messageType": message.type}
        try:
            envelope = parse_body(message.body)
            correlation_id_var.set(envelope["correlationId"])
            message_id_var.set(envelope["messageId"])
            outcome = await self._apply(envelope)
        except PermanentError as exc:
            await self._to_dlq(message, channel, exc.code, str(exc), attempt)
            log(self.logger, logging.ERROR, "message_dead_lettered", outcome="dlq", errorCode=exc.code,
                error=str(exc), durationMs=self._ms(started), **fields)
            await message.ack()
            return "dlq"
        except (TransientError, psycopg.OperationalError, Exception) as exc:  # noqa: BLE001
            code = exc.code if isinstance(exc, TransientError) else type(exc).__name__
            tier = self.policy.tier_for(attempt)
            if tier is None:
                await self._to_dlq(message, channel, "RETRIES_EXHAUSTED", f"{code}: {exc}", attempt)
                log(self.logger, logging.ERROR, "message_dead_lettered", outcome="dlq", errorCode="RETRIES_EXHAUSTED",
                    error=f"{code}: {exc}", durationMs=self._ms(started), **fields)
                await message.ack()
                return "dlq"
            delay = self.policy.delay_ms(tier)
            await self._to_retry(message, channel, tier, delay, attempt + 1)
            log(self.logger, logging.WARNING, "message_retry_scheduled", outcome="retry", errorCode=code,
                error=str(exc), retryInMs=delay, nextAttempt=attempt + 1, durationMs=self._ms(started), **fields)
            await message.ack()
            return "retry"

        if outcome == "applied" and self.settings.fail_point == "crash_after_commit_before_ack":
            log(self.logger, logging.CRITICAL, "fault_injected_crash", failPoint="crash_after_commit_before_ack",
                outcome="effect_committed_not_acked", **fields)
            logging.shutdown()
            os._exit(CRASH_EXIT_CODE)

        await message.ack()
        log(self.logger, logging.INFO, "message_processed", outcome=outcome, durationMs=self._ms(started), **fields)
        return outcome

    async def _apply(self, envelope: dict[str, Any]) -> str:
        schema = self.spec.db_schema
        async with self.pool.connection() as conn:
            async with conn.transaction():
                if self.dedup_enabled:
                    cur = await conn.execute(
                        f"""INSERT INTO {schema}.processed_messages (message_id, message_type, correlation_id)
                            VALUES (%s, %s, %s) ON CONFLICT (message_id) DO NOTHING RETURNING message_id""",
                        (envelope["messageId"], envelope["messageType"], envelope["correlationId"]),
                    )
                    if await cur.fetchone() is None:
                        return "duplicate_ignored"
                if self.settings.fail_point == "transient_always":
                    raise TransientError("INJECTED_TRANSIENT", "fault injection: transient_always")
                outcome = await self.spec.handler(conn, envelope)
                if self.dedup_enabled:
                    await conn.execute(f"UPDATE {schema}.processed_messages SET outcome = %s WHERE message_id = %s",
                                       (outcome, envelope["messageId"]))
                return outcome

    def _copy(self, message: AbstractIncomingMessage, headers: dict[str, Any], expiration: timedelta | None = None):
        return aio_pika.Message(
            body=message.body,
            headers={**(message.headers or {}), **headers},
            message_id=message.message_id,
            correlation_id=message.correlation_id,
            type=message.type,
            content_type=message.content_type,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            expiration=expiration,
        )

    async def _to_retry(self, message, channel, tier: int, delay_ms: int, next_attempt: int) -> None:
        await channel.default_exchange.publish(
            self._copy(message, {"x-attempt": next_attempt}, timedelta(milliseconds=delay_ms)),
            routing_key=self.names.retry(tier), timeout=5)

    async def _to_dlq(self, message, channel, code: str, error: str, attempt: int) -> None:
        await channel.default_exchange.publish(
            self._copy(message, {"x-error-code": code, "x-error-message": error[:500], "x-attempts": attempt,
                                 "x-failed-by": self.spec.name}),
            routing_key=self.names.dlq, timeout=5)

    @staticmethod
    def _ms(started: float) -> float:
        return round((time.perf_counter() - started) * 1000, 1)

    # ---- main loop ---------------------------------------------------------------------
    async def consume_forever(self) -> None:
        connection = await aio_pika.connect(self.settings.amqp_url, timeout=5)
        async with connection:
            channel = await connection.channel(publisher_confirms=True)
            await channel.set_qos(prefetch_count=self.settings.prefetch_count)
            queue = await declare_consumer_topology(channel, self.spec.name, len(self.settings.retry_delays_ms),
                                                    self.settings.delivery_limit)
            log(self.logger, logging.INFO, "consumer_started", queue=self.names.main,
                maxAttempts=self.policy.max_attempts, failPoint=self.settings.fail_point, dedup=self.dedup_enabled)
            self.checks.update(broker="up", consuming="yes")
            self.ever_ready = True
            monitor = asyncio.create_task(self._monitor_backlog(await connection.channel()))
            try:
                await self._consume(queue, channel)
            finally:
                monitor.cancel()
                self.checks.update(broker="down", consuming="no")

    async def _consume(self, queue, channel) -> None:
        async with queue.iterator() as messages:
            async for message in messages:  # sequential: preserves queue order for this consumer
                self.in_flight = True
                started = time.perf_counter()
                try:
                    outcome = await self.process(message, channel)
                except Exception as exc:  # noqa: BLE001 - e.g. could not publish to retry/DLQ
                    log(self.logger, logging.ERROR, "message_handling_failed", outcome="requeued",
                        error=f"{type(exc).__name__}: {exc}")
                    await message.nack(requeue=True)  # bounded by x-delivery-limit
                    outcome = "requeued"
                finally:
                    correlation_id_var.set(None)
                    message_id_var.set(None)
                    self.in_flight = False
                self.processed += 1
                self.outcomes[outcome] += 1
                self.durations_ms.append((time.perf_counter() - started) * 1000)
                self.last_message_at = time.time()
                if self.stopping:
                    break



    # ---- health (increment 4) ---------------------------------------------------------
    async def _monitor_backlog(self, channel: AbstractChannel) -> None:
        """Every 5 s: ready-message count of the main queue (passive declare, no side effect)."""
        while True:
            try:
                q = await channel.declare_queue(self.names.main, passive=True)
                self.backlog = q.declaration_result.message_count
            except Exception:  # noqa: BLE001
                self.backlog = None
            saturated = self.backlog is not None and self.backlog > self.saturation_backlog
            if saturated != self.saturated:
                self.saturated = saturated
                log(self.logger, logging.WARNING if saturated else logging.INFO,
                    "consumer_saturated" if saturated else "consumer_saturation_cleared",
                    backlog=self.backlog, threshold=self.saturation_backlog, avgProcessingMs=self._avg_ms())
            await asyncio.sleep(5)

    async def monitor_database(self) -> None:
        while True:
            try:
                async with asyncio.timeout(1):
                    async with self.pool.connection() as conn:
                        await conn.execute("SELECT 1")
                self.checks["database"] = "up"
            except Exception:  # noqa: BLE001
                self.checks["database"] = "down"
            await asyncio.sleep(5)

    def _avg_ms(self) -> float | None:
        return round(sum(self.durations_ms) / len(self.durations_ms), 1) if self.durations_ms else None

    async def health_live(self) -> tuple[int, dict]:
        return 200, {"status": "alive"}

    async def health_ready(self) -> tuple[int, dict]:
        """Ready = can do its job now: broker consumer attached and database reachable.
        Saturation is NOT unreadiness (restarting a slow worker would only make the backlog worse)."""
        if self.stopping:
            return 503, {"status": "stopping", "checks": self.checks}
        if not self.ever_ready:
            return 503, {"status": "starting", "checks": self.checks}
        ok = self.checks["broker"] == "up" and self.checks["database"] == "up" and self.checks["consuming"] == "yes"
        return (200 if ok else 503), {"status": "ready" if ok else "not_ready", "checks": self.checks}

    async def health_status(self) -> tuple[int, dict]:
        code, ready = await self.health_ready()
        avg = self._avg_ms()
        return 200, {
            "consumer": self.spec.name, "status": ready["status"], "checks": self.checks,
            "processed": self.processed, "outcomes": dict(self.outcomes), "inFlight": self.in_flight,
            "avgProcessingMs": avg,
            "lastMessageAgeS": round(time.time() - self.last_message_at, 1) if self.last_message_at else None,
            "backlog": self.backlog, "saturated": self.saturated, "saturationThreshold": self.saturation_backlog,
            "estimatedDrainS": round(self.backlog * avg / 1000, 1) if self.backlog and avg else 0,
        }


async def run(spec: ConsumerSpec) -> None:
    settings = Settings.from_env()
    setup_logging(f"consumer-{spec.name}", settings.log_level)
    pool = await create_pool(settings.database_url, max_size=4)
    async with pool.connection() as conn:
        await run_migration(conn, spec.sql_package, spec.sql_file)
    consumer = Consumer(spec, settings, pool)

    port = int(os.environ.get("HEALTH_PORT", spec.health_port))
    try:
        await serve_health(port, {"/health/live": consumer.health_live, "/health/ready": consumer.health_ready,
                                  "/health/status": consumer.health_status})
    except OSError as exc:
        log(consumer.logger, logging.WARNING, "health_server_unavailable", port=port, error=str(exc))
    db_monitor = asyncio.create_task(consumer.monitor_database())

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    async def consume_loop():
        backoff = 0.5
        while True:
            try:
                await consumer.consume_forever()
            except Exception as exc:  # noqa: BLE001 - broker restart, network partition...
                log(consumer.logger, logging.WARNING, "consumer_connection_lost",
                    error=f"{type(exc).__name__}: {exc}", retryInS=round(backoff, 2))
                await asyncio.sleep(backoff * random.uniform(0.8, 1.2))
                backoff = min(backoff * 2, 10)
            else:
                backoff = 0.5

    loop_task = asyncio.create_task(consume_loop())
    await stop.wait()
    # graceful shutdown: let the in-flight message finish (max 10 s), then stop consuming.
    # Anything not ACKed is redelivered to another instance and absorbed by deduplication.
    consumer.stopping = True
    log(consumer.logger, logging.INFO, "consumer_stopping", inFlight=consumer.in_flight)
    deadline = time.monotonic() + 10
    while consumer.in_flight and time.monotonic() < deadline:
        await asyncio.sleep(0.05)
    loop_task.cancel()
    db_monitor.cancel()
    await asyncio.gather(loop_task, db_monitor, return_exceptions=True)
    await pool.close()
    log(consumer.logger, logging.INFO, "consumer_stopped", processed=consumer.processed)
