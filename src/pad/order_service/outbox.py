"""Outbox relay: moves committed outbox rows to RabbitMQ with publisher confirms.

Guarantee: at-least-once publication. A row is marked published only after the broker confirmed it
(and it was routed to at least one queue: mandatory=True). If the process dies between the confirm
and the UPDATE, the row is published again with the same messageId -> consumers deduplicate.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import time

import aio_pika
from aio_pika.abc import AbstractRobustConnection
from psycopg_pool import AsyncConnectionPool

from pad.common.broker import declare_exchange
from pad.common.logging import correlation_id_var, log, message_id_var

logger = logging.getLogger("pad.outbox")


class OutboxRelay:
    def __init__(self, pool: AsyncConnectionPool, amqp_url: str, poll_interval_ms: int, batch_size: int):
        self.pool = pool
        self.amqp_url = amqp_url
        self.poll_interval = poll_interval_ms / 1000
        self.batch_size = batch_size
        self.connection: AbstractRobustConnection | None = None
        self._task: asyncio.Task | None = None
        self._stopping = asyncio.Event()
        self._broker_up = False  # driven by connection callbacks and publish outcomes

    @property
    def broker_connected(self) -> bool:
        # a robust connection that is busy reconnecting is not "closed", so is_closed alone is not enough
        return self._broker_up and self.connection is not None and not self.connection.is_closed

    def _on_close(self, *_args) -> None:
        if self._broker_up:
            log(logger, logging.WARNING, "broker_connection_lost")
        self._broker_up = False

    def _on_reconnect(self, *_args) -> None:
        log(logger, logging.INFO, "broker_reconnected")
        self._broker_up = True

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="outbox-relay")

    async def stop(self) -> None:
        self._stopping.set()
        if self._task:
            await self._task
        if self.connection:
            await self.connection.close()

    async def _connect(self):
        backoff = 0.5
        while not self._stopping.is_set():
            try:
                self.connection = await aio_pika.connect_robust(self.amqp_url, timeout=5)
                self.connection.close_callbacks.add(self._on_close)
                self.connection.reconnect_callbacks.add(self._on_reconnect)
                channel = await self.connection.channel(publisher_confirms=True, on_return_raises=True)
                exchange = await declare_exchange(channel)
                self._broker_up = True
                log(logger, logging.INFO, "broker_connected")
                return exchange
            except Exception as exc:  # noqa: BLE001 - keep retrying, broker may be starting
                log(logger, logging.WARNING, "broker_connect_failed", error=str(exc), retryInS=round(backoff, 2))
                await asyncio.sleep(backoff * random.uniform(0.8, 1.2))
                backoff = min(backoff * 2, 10)
        return None

    async def _run(self) -> None:
        exchange = await self._connect()
        failures = 0
        while not self._stopping.is_set():
            try:
                published = await self._publish_batch(exchange)
            except Exception as exc:  # noqa: BLE001
                log(logger, logging.ERROR, "outbox_batch_failed", error=f"{type(exc).__name__}: {exc}")
                published = 0
            # broker down: back off (up to 5 s, with jitter) instead of retrying every poll interval
            failures = 0 if self._broker_up else failures + 1
            wait = self.poll_interval if failures == 0 else min(self.poll_interval * 2 ** failures, 5) * random.uniform(0.8, 1.2)
            if published == 0 or failures:
                try:
                    await asyncio.wait_for(self._stopping.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    pass

    async def _publish_batch(self, exchange) -> int:
        published = 0
        async with self.pool.connection() as conn:
            async with conn.transaction():
                cur = await conn.execute(
                    """SELECT id, message_id, routing_key, correlation_id, body FROM orders.outbox
                       WHERE published_at IS NULL ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED""",
                    (self.batch_size,),
                )
                rows = await cur.fetchall()
                for row_id, message_id, routing_key, correlation_id, body in rows:
                    correlation_id_var.set(correlation_id)
                    message_id_var.set(str(message_id))
                    started = time.perf_counter()
                    try:
                        await exchange.publish(
                            aio_pika.Message(
                                body=json.dumps(body).encode(),
                                message_id=str(message_id),
                                correlation_id=correlation_id,
                                type=routing_key,
                                content_type="application/json",
                                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                            ),
                            routing_key=routing_key,
                            mandatory=True,
                            timeout=5,
                        )
                    except Exception as exc:  # noqa: BLE001
                        if not isinstance(exc, aio_pika.exceptions.DeliveryError):  # unroutable != broker down
                            self._broker_up = False
                        await conn.execute(
                            "UPDATE orders.outbox SET publish_attempts = publish_attempts + 1, last_error = %s WHERE id = %s",
                            (f"{type(exc).__name__}: {exc}"[:500], row_id),
                        )
                        log(logger, logging.WARNING, "message_publish_failed", routingKey=routing_key,
                            outcome="will_retry", error=f"{type(exc).__name__}: {exc}")
                        break  # keep per-relay ordering: don't skip ahead of a failed row
                    await conn.execute(
                        "UPDATE orders.outbox SET published_at = now(), publish_attempts = publish_attempts + 1 WHERE id = %s",
                        (row_id,),
                    )
                    published += 1
                    self._broker_up = True
                    log(logger, logging.INFO, "message_published", routingKey=routing_key, outcome="confirmed",
                        durationMs=round((time.perf_counter() - started) * 1000, 1))
        correlation_id_var.set(None)
        message_id_var.set(None)
        return published
