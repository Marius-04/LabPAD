"""RabbitMQ topology. Declared idempotently by every component at start-up.

orders.events (topic)
   └─ order.*  ──►  <consumer>.order-events   (quorum, x-delivery-limit, DLX -> <consumer>.dlq)
                      ▲            │ transient failure: publish copy, then ACK
                      │            ▼
                      └── <consumer>.retry.<tier>  (per-message TTL; on expiry dead-letters back)
   permanent failure / attempts exhausted / delivery-limit hit  ──►  <consumer>.dlq
"""
from __future__ import annotations

from dataclasses import dataclass

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractQueue

from pad.common.envelope import EXCHANGE


@dataclass(frozen=True)
class QueueNames:
    consumer: str

    @property
    def main(self) -> str:
        return f"{self.consumer}.order-events"

    @property
    def dlq(self) -> str:
        return f"{self.consumer}.dlq"

    def retry(self, tier: int) -> str:
        return f"{self.consumer}.retry.{tier}"


async def declare_exchange(channel: AbstractChannel) -> AbstractExchange:
    return await channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)


async def declare_consumer_topology(channel: AbstractChannel, consumer: str, retry_tiers: int,
                                    delivery_limit: int, binding_key: str = "order.*") -> AbstractQueue:
    names = QueueNames(consumer)
    exchange = await declare_exchange(channel)
    await channel.declare_queue(names.dlq, durable=True)
    main = await channel.declare_queue(names.main, durable=True, arguments={
        "x-queue-type": "quorum",
        "x-delivery-limit": delivery_limit,
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": names.dlq,
    })
    await main.bind(exchange, routing_key=binding_key)
    for tier in range(retry_tiers):
        await channel.declare_queue(names.retry(tier), durable=True, arguments={
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": names.main,
        })
    return main
