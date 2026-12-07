"""Consumer B - notifications: asks the external Notification Gateway to notify the customer
and records the delivery locally.

The remote call happens inside the consumer's DB transaction. If the call succeeds but the commit
(or the ACK) is lost, the redelivery calls the gateway again with the SAME Idempotency-Key, which
returns the original delivery instead of sending a second notification."""
from __future__ import annotations

import asyncio
import os
from typing import Any

from psycopg import AsyncConnection

from pad.consumers.gateway_client import GatewayClient, GatewayConfig
from pad.consumers.runtime import ConsumerSpec, run

_client: GatewayClient | None = None


def client() -> GatewayClient:
    global _client
    if _client is None:
        _client = GatewayClient(GatewayConfig(
            base_url=os.environ["GATEWAY_URL"],
            attempt_timeout_ms=int(os.environ.get("GATEWAY_ATTEMPT_TIMEOUT_MS", "800")),
            total_budget_ms=int(os.environ.get("GATEWAY_TOTAL_BUDGET_MS", "3000")),
            max_attempts=int(os.environ.get("GATEWAY_MAX_ATTEMPTS", "3")),
            api_version=os.environ.get("GATEWAY_API_VERSION", "v2"),
            mode=os.environ.get("GATEWAY_CLIENT_MODE", "safe"),
        ))
    return _client


async def handle(conn: AsyncConnection, envelope: dict[str, Any]) -> str:
    p = envelope["payload"]
    kind = "ORDER_CONFIRMATION" if envelope["messageType"] == "order.created" else "ORDER_CANCELLATION"
    result = await client().send(
        idempotency_key=f"notif-{envelope['messageId']}",
        customer_id=p.get("customerId") or "unknown",
        template=kind,
        order_id=p["orderId"],
        correlation_id=envelope["correlationId"],
    )
    await conn.execute(
        """INSERT INTO notifications.sent (order_id, customer_id, kind, message_id, gateway_delivery_id, gateway_replayed)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        (p["orderId"], p.get("customerId"), kind, envelope["messageId"], result.delivery_id, result.replayed),
    )
    return "applied"


SPEC = ConsumerSpec(health_port=8082, name="notifications", db_schema="notifications", sql_package="pad.consumers",
                    sql_file="notifications.sql", handler=handle)

if __name__ == "__main__":
    asyncio.run(run(SPEC))
