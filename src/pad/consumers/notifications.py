"""Consumer B - notifications: records one customer notification per order event."""
from __future__ import annotations

import asyncio
from typing import Any

from psycopg import AsyncConnection

from pad.consumers.runtime import ConsumerSpec, run


async def handle(conn: AsyncConnection, envelope: dict[str, Any]) -> str:
    p = envelope["payload"]
    kind = "ORDER_CONFIRMATION" if envelope["messageType"] == "order.created" else "ORDER_CANCELLATION"
    await conn.execute(
        "INSERT INTO notifications.sent (order_id, customer_id, kind, message_id) VALUES (%s, %s, %s, %s)",
        (p["orderId"], p.get("customerId"), kind, envelope["messageId"]),
    )
    return "applied"


SPEC = ConsumerSpec(name="notifications", db_schema="notifications", sql_package="pad.consumers",
                    sql_file="notifications.sql", handler=handle)

if __name__ == "__main__":
    asyncio.run(run(SPEC))
