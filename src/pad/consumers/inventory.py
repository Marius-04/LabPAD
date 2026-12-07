"""Consumer A - inventory: reserves stock on order.created, releases it on order.cancelled."""
from __future__ import annotations

import asyncio
from typing import Any

from psycopg import AsyncConnection

from pad.consumers.runtime import ConsumerSpec, run


async def handle(conn: AsyncConnection, envelope: dict[str, Any]) -> str:
    p = envelope["payload"]
    order_id, version = p["orderId"], p["orderVersion"]
    cur = await conn.execute("SELECT last_version FROM inventory.order_state WHERE order_id = %s FOR UPDATE", (order_id,))
    row = await cur.fetchone()
    if row is not None and version <= row[0]:
        return "stale_skipped"  # an equal/newer version was already applied (out-of-order delivery)

    if envelope["messageType"] == "order.created":
        for item in p["items"]:
            await conn.execute(
                "INSERT INTO inventory.reservations (order_id, sku, quantity, status, message_id) VALUES (%s, %s, %s, 'RESERVED', %s)",
                (order_id, item["sku"], item["quantity"], envelope["messageId"]),
            )
        status = "RESERVED"
    else:  # order.cancelled
        await conn.execute("UPDATE inventory.reservations SET status = 'RELEASED' WHERE order_id = %s", (order_id,))
        status = "CANCELLED"

    await conn.execute(
        """INSERT INTO inventory.order_state (order_id, last_version, status) VALUES (%s, %s, %s)
           ON CONFLICT (order_id) DO UPDATE SET last_version = EXCLUDED.last_version, status = EXCLUDED.status, updated_at = now()""",
        (order_id, version, status),
    )
    return "applied"


SPEC = ConsumerSpec(health_port=8081, name="inventory", db_schema="inventory", sql_package="pad.consumers",
                    sql_file="inventory.sql", handler=handle)

if __name__ == "__main__":
    asyncio.run(run(SPEC))
