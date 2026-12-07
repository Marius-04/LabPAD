from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from pad.common.envelope import new_envelope


class IdempotencyConflict(Exception):
    pass


class OrderNotFound(Exception):
    pass


@dataclass
class CreateResult:
    order: dict[str, Any]
    created: bool


def request_hash(body: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def to_api(row: dict[str, Any]) -> dict[str, Any]:
    out = {
        "orderId": str(row["order_id"]),
        "status": row["status"],
        "version": row["version"],
        "customerId": row["customer_id"],
        "items": row["items"],
        "createdAt": row["created_at"].isoformat().replace("+00:00", "Z"),
    }
    if row.get("total_cents") is not None:
        out["totalCents"] = row["total_cents"]
    return out


async def find_by_key(conn: AsyncConnection, idempotency_key: str) -> dict[str, Any] | None:
    cur = conn.cursor(row_factory=dict_row)
    await cur.execute("SELECT * FROM orders.orders WHERE idempotency_key = %s", (idempotency_key,))
    return await cur.fetchone()


async def _enqueue(conn: AsyncConnection, envelope: dict[str, Any]) -> None:
    await conn.execute(
        "INSERT INTO orders.outbox (message_id, routing_key, correlation_id, body) VALUES (%s, %s, %s, %s)",
        (envelope["messageId"], envelope["messageType"], envelope["correlationId"], Jsonb(envelope)),
    )


async def create_order(conn: AsyncConnection, idempotency_key: str, body: dict[str, Any],
                       correlation_id: str, priced_items: list[dict[str, Any]] | None = None,
                       total_cents: int | None = None) -> CreateResult:
    """State change and outbox row are committed atomically; a replay with the same key returns the stored order.
    The request hash covers the client's body only (prices are server-side data)."""
    h = request_hash(body)
    items = priced_items or body["items"]
    order_id = uuid.uuid4()
    async with conn.transaction():
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute(
            """INSERT INTO orders.orders (order_id, idempotency_key, request_hash, customer_id, items, status, version,
                                          correlation_id, total_cents)
               VALUES (%s, %s, %s, %s, %s, 'CREATED', 1, %s, %s)
               ON CONFLICT (idempotency_key) DO NOTHING
               RETURNING *""",
            (order_id, idempotency_key, h, body["customerId"], Jsonb(items), correlation_id, total_cents),
        )
        row = await cur.fetchone()
        if row is not None:
            payload = {"orderId": str(order_id), "orderVersion": 1, "customerId": body["customerId"], "items": items}
            if total_cents is not None:
                payload["totalCents"] = total_cents  # additive optional field: still schemaVersion 1
            await _enqueue(conn, new_envelope("order.created", payload, correlation_id))
            return CreateResult(row, created=True)

        await cur.execute("SELECT * FROM orders.orders WHERE idempotency_key = %s", (idempotency_key,))
        existing = await cur.fetchone()
        if existing["request_hash"] != h:
            raise IdempotencyConflict(idempotency_key)
        return CreateResult(existing, created=False)


async def get_order(conn: AsyncConnection, order_id: uuid.UUID) -> dict[str, Any]:
    cur = conn.cursor(row_factory=dict_row)
    await cur.execute("SELECT * FROM orders.orders WHERE order_id = %s", (order_id,))
    row = await cur.fetchone()
    if row is None:
        raise OrderNotFound(str(order_id))
    return row


async def cancel_order(conn: AsyncConnection, order_id: uuid.UUID, correlation_id: str) -> tuple[dict[str, Any], bool]:
    async with conn.transaction():
        cur = conn.cursor(row_factory=dict_row)
        await cur.execute("SELECT * FROM orders.orders WHERE order_id = %s FOR UPDATE", (order_id,))
        row = await cur.fetchone()
        if row is None:
            raise OrderNotFound(str(order_id))
        if row["status"] == "CANCELLED":
            return row, False
        await cur.execute(
            """UPDATE orders.orders SET status = 'CANCELLED', version = version + 1, updated_at = now()
               WHERE order_id = %s RETURNING *""",
            (order_id,),
        )
        row = await cur.fetchone()
        await _enqueue(conn, new_envelope("order.cancelled", {
            "orderId": str(order_id), "orderVersion": row["version"],
        }, correlation_id))
        return row, True
