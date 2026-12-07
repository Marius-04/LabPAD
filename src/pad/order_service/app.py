from __future__ import annotations

import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from pad.common.config import Settings
from pad.common.db import create_pool, run_migration
from pad.common.logging import correlation_id_var, log, request_id_var, setup_logging
from pad.order_service import repository as repo
from pad.order_service.outbox import OutboxRelay

logger = logging.getLogger("pad.order_service")


class OrderItem(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    quantity: int = Field(ge=1, le=1000)


class CreateOrderRequest(BaseModel):
    customerId: str = Field(min_length=1, max_length=64)
    items: list[OrderItem] = Field(min_length=1, max_length=50)


def error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message}})


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings.from_env()
    setup_logging("order-service", settings.log_level)
    pool = await create_pool(settings.database_url)
    async with pool.connection() as conn:
        await run_migration(conn, "pad.order_service", "schema.sql")
    relay = OutboxRelay(pool, settings.amqp_url, settings.outbox_poll_interval_ms, settings.outbox_batch_size)
    await relay.start()
    app.state.pool, app.state.relay = pool, relay
    log(logger, logging.INFO, "service_started")
    yield
    await relay.stop()
    await pool.close()
    log(logger, logging.INFO, "service_stopped")


app = FastAPI(title="Order Service", version="1.0.0", lifespan=lifespan)


@app.middleware("http")
async def correlation_middleware(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-ID") or str(uuid.uuid4())
    correlation_id_var.set(correlation_id[:128])
    request_id_var.set(request.headers.get("Idempotency-Key"))
    started = time.perf_counter()
    response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id_var.get()
    if not request.url.path.startswith("/health"):
        log(logger, logging.INFO, "http_request", method=request.method, path=request.url.path,
            status=response.status_code, durationMs=round((time.perf_counter() - started) * 1000, 1))
    return response


@app.exception_handler(RequestValidationError)
async def validation_handler(_: Request, exc: RequestValidationError):
    first = exc.errors()[0]
    return error(422, "VALIDATION_FAILED", f"{'.'.join(str(p) for p in first['loc'])}: {first['msg']}")


@app.post("/v1/orders")
async def create_order(body: CreateOrderRequest, request: Request,
                       idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    if not idempotency_key or not (8 <= len(idempotency_key) <= 128):
        return error(400, "MISSING_IDEMPOTENCY_KEY", "header Idempotency-Key (8..128 chars) is required")
    try:
        async with request.app.state.pool.connection() as conn:
            result = await repo.create_order(conn, idempotency_key, body.model_dump(), correlation_id_var.get())
    except repo.IdempotencyConflict:
        return error(409, "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key was already used with a different body")
    order = repo.to_api(result.order)
    log(logger, logging.INFO, "order_created" if result.created else "order_create_replayed",
        orderId=order["orderId"], outcome="created" if result.created else "replayed")
    return JSONResponse(status_code=201 if result.created else 200, content=order)


@app.get("/v1/orders/{order_id}")
async def get_order(order_id: uuid.UUID, request: Request):
    try:
        async with request.app.state.pool.connection() as conn:
            row = await repo.get_order(conn, order_id)
    except repo.OrderNotFound:
        return error(404, "ORDER_NOT_FOUND", f"order {order_id} not found")
    return repo.to_api(row)


@app.post("/v1/orders/{order_id}/cancel")
async def cancel_order(order_id: uuid.UUID, request: Request):
    try:
        async with request.app.state.pool.connection() as conn:
            row, changed = await repo.cancel_order(conn, order_id, correlation_id_var.get())
    except repo.OrderNotFound:
        return error(404, "ORDER_NOT_FOUND", f"order {order_id} not found")
    log(logger, logging.INFO, "order_cancelled" if changed else "order_cancel_noop", orderId=str(order_id))
    return repo.to_api(row)


@app.get("/health/live")
async def live():
    return {"status": "alive"}


@app.get("/health/ready")
async def ready(request: Request):
    checks = {"database": "up", "broker": "up" if request.app.state.relay.broker_connected else "down"}
    try:
        async with asyncio.timeout(1):
            async with request.app.state.pool.connection() as conn:
                await conn.execute("SELECT 1")
    except Exception:  # noqa: BLE001
        checks["database"] = "down"
    ok = all(v == "up" for v in checks.values())
    return JSONResponse(status_code=200 if ok else 503, content={"status": "ready" if ok else "degraded", "checks": checks})
