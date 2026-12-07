from __future__ import annotations

import asyncio
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from pad.common.cache import RedisCache
from pad.common.config import Settings
from pad.common.db import create_pool, run_migration
from pad.common.logging import correlation_id_var, log, request_id_var, setup_logging
from pad.order_service import repository as repo
from pad.order_service.catalog_client import CatalogClient, CatalogConfig, CatalogUnavailable, UnknownSku
from pad.order_service.outbox import OutboxRelay

ORDER_CACHE_TTL_S = int(os.environ.get("ORDER_CACHE_TTL_S", "30"))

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
    cache = RedisCache(os.environ.get("REDIS_URL", "redis://localhost:6380/0"))
    catalog = CatalogClient(CatalogConfig(
        base_url=os.environ.get("CATALOG_URL", "http://localhost:8001"),
        resilience=os.environ.get("RESILIENCE_MODE", "on") != "off",
        attempt_timeout_ms=int(os.environ.get("CATALOG_TIMEOUT_MS", "300")),
        max_attempts=int(os.environ.get("CATALOG_MAX_ATTEMPTS", "2")),
        fresh_ttl_s=int(os.environ.get("CATALOG_CACHE_TTL_S", "30")),
        breaker_threshold=int(os.environ.get("BREAKER_FAILURE_THRESHOLD", "5")),
        breaker_open_s=float(os.environ.get("BREAKER_OPEN_SECONDS", "5")),
        max_concurrency=int(os.environ.get("CATALOG_MAX_CONCURRENCY", "20")),
    ), cache)
    app.state.pool, app.state.relay, app.state.cache, app.state.catalog = pool, relay, cache, catalog
    log(logger, logging.INFO, "service_started", resilience=catalog.config.resilience)
    yield
    await relay.stop()
    await catalog.close()
    await cache.close()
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
    raw = body.model_dump()
    # a replay must not depend on the catalog: answer it from our own state first
    async with request.app.state.pool.connection() as conn:
        existing = await repo.find_by_key(conn, idempotency_key)
    if existing is not None:
        if existing["request_hash"] != repo.request_hash(raw):
            return error(409, "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key was already used with a different body")
        log(logger, logging.INFO, "order_create_replayed", orderId=str(existing["order_id"]), outcome="replayed")
        return JSONResponse(status_code=200, content=repo.to_api(existing))

    started = time.perf_counter()
    try:
        products = await request.app.state.catalog.get_products([i["sku"] for i in raw["items"]])
    except UnknownSku as exc:
        return error(422, "UNKNOWN_SKU", f"sku {exc} does not exist")
    except CatalogUnavailable as exc:
        log(logger, logging.WARNING, "order_rejected", reason=exc.reason, outcome="catalog_unavailable",
            durationMs=round((time.perf_counter() - started) * 1000, 1))
        return JSONResponse(status_code=503, headers={"Retry-After": "2"},
                            content={"error": {"code": "CATALOG_UNAVAILABLE",
                                               "message": f"prices unavailable ({exc.reason}); retry with the same Idempotency-Key"}})
    unavailable = [s for s, p in products.items() if not p["available"]]
    if unavailable:
        return error(422, "SKU_UNAVAILABLE", f"not available: {', '.join(unavailable)}")
    priced = [{**i, "unitPriceCents": products[i["sku"]]["priceCents"]} for i in raw["items"]]
    total = sum(i["unitPriceCents"] * i["quantity"] for i in priced)
    sources = sorted({p["source"] for p in products.values()})
    try:
        async with request.app.state.pool.connection() as conn:
            result = await repo.create_order(conn, idempotency_key, raw, correlation_id_var.get(), priced, total)
    except repo.IdempotencyConflict:
        return error(409, "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key was already used with a different body")
    order = repo.to_api(result.order)
    log(logger, logging.INFO, "order_created" if result.created else "order_create_replayed",
        orderId=order["orderId"], outcome="created" if result.created else "replayed", priceSource=sources,
        catalogMs=round((time.perf_counter() - started) * 1000, 1))
    return JSONResponse(status_code=201 if result.created else 200, content=order,
                        headers={"X-Price-Source": ",".join(sources)})


@app.get("/v1/orders/{order_id}")
async def get_order(order_id: uuid.UUID, request: Request):
    """Cache-aside, TTL ORDER_CACHE_TTL_S; invalidated after every state change of the order."""
    key = f"order:{order_id}"
    cached = await request.app.state.cache.get(key)
    if cached is not None:
        return JSONResponse(content=cached, headers={"X-Cache": "HIT"})
    try:
        async with request.app.state.pool.connection() as conn:
            row = await repo.get_order(conn, order_id)
    except repo.OrderNotFound:
        return error(404, "ORDER_NOT_FOUND", f"order {order_id} not found")
    order = repo.to_api(row)
    await request.app.state.cache.set(key, order, ORDER_CACHE_TTL_S)
    return JSONResponse(content=order, headers={"X-Cache": "MISS"})


@app.post("/v1/orders/{order_id}/cancel")
async def cancel_order(order_id: uuid.UUID, request: Request):
    try:
        async with request.app.state.pool.connection() as conn:
            row, changed = await repo.cancel_order(conn, order_id, correlation_id_var.get())
    except repo.OrderNotFound:
        return error(404, "ORDER_NOT_FOUND", f"order {order_id} not found")
    await request.app.state.cache.delete(f"order:{order_id}")  # invalidate AFTER commit
    log(logger, logging.INFO, "order_cancelled" if changed else "order_cancel_noop", orderId=str(order_id))
    return repo.to_api(row)


@app.get("/health/live")
async def live():
    return {"status": "alive"}


@app.get("/health/ready")
async def ready(request: Request):
    """503 only when this instance cannot do its core job (database). Broker, cache and catalog problems
    are reported as 'degraded' but keep the instance in rotation: orders are still accepted (outbox) and
    read (DB), so taking it out of the load balancer would make things worse."""
    checks = {"database": "up", "broker": "up" if request.app.state.relay.broker_connected else "down"}
    try:
        async with asyncio.timeout(1):
            async with request.app.state.pool.connection() as conn:
                await conn.execute("SELECT 1")
    except Exception:  # noqa: BLE001
        checks["database"] = "down"
    checks["cache"] = "up" if await request.app.state.cache.ping() else "down"
    breaker = request.app.state.catalog.breaker.state
    checks["catalog"] = {"closed": "up", "half_open": "recovering", "open": "down"}[breaker]
    if checks["database"] == "down":
        status, code = "not_ready", 503
    elif any(v != "up" for v in checks.values()):
        status, code = "degraded", 200
    else:
        status, code = "ready", 200
    return JSONResponse(status_code=code, content={"status": status, "checks": checks})


@app.get("/internal/stats")
async def stats(request: Request):
    catalog = request.app.state.catalog
    return {"instance": os.environ.get("HOSTNAME", "local"), "resilience": catalog.config.resilience,
            "breaker": catalog.breaker.state, "bulkheadInUse": catalog.bulkhead.in_use,
            "catalog": catalog.stats.counters}
