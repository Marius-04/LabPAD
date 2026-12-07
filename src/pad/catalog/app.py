"""Catalog Service - product prices (increment 3). Read-only, safe to retry and to cache.

Runs as several replicas behind nginx. Server-side capacity is limited (CATALOG_WORKERS concurrent
lookups) so that an injected slowdown produces real queueing under load, like a saturated backend.

Fault injection (CATALOG_FAULTS_ENABLED=true): PUT /admin/faults stores {latencyMs, errorRate, unavailable}
in Redis so that every replica applies it.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import socket
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from pad.common.config import Settings
from pad.common.db import create_pool, run_migration
from pad.common.logging import correlation_id_var, log, setup_logging

logger = logging.getLogger("pad.catalog")
FAULTS_KEY = "faults:catalog"
INSTANCE = socket.gethostname()


class Faults(BaseModel):
    latencyMs: int = Field(default=0, ge=0)
    errorRate: float = Field(default=0.0, ge=0, le=1)
    unavailable: bool = False


def error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message}})


@asynccontextmanager
async def lifespan(app: FastAPI):
    import redis.asyncio as redis
    settings = Settings.from_env(require_amqp=False)
    setup_logging("catalog", settings.log_level)
    app.state.pool = await create_pool(settings.database_url, max_size=10)
    async with app.state.pool.connection() as conn:
        await run_migration(conn, "pad.catalog", "schema.sql")
    app.state.redis = redis.from_url(os.environ.get("REDIS_URL", "redis://localhost:6380/0"),
                                     socket_timeout=0.1, socket_connect_timeout=0.1)
    app.state.workers = asyncio.Semaphore(int(os.environ.get("CATALOG_WORKERS", "8")))
    app.state.faults_enabled = os.environ.get("CATALOG_FAULTS_ENABLED", "false") == "true"
    app.state.faults_cache = (0.0, Faults())
    log(logger, logging.INFO, "service_started", instance=INSTANCE)
    yield
    await app.state.redis.aclose()
    await app.state.pool.close()


app = FastAPI(title="Catalog Service", version="1.0.0", lifespan=lifespan)


async def current_faults(request: Request) -> Faults:
    """Read at most every 250 ms - keeps the per-request cost negligible."""
    fetched_at, faults = request.app.state.faults_cache
    if time.monotonic() - fetched_at < 0.25:
        return faults
    try:
        raw = await request.app.state.redis.get(FAULTS_KEY)
        faults = Faults.model_validate(json.loads(raw)) if raw else Faults()
    except Exception:  # noqa: BLE001 - no Redis -> no faults
        faults = Faults()
    request.app.state.faults_cache = (time.monotonic(), faults)
    return faults


@app.middleware("http")
async def context_middleware(request: Request, call_next):
    correlation_id_var.set(request.headers.get("X-Correlation-ID") or str(uuid.uuid4()))
    response = await call_next(request)
    response.headers["X-Served-By"] = INSTANCE
    return response


@app.get("/v1/products/{sku}")
async def get_product(sku: str, request: Request):
    faults = await current_faults(request)
    if faults.unavailable:
        return error(503, "CATALOG_UNAVAILABLE", "catalog temporarily unavailable")
    if faults.errorRate and random.random() < faults.errorRate:
        return error(500, "INTERNAL", "injected error")
    started = time.perf_counter()
    timeout_header = request.headers.get("X-Request-Timeout-Ms", "")
    budget_s = int(timeout_header) / 1000 if timeout_header.isdigit() else None
    try:
        # deadline propagation: work the caller has already given up on is dropped (load shedding),
        # otherwise abandoned requests keep the workers busy long after the caller timed out
        async with asyncio.timeout(budget_s):
            async with request.app.state.workers:  # limited capacity: excess requests queue here
                if faults.latencyMs:
                    await asyncio.sleep(faults.latencyMs / 1000)
                async with request.app.state.pool.connection() as conn:
                    cur = await conn.execute(
                        "SELECT sku, name, price_cents, available FROM catalog.products WHERE sku = %s", (sku,))
                    row = await cur.fetchone()
    except TimeoutError:
        log(logger, logging.WARNING, "deadline_exceeded", sku=sku, budgetMs=timeout_header, outcome="shed")
        return error(504, "DEADLINE_EXCEEDED", "caller's deadline passed before the lookup completed")
    duration = round((time.perf_counter() - started) * 1000, 1)
    if duration > 500:
        log(logger, logging.WARNING, "slow_lookup", sku=sku, durationMs=duration, instance=INSTANCE)
    if row is None:
        return error(404, "UNKNOWN_SKU", f"sku {sku} not found")
    return {"sku": row[0], "name": row[1], "priceCents": row[2], "available": row[3]}


@app.put("/admin/faults")
async def set_faults(faults: Faults, request: Request):
    if not request.app.state.faults_enabled:
        return error(404, "NOT_FOUND", "fault injection disabled")
    await request.app.state.redis.set(FAULTS_KEY, faults.model_dump_json())
    request.app.state.faults_cache = (0.0, faults)
    log(logger, logging.WARNING, "faults_configured", **faults.model_dump())
    return faults.model_dump()


@app.get("/health/live")
async def live():
    return {"status": "alive", "instance": INSTANCE}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(1):
            async with request.app.state.pool.connection() as conn:
                await conn.execute("SELECT 1")
    except Exception:  # noqa: BLE001
        return JSONResponse(status_code=503, content={"status": "not_ready", "checks": {"database": "down"}})
    return {"status": "ready", "instance": INSTANCE, "checks": {"database": "up"}}
