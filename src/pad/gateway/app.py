"""Notification Gateway - stands in for an external provider (e-mail/SMS).

Contract: contracts/http/notification-gateway.yaml
  v1 POST /v1/notifications  Idempotency-Key optional (legacy)
  v2 POST /v2/notifications  Idempotency-Key required, nested recipient (breaking change -> new version)

Deadline: the caller sends X-Request-Timeout-Ms (its remaining budget). The work before COMMIT runs under
that budget; when it expires the operation is cancelled and rolled back -> 504 DEADLINE_EXCEEDED, no effect.

Fault injection (GATEWAY_FAULTS_ENABLED=true only): /admin/faults
  latencyMs           delay BEFORE commit (cancellable by deadline)
  loseNextResponses   N next successful requests: commit, then hold the response loseResponseDelayMs
                      (the caller times out -> result is ambiguous for it)
  unavailable         503 PROVIDER_UNAVAILABLE
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Literal

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from pad.common.config import Settings
from pad.common.db import create_pool, run_migration
from pad.common.logging import correlation_id_var, log, request_id_var, setup_logging

logger = logging.getLogger("pad.gateway")
DEFAULT_BUDGET_MS = 5000


class Faults(BaseModel):
    latencyMs: int = Field(default=0, ge=0)
    loseNextResponses: int = Field(default=0, ge=0)
    loseResponseDelayMs: int = Field(default=3000, ge=0)
    unavailable: bool = False


class SendV1(BaseModel):
    customerId: str = Field(min_length=1, max_length=64)
    channel: Literal["email", "sms"] = "email"
    template: str = Field(min_length=1, max_length=64)
    orderId: str | None = None


class Recipient(BaseModel):
    customerId: str = Field(min_length=1, max_length=64)
    channel: Literal["email", "sms", "push"]


class SendV2(BaseModel):
    recipient: Recipient
    template: str = Field(min_length=1, max_length=64)
    variables: dict[str, str] = Field(default_factory=dict)


def error(status: int, code: str, message: str, headers: dict | None = None) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message}}, headers=headers)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings.from_env(require_amqp=False)
    setup_logging("notification-gateway", settings.log_level)
    app.state.pool = await create_pool(settings.database_url)
    async with app.state.pool.connection() as conn:
        await run_migration(conn, "pad.gateway", "schema.sql")
    app.state.faults = Faults()
    app.state.faults_enabled = os.environ.get("GATEWAY_FAULTS_ENABLED", "false") == "true"
    log(logger, logging.INFO, "service_started", faultsEnabled=app.state.faults_enabled)
    yield
    await app.state.pool.close()


app = FastAPI(title="Notification Gateway", version="2.0.0", lifespan=lifespan)


@app.middleware("http")
async def context_middleware(request: Request, call_next):
    correlation_id_var.set(request.headers.get("X-Correlation-ID") or str(uuid.uuid4()))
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


def _hash(body: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


async def _send(request: Request, version: str, key: str | None, normalized: dict[str, Any],
                raw: dict[str, Any], timeout_header: str | None) -> JSONResponse:
    faults: Faults = request.app.state.faults
    budget_ms = int(timeout_header) if timeout_header and timeout_header.isdigit() else DEFAULT_BUDGET_MS
    if faults.unavailable:
        return error(503, "PROVIDER_UNAVAILABLE", "provider temporarily unavailable", {"Retry-After": "1"})
    h = _hash(raw)
    try:
        async with asyncio.timeout(budget_ms / 1000):
            if faults.latencyMs:
                await asyncio.sleep(faults.latencyMs / 1000)  # provider work; cancelled if the deadline passes
            async with request.app.state.pool.connection() as conn:
                async with conn.transaction():
                    cur = conn.cursor(row_factory=dict_row)
                    await cur.execute(
                        """INSERT INTO gateway.deliveries (delivery_id, idempotency_key, request_hash, api_version,
                               customer_id, channel, template, order_id, correlation_id)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                           ON CONFLICT (idempotency_key) DO NOTHING RETURNING *""",
                        (uuid.uuid4(), key, h, version, normalized["customerId"], normalized["channel"],
                         normalized["template"], normalized.get("orderId"), correlation_id_var.get()))
                    row = await cur.fetchone()
                    created = row is not None
                    if not created:
                        await cur.execute("SELECT * FROM gateway.deliveries WHERE idempotency_key = %s", (key,))
                        row = await cur.fetchone()
                        if row["request_hash"] != h:
                            return error(409, "IDEMPOTENCY_KEY_REUSED", "key already used with a different body")
    except TimeoutError:
        log(logger, logging.WARNING, "deadline_exceeded", budgetMs=budget_ms, outcome="cancelled_no_effect")
        return error(504, "DEADLINE_EXCEEDED", f"could not complete within {budget_ms} ms; operation not performed")

    log(logger, logging.INFO, "notification_sent" if created else "notification_replayed",
        deliveryId=str(row["delivery_id"]), apiVersion=version, outcome="created" if created else "replayed")
    if created and faults.loseNextResponses > 0:
        faults.loseNextResponses -= 1
        log(logger, logging.WARNING, "fault_injected_lost_response", deliveryId=str(row["delivery_id"]),
            delayMs=faults.loseResponseDelayMs, outcome="effect_committed_response_delayed")
        await asyncio.sleep(faults.loseResponseDelayMs / 1000)
    body = {"deliveryId": str(row["delivery_id"]), "status": "ACCEPTED", "apiVersion": row["api_version"],
            "createdAt": row["created_at"].isoformat().replace("+00:00", "Z")}
    return JSONResponse(status_code=201 if created else 200, content=body,
                        headers={"Idempotent-Replayed": "false" if created else "true"})


@app.post("/v1/notifications")
async def send_v1(body: SendV1, request: Request,
                  idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
                  timeout_ms: str | None = Header(default=None, alias="X-Request-Timeout-Ms")):
    raw = body.model_dump()
    return await _send(request, "v1", idempotency_key, raw, raw, timeout_ms)


@app.post("/v2/notifications")
async def send_v2(body: SendV2, request: Request,
                  idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
                  timeout_ms: str | None = Header(default=None, alias="X-Request-Timeout-Ms")):
    if not idempotency_key:
        return error(400, "MISSING_IDEMPOTENCY_KEY", "v2 requires the Idempotency-Key header")
    normalized = {"customerId": body.recipient.customerId, "channel": body.recipient.channel,
                  "template": body.template, "orderId": body.variables.get("orderId")}
    return await _send(request, "v2", idempotency_key, normalized, body.model_dump(), timeout_ms)


@app.get("/admin/faults")
async def get_faults(request: Request):
    if not request.app.state.faults_enabled:
        return error(404, "NOT_FOUND", "fault injection disabled")
    return request.app.state.faults.model_dump()


@app.put("/admin/faults")
async def set_faults(faults: Faults, request: Request):
    if not request.app.state.faults_enabled:
        return error(404, "NOT_FOUND", "fault injection disabled")
    request.app.state.faults = faults
    log(logger, logging.WARNING, "faults_configured", **faults.model_dump())
    return faults.model_dump()


@app.get("/health/live")
async def live():
    return {"status": "alive"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(1):
            async with request.app.state.pool.connection() as conn:
                await conn.execute("SELECT 1")
    except Exception:  # noqa: BLE001
        return JSONResponse(status_code=503, content={"status": "not_ready", "checks": {"database": "down"}})
    return {"status": "ready", "checks": {"database": "up"}}
