"""HTTP client for the Notification Gateway (increment 2).

Policy (see docs/lab2/adr/0002-*.md):
  * every call has a deadline: per-attempt timeout AND a total budget for all attempts;
    the remaining budget is sent as X-Request-Timeout-Ms so the server can cancel work it cannot finish;
  * Idempotency-Key = stable key derived from the messageId -> a retry after an ambiguous outcome
    (timeout, connection reset, 5xx) cannot create a second delivery;
  * retry only on retryable outcomes (timeout, connection error, 502/503/504) with backoff + jitter;
    4xx are permanent;
  * version fallback: prefer v2, fall back to v1 if the server does not offer v2 (404);
  * mode "naive" (demo only): no Idempotency-Key, retries anyway -> shows the duplicate it causes.
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass

import httpx

from pad.common.errors import PermanentError, TransientError
from pad.common.logging import log

logger = logging.getLogger("pad.gateway_client")
RETRYABLE_STATUS = {502, 503, 504}


@dataclass(frozen=True)
class GatewayConfig:
    base_url: str
    attempt_timeout_ms: int = 800
    total_budget_ms: int = 3000
    max_attempts: int = 3
    backoff_ms: int = 100
    api_version: str = "v2"
    mode: str = "safe"  # safe | naive


@dataclass
class SendResult:
    delivery_id: str
    replayed: bool
    api_version: str
    attempts: int


class GatewayClient:
    def __init__(self, config: GatewayConfig, transport: httpx.AsyncBaseTransport | None = None):
        self.config = config
        self.api_version = config.api_version
        self._http = httpx.AsyncClient(base_url=config.base_url, transport=transport)

    async def close(self) -> None:
        await self._http.aclose()

    def build_request(self, version: str, customer_id: str, template: str, order_id: str) -> tuple[str, dict]:
        if version == "v2":
            return "/v2/notifications", {"recipient": {"customerId": customer_id, "channel": "email"},
                                         "template": template, "variables": {"orderId": order_id}}
        return "/v1/notifications", {"customerId": customer_id, "channel": "email", "template": template,
                                     "orderId": order_id}

    async def send(self, *, idempotency_key: str, customer_id: str, template: str, order_id: str,
                   correlation_id: str) -> SendResult:
        cfg = self.config
        deadline = time.monotonic() + cfg.total_budget_ms / 1000
        last_error = "no attempt made"
        for attempt in range(1, cfg.max_attempts + 1):
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms < 50:
                break
            timeout_ms = min(cfg.attempt_timeout_ms, remaining_ms)
            headers = {"X-Correlation-ID": correlation_id, "X-Request-Timeout-Ms": str(timeout_ms)}
            if cfg.mode == "safe":
                headers["Idempotency-Key"] = idempotency_key
            path, body = self.build_request(self.api_version, customer_id, template, order_id)
            started = time.perf_counter()
            fields = {"attempt": attempt, "apiVersion": self.api_version, "timeoutMs": timeout_ms}
            try:
                r = await self._http.post(path, json=body, headers=headers, timeout=timeout_ms / 1000)
            except httpx.TimeoutException:
                last_error = f"timeout after {timeout_ms} ms (outcome unknown)"
                log(logger, logging.WARNING, "gateway_call", outcome="timeout_ambiguous",
                    durationMs=self._ms(started), **fields)
            except httpx.TransportError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                log(logger, logging.WARNING, "gateway_call", outcome="connection_error", error=last_error,
                    durationMs=self._ms(started), **fields)
            else:
                ms = self._ms(started)
                if r.status_code in (200, 201):
                    data = r.json()  # tolerant reader: only the fields we need
                    replayed = r.headers.get("Idempotent-Replayed") == "true"
                    log(logger, logging.INFO, "gateway_call", outcome="replayed" if replayed else "sent",
                        status=r.status_code, deliveryId=data["deliveryId"], durationMs=ms, **fields)
                    return SendResult(data["deliveryId"], replayed, data.get("apiVersion", self.api_version), attempt)
                if r.status_code == 404 and self.api_version == "v2":
                    log(logger, logging.WARNING, "gateway_version_fallback", fromVersion="v2", toVersion="v1",
                        status=404, durationMs=ms, **fields)
                    self.api_version = "v1"
                    continue  # not a failed attempt against the dependency
                code = self._error_code(r)
                if r.status_code not in RETRYABLE_STATUS:
                    log(logger, logging.ERROR, "gateway_call", outcome="rejected", status=r.status_code,
                        errorCode=code, durationMs=ms, **fields)
                    raise PermanentError(f"GATEWAY_{code}", f"gateway rejected request: {r.status_code} {code}")
                last_error = f"{r.status_code} {code}"
                log(logger, logging.WARNING, "gateway_call", outcome="retryable_error", status=r.status_code,
                    errorCode=code, durationMs=ms, **fields)
            if attempt < cfg.max_attempts:
                await asyncio.sleep(cfg.backoff_ms * (2 ** (attempt - 1)) * random.uniform(0.5, 1.5) / 1000)
        raise TransientError("GATEWAY_UNAVAILABLE", f"gateway call failed within budget: {last_error}")

    @staticmethod
    def _error_code(r: httpx.Response) -> str:
        try:
            return r.json()["error"]["code"]
        except Exception:  # noqa: BLE001
            return "UNKNOWN"

    @staticmethod
    def _ms(started: float) -> float:
        return round((time.perf_counter() - started) * 1000, 1)
