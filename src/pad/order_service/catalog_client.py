"""Catalog client used by the Order Service to price order lines (increment 3).

RESILIENCE_MODE=on (default):
  fresh cache (TTL) -> circuit breaker -> bulkhead -> HTTP with per-attempt timeout, 2 attempts, backoff+jitter
  on failure: serve the last known price (stale copy, long TTL) if any, else CatalogUnavailable (fast 503)
RESILIENCE_MODE=off (baseline for measurements): no cache, no breaker, no bulkhead, one long-timeout call.
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field

import httpx

from pad.common.cache import Cache
from pad.common.logging import correlation_id_var, log
from pad.common.resilience import Bulkhead, BulkheadFullError, CircuitBreaker

logger = logging.getLogger("pad.catalog_client")


class UnknownSku(Exception):
    pass


class CatalogUnavailable(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class CatalogConfig:
    base_url: str
    resilience: bool = True
    attempt_timeout_ms: int = 300
    max_attempts: int = 2
    backoff_ms: int = 50
    fresh_ttl_s: int = 30
    stale_ttl_s: int = 3600
    breaker_threshold: int = 5
    breaker_open_s: float = 5.0
    max_concurrency: int = 20
    unprotected_timeout_ms: int = 10000


@dataclass
class Stats:
    counters: dict[str, int] = field(default_factory=dict)

    def inc(self, key: str) -> None:
        self.counters[key] = self.counters.get(key, 0) + 1


class CatalogClient:
    def __init__(self, config: CatalogConfig, cache: Cache, transport: httpx.AsyncBaseTransport | None = None):
        self.config = config
        self.cache = cache
        self.http = httpx.AsyncClient(base_url=config.base_url, transport=transport,
                                      limits=httpx.Limits(max_connections=200, max_keepalive_connections=50))
        self.breaker = CircuitBreaker("catalog", config.breaker_threshold, config.breaker_open_s)
        self.bulkhead = Bulkhead("catalog", config.max_concurrency)
        self.stats = Stats()

    async def close(self) -> None:
        await self.http.aclose()

    async def get_products(self, skus: list[str]) -> dict[str, dict]:
        unique = list(dict.fromkeys(skus))
        results = await asyncio.gather(*(self.get_product(s) for s in unique))
        return dict(zip(unique, results))

    async def get_product(self, sku: str) -> dict:
        if not self.config.resilience:
            self.stats.inc("origin_unprotected")
            return {**await self._fetch_once(sku, self.config.unprotected_timeout_ms), "source": "origin"}

        fresh = await self.cache.get(f"catalog:fresh:{sku}")
        if fresh is not None:
            self.stats.inc("cache_hit")
            return {**fresh, "source": "cache"}
        self.stats.inc("cache_miss")

        if not self.breaker.allow():
            self.stats.inc("short_circuited")
            return await self._fallback(sku, "CIRCUIT_OPEN")
        try:
            async with self.bulkhead.slot():
                product = await self._fetch_with_retry(sku)
        except UnknownSku:
            self.breaker.record_success()  # the dependency answered correctly
            raise
        except BulkheadFullError:
            self.stats.inc("bulkhead_rejected")
            return await self._fallback(sku, "BULKHEAD_FULL")
        except CatalogUnavailable as exc:
            self.breaker.record_failure()
            return await self._fallback(sku, exc.reason)
        self.breaker.record_success()
        await self.cache.set(f"catalog:fresh:{sku}", product, self.config.fresh_ttl_s)
        await self.cache.set(f"catalog:stale:{sku}", product, self.config.stale_ttl_s)
        return {**product, "source": "origin"}

    async def _fallback(self, sku: str, reason: str) -> dict:
        stale = await self.cache.get(f"catalog:stale:{sku}")
        if stale is not None:
            self.stats.inc("stale_served")
            log(logger, logging.WARNING, "catalog_fallback", sku=sku, reason=reason, outcome="stale_price")
            return {**stale, "source": "stale"}
        self.stats.inc("unavailable")
        log(logger, logging.WARNING, "catalog_fallback", sku=sku, reason=reason, outcome="fail_fast")
        raise CatalogUnavailable(reason)

    async def _fetch_with_retry(self, sku: str) -> dict:
        last = "no attempt"
        for attempt in range(1, self.config.max_attempts + 1):
            try:
                return await self._fetch_once(sku, self.config.attempt_timeout_ms)
            except CatalogUnavailable as exc:
                last = exc.reason
                if attempt < self.config.max_attempts:
                    delay = self.config.backoff_ms * (2 ** (attempt - 1)) * random.uniform(0.5, 1.5)
                    await asyncio.sleep(delay / 1000)
        raise CatalogUnavailable(last)

    async def _fetch_once(self, sku: str, timeout_ms: int) -> dict:
        started = time.perf_counter()
        headers = {"X-Correlation-ID": correlation_id_var.get() or "", "X-Request-Timeout-Ms": str(timeout_ms)}
        try:
            r = await self.http.get(f"/v1/products/{sku}", headers=headers, timeout=timeout_ms / 1000)
        except httpx.TimeoutException:
            self.stats.inc("timeout")
            log(logger, logging.WARNING, "catalog_call", sku=sku, outcome="timeout", timeoutMs=timeout_ms,
                durationMs=round((time.perf_counter() - started) * 1000, 1))
            raise CatalogUnavailable("TIMEOUT") from None
        except httpx.TransportError as exc:
            self.stats.inc("connection_error")
            raise CatalogUnavailable(f"CONNECTION_ERROR: {type(exc).__name__}") from None
        if r.status_code == 404:
            raise UnknownSku(sku)
        if r.status_code != 200:
            self.stats.inc("http_error")
            raise CatalogUnavailable(f"HTTP_{r.status_code}")
        data = r.json()
        return {"sku": data["sku"], "priceCents": data["priceCents"], "available": data.get("available", True)}
