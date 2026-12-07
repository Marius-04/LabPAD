import asyncio

import httpx
import pytest

from pad.common.cache import MemoryCache
from pad.common.resilience import Bulkhead, BulkheadFullError, CircuitBreaker
from pad.order_service.catalog_client import CatalogClient, CatalogConfig, CatalogUnavailable, UnknownSku


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


# ---------------- circuit breaker ----------------
def test_breaker_opens_after_threshold_and_short_circuits():
    clock = Clock()
    b = CircuitBreaker("x", failure_threshold=3, open_seconds=5, clock=clock)
    for _ in range(2):
        assert b.allow()
        b.record_failure()
    assert b.state == "closed"
    b.allow()
    b.record_failure()
    assert b.state == "open" and not b.allow()


def test_breaker_half_open_allows_single_probe_then_closes():
    clock = Clock()
    b = CircuitBreaker("x", failure_threshold=1, open_seconds=5, clock=clock)
    b.allow(); b.record_failure()
    clock.t = 5.1
    assert b.allow() and b.state == "half_open"
    assert not b.allow()  # only one probe at a time
    b.record_success()
    assert b.state == "closed" and b.allow()


def test_breaker_failed_probe_reopens():
    clock = Clock()
    b = CircuitBreaker("x", failure_threshold=1, open_seconds=5, clock=clock)
    b.allow(); b.record_failure()
    clock.t = 6
    b.allow(); b.record_failure()
    assert b.state == "open"
    clock.t = 7
    assert not b.allow()


def test_success_resets_consecutive_failures():
    b = CircuitBreaker("x", failure_threshold=3)
    b.record_failure(); b.record_failure(); b.record_success(); b.record_failure(); b.record_failure()
    assert b.state == "closed"


# ---------------- bulkhead ----------------
async def test_bulkhead_rejects_when_full_instead_of_queueing():
    bh = Bulkhead("x", max_concurrent=2, acquire_timeout_ms=20)
    release = asyncio.Event()

    async def hold():
        async with bh.slot():
            await release.wait()

    tasks = [asyncio.create_task(hold()) for _ in range(2)]
    await asyncio.sleep(0.01)
    assert bh.in_use == 2
    with pytest.raises(BulkheadFullError):
        async with bh.slot():
            pass
    release.set()
    await asyncio.gather(*tasks)
    assert bh.rejected == 1 and bh.in_use == 0


# ---------------- catalog client ----------------
PRODUCT = {"sku": "SKU-TEA", "name": "Tea", "priceCents": 499, "available": True}


def client(handler, **cfg):
    config = CatalogConfig(base_url="http://catalog", backoff_ms=1, breaker_threshold=2, **cfg)
    return CatalogClient(config, MemoryCache(), transport=httpx.MockTransport(handler))


async def test_cache_hit_avoids_remote_call():
    calls = []
    c = client(lambda r: calls.append(r) or httpx.Response(200, json=PRODUCT))
    assert (await c.get_product("SKU-TEA"))["source"] == "origin"
    assert (await c.get_product("SKU-TEA"))["source"] == "cache"
    assert len(calls) == 1


async def test_timeouts_are_retried_then_breaker_opens_and_fails_fast():
    calls = []

    def slow(request):
        calls.append(request)
        raise httpx.ReadTimeout("slow")

    c = client(slow)
    for sku in ("A", "B"):
        with pytest.raises(CatalogUnavailable):
            await c.get_product(sku)
    assert len(calls) == 4  # 2 logical calls x 2 attempts
    assert c.breaker.state == "open"
    with pytest.raises(CatalogUnavailable) as e:
        await c.get_product("C")
    assert e.value.reason == "CIRCUIT_OPEN"
    assert len(calls) == 4  # no call while open


async def test_stale_price_served_when_dependency_fails():
    state = {"up": True}

    def handler(request):
        if state["up"]:
            return httpx.Response(200, json=PRODUCT)
        return httpx.Response(503)

    c = client(handler)
    await c.get_product("SKU-TEA")
    await c.cache.delete("catalog:fresh:SKU-TEA")  # fresh entry expired
    state["up"] = False
    p = await c.get_product("SKU-TEA")
    assert p["source"] == "stale" and p["priceCents"] == 499


async def test_unknown_sku_is_not_a_dependency_failure():
    c = client(lambda r: httpx.Response(404, json={"error": {"code": "UNKNOWN_SKU", "message": ""}}))
    for _ in range(5):
        with pytest.raises(UnknownSku):
            await c.get_product("NOPE")
    assert c.breaker.state == "closed"


async def test_resilience_off_has_no_cache_and_no_breaker():
    calls = []
    c = client(lambda r: calls.append(r) or httpx.Response(200, json=PRODUCT), resilience=False)
    await c.get_product("SKU-TEA")
    await c.get_product("SKU-TEA")
    assert len(calls) == 2
