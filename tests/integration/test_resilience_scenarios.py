"""Increment 3 - cache, slow/unavailable backend, controlled degradation."""
import asyncio
import time
import uuid

import httpx
import pytest

from tests.integration.conftest import API_PORT, wait_until

pytestmark = pytest.mark.integration
BASE = f"http://localhost:{API_PORT}"


def post_order(stack, items, key=None):
    return stack.api.post("/v1/orders", json={"customerId": "c-1", "items": items},
                          headers={"Idempotency-Key": key or f"k-{uuid.uuid4()}"})


async def burst(n, items_for):
    """n concurrent order creations; returns [(status, seconds)]."""
    async with httpx.AsyncClient(base_url=BASE, timeout=30) as client:
        async def one(i):
            t = time.perf_counter()
            r = await client.post("/v1/orders", json={"customerId": "c", "items": items_for(i)},
                                  headers={"Idempotency-Key": f"burst-{uuid.uuid4()}"})
            return r.status_code, time.perf_counter() - t
        return await asyncio.gather(*(one(i) for i in range(n)))


def test_order_is_priced_and_read_through_cache_with_invalidation(stack):
    stack.start_api()
    r = post_order(stack, [{"sku": "SKU-RED-MUG", "quantity": 2}, {"sku": "SKU-TEA", "quantity": 1}])
    assert r.status_code == 201
    assert r.json()["totalCents"] == 2 * 1299 + 499
    assert r.json()["items"][0]["unitPriceCents"] == 1299
    order_id = r.json()["orderId"]

    first = stack.api.get(f"/v1/orders/{order_id}")
    second = stack.api.get(f"/v1/orders/{order_id}")
    assert (first.headers["X-Cache"], second.headers["X-Cache"]) == ("MISS", "HIT")

    stack.api.post(f"/v1/orders/{order_id}/cancel")
    after = stack.api.get(f"/v1/orders/{order_id}")
    assert after.headers["X-Cache"] == "MISS" and after.json()["status"] == "CANCELLED"  # no stale read


def test_unknown_and_unavailable_sku_are_client_errors(stack):
    stack.start_api()
    assert post_order(stack, [{"sku": "SKU-NOPE", "quantity": 1}]).json()["error"]["code"] == "UNKNOWN_SKU"
    assert post_order(stack, [{"sku": "SKU-DISCONTINUED", "quantity": 1}]).json()["error"]["code"] == "SKU_UNAVAILABLE"


def test_slow_catalog_under_load_degrades_fast_and_recovers(stack):
    """Critical scenario: the catalog becomes slow (2 s per lookup, 8 workers) while 40 requests arrive.
    Expected: no request waits for the slow backend; breaker opens; after the fault is removed it closes."""
    api = stack.start_api(BREAKER_OPEN_SECONDS="2")
    stack.catalog_faults(latencyMs=2000)
    results = asyncio.run(burst(40, lambda i: [{"sku": f"SKU-{i + 1:05d}", "quantity": 1}]))
    latencies = sorted(t for _, t in results)
    statuses = {s for s, _ in results}
    assert statuses <= {201, 503}
    assert 503 in statuses
    assert latencies[-1] < 1.5, f"max latency {latencies[-1]:.2f}s - slow backend leaked through"
    assert any(e.get("toState") == "open" for e in api.events("circuit_state_changed"))

    stack.catalog_faults(latencyMs=0)
    time.sleep(2.2)  # open_seconds elapse -> half-open probe
    r = post_order(stack, [{"sku": "SKU-04999", "quantity": 1}])
    assert r.status_code == 201
    wait_until(lambda: any(e.get("toState") == "closed" for e in api.events("circuit_state_changed")))
    assert stack.api.get("/health/ready").json()["checks"]["catalog"] == "up"


def test_known_prices_are_served_stale_when_catalog_is_down(stack):
    api = stack.start_api(CATALOG_CACHE_TTL_S="1")
    assert post_order(stack, [{"sku": "SKU-COFFEE", "quantity": 1}]).status_code == 201
    time.sleep(1.2)  # fresh entry expired, stale copy remains
    stack.catalog_faults(unavailable=True)
    r = post_order(stack, [{"sku": "SKU-COFFEE", "quantity": 1}])
    assert r.status_code == 201 and r.headers["X-Price-Source"] == "stale"
    assert r.json()["totalCents"] == 899
    assert any(e["outcome"] == "stale_price" for e in api.events("catalog_fallback"))
    # unknown-to-cache sku cannot be priced -> explicit, fast 503 with retry advice
    r = post_order(stack, [{"sku": "SKU-00042", "quantity": 1}])
    assert r.status_code == 503 and r.json()["error"]["code"] == "CATALOG_UNAVAILABLE"
    assert stack.api.get("/health/ready").status_code == 200  # degraded, still serving


def test_without_resilience_the_slow_backend_leaks_into_every_request(stack):
    """Baseline (RESILIENCE_MODE=off) for the same fault: latency is dictated by the slow dependency."""
    stack.start_api(RESILIENCE_MODE="off")
    stack.catalog_faults(latencyMs=1000)
    results = asyncio.run(burst(16, lambda i: [{"sku": f"SKU-{i + 100:05d}", "quantity": 1}]))
    latencies = sorted(t for _, t in results)
    assert all(s == 201 for s, _ in results), results
    # 16 requests, 8 catalog workers, 1 s each -> the second wave waits ~2 s
    assert latencies[0] >= 1.0 and latencies[-1] >= 1.9


def test_replay_does_not_depend_on_catalog(stack):
    stack.start_api()
    first = post_order(stack, [{"sku": "SKU-TEA", "quantity": 1}], key="replay-key-0001")
    stack.catalog_faults(unavailable=True)
    replay = post_order(stack, [{"sku": "SKU-TEA", "quantity": 1}], key="replay-key-0001")
    assert replay.status_code == 200 and replay.json()["orderId"] == first.json()["orderId"]
