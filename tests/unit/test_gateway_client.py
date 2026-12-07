"""Gateway client policy, tested against a scripted fake server (httpx.MockTransport)."""
import json

import httpx
import pytest

from pad.common.errors import PermanentError, TransientError
from pad.consumers.gateway_client import GatewayClient, GatewayConfig

OK = {"deliveryId": "6f1c2a8e-3b7d-4c55-9a51-0d2f3c4b5a61", "status": "ACCEPTED", "apiVersion": "v2"}


def make(script, **cfg):
    """script: list of callables/responses consumed one per request; records requests."""
    seen = []

    def handler(request: httpx.Request):
        seen.append(request)
        step = script.pop(0)
        if isinstance(step, Exception):
            raise step
        return step(request) if callable(step) else step

    config = GatewayConfig(base_url="http://gw", backoff_ms=1, **cfg)
    return GatewayClient(config, transport=httpx.MockTransport(handler)), seen


async def send(client):
    return await client.send(idempotency_key="notif-m1", customer_id="c1", template="T", order_id="o1",
                             correlation_id="corr-1")


async def test_success_sends_key_deadline_and_correlation():
    client, seen = make([httpx.Response(201, json=OK)])
    r = await send(client)
    assert (r.delivery_id, r.replayed, r.attempts) == (OK["deliveryId"], False, 1)
    h = seen[0].headers
    assert h["Idempotency-Key"] == "notif-m1"
    assert h["X-Correlation-ID"] == "corr-1"
    assert 0 < int(h["X-Request-Timeout-Ms"]) <= 800
    assert seen[0].url.path == "/v2/notifications"
    assert json.loads(seen[0].content)["recipient"]["customerId"] == "c1"


async def test_timeout_is_retried_with_same_key_and_replay_is_recognised():
    client, seen = make([httpx.ReadTimeout("lost"),
                         httpx.Response(200, json=OK, headers={"Idempotent-Replayed": "true"})])
    r = await send(client)
    assert r.replayed and r.attempts == 2
    assert seen[0].headers["Idempotency-Key"] == seen[1].headers["Idempotency-Key"]


async def test_503_then_success():
    client, _ = make([httpx.Response(503, json={"error": {"code": "PROVIDER_UNAVAILABLE", "message": ""}}),
                      httpx.Response(201, json=OK)])
    assert (await send(client)).attempts == 2


@pytest.mark.parametrize("status,code", [(409, "IDEMPOTENCY_KEY_REUSED"), (422, "VALIDATION_FAILED"),
                                         (400, "MISSING_IDEMPOTENCY_KEY")])
async def test_4xx_is_permanent_and_not_retried(status, code):
    client, seen = make([httpx.Response(status, json={"error": {"code": code, "message": ""}})])
    with pytest.raises(PermanentError) as e:
        await send(client)
    assert e.value.code == f"GATEWAY_{code}"
    assert len(seen) == 1


async def test_attempts_are_bounded_then_transient():
    client, seen = make([httpx.ConnectError("down")] * 3)
    with pytest.raises(TransientError):
        await send(client)
    assert len(seen) == 3


async def test_total_budget_limits_attempts():
    def slow(_):
        raise httpx.ReadTimeout("slow")
    client, seen = make([slow] * 10, max_attempts=10, total_budget_ms=120, attempt_timeout_ms=100)
    with pytest.raises(TransientError):
        await send(client)
    # each attempt's advertised timeout never exceeds what is left of the budget
    budgets = [int(r.headers["X-Request-Timeout-Ms"]) for r in seen]
    assert budgets[0] == 100 and all(b <= 120 for b in budgets)


async def test_falls_back_to_v1_when_v2_missing():
    client, seen = make([httpx.Response(404), httpx.Response(201, json={**OK, "apiVersion": "v1"})])
    r = await send(client)
    assert [s.url.path for s in seen] == ["/v2/notifications", "/v1/notifications"]
    assert r.api_version == "v1" and client.api_version == "v1"
    assert json.loads(seen[1].content)["customerId"] == "c1"


async def test_naive_mode_sends_no_key():
    client, seen = make([httpx.Response(201, json=OK)], mode="naive")
    await send(client)
    assert "Idempotency-Key" not in seen[0].headers


async def test_tolerant_reader_ignores_unknown_response_fields():
    client, _ = make([httpx.Response(201, json={**OK, "provider": "x", "cost": {"cents": 1}})])
    assert (await send(client)).delivery_id == OK["deliveryId"]
