"""Increment 4: health/readiness of workers, saturation reporting and graceful shutdown."""
import signal
import uuid

import httpx
import pytest

from pad.common.envelope import new_envelope
from tests.integration.conftest import wait_until

pytestmark = pytest.mark.integration
INVENTORY_HEALTH = "http://localhost:8081"


def get(path):
    try:
        r = httpx.get(INVENTORY_HEALTH + path, timeout=1)
        return r.status_code, r.json()
    except httpx.HTTPError:
        return None, None


def created():
    return new_envelope("order.created", {"orderId": str(uuid.uuid4()), "orderVersion": 1, "customerId": "c",
                                          "items": [{"sku": "SKU-TEA", "quantity": 1}]}, "corr-ops")


def test_consumer_health_endpoints(stack):
    stack.start_consumer("inventory")
    wait_until(lambda: get("/health/ready")[0] == 200, what="ready")
    assert get("/health/live") == (200, {"status": "alive"})
    code, ready = get("/health/ready")
    assert ready["checks"] == {"broker": "up", "database": "up", "consuming": "yes"}

    stack.publish(created())
    wait_until(lambda: get("/health/status")[1]["processed"] == 1, what="status shows processed message")
    status = get("/health/status")[1]
    assert status["outcomes"] == {"applied": 1} and status["avgProcessingMs"] is not None
    assert get("/nope")[0] == 404


def test_saturation_is_reported_but_does_not_make_the_worker_unready(stack):
    """Slow dependency (gateway 300 ms per call) + burst => backlog above the threshold => saturated=true in
    /health/status; readiness stays 200 (restarting a slow worker would only make the backlog worse)."""
    notif_health = "http://localhost:8082"
    stack.start_gateway()
    stack.gateway_faults(latencyMs=300)
    stack.start_consumer("notifications", SATURATION_BACKLOG="5")
    for _ in range(40):
        stack.publish(created())

    def status():
        return httpx.get(notif_health + "/health/status", timeout=1).json()
    wait_until(lambda: status()["saturated"], timeout=15, what="saturated flag")
    s = status()
    assert s["backlog"] > 5 and s["estimatedDrainS"] > 0
    assert httpx.get(notif_health + "/health/ready", timeout=1).status_code == 200

    stack.gateway_faults(latencyMs=0)
    wait_until(lambda: not status()["saturated"], timeout=20, what="saturation cleared")
    assert stack.scalar("SELECT count(*) FROM gateway.deliveries") == 40


def test_graceful_shutdown_on_sigterm(stack):
    proc = stack.start_consumer("inventory")
    stack.publish(created())
    wait_until(lambda: proc.events("message_processed"))
    proc.p.send_signal(signal.SIGTERM)
    proc.p.wait(15)
    assert proc.p.returncode == 0
    assert proc.events("consumer_stopping") and proc.events("consumer_stopped")
    assert stack.queue_depth("inventory.order-events") == 0
