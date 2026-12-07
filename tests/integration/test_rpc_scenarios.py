"""Increment 2 - remote call to the Notification Gateway: deadline, idempotency, ambiguity."""
import uuid

import pytest

from pad.common.envelope import new_envelope
from tests.integration.conftest import wait_until

pytestmark = pytest.mark.integration


def event(corr):
    return new_envelope("order.created", {"orderId": str(uuid.uuid4()), "orderVersion": 1, "customerId": "c-7",
                                          "items": [{"sku": "SKU-TEA", "quantity": 1}]}, corr)


def outcomes(proc):
    return [e["outcome"] for e in proc.events("gateway_call")]


def test_lost_response_after_remote_commit_is_resolved_by_idempotency_key(stack):
    """Critical scenario: the provider performs the operation, the response never reaches us in time."""
    gw = stack.start_gateway()
    stack.gateway_faults(loseNextResponses=1, loseResponseDelayMs=1500)
    notif = stack.start_consumer("notifications")
    env = event("corr-lost-response")
    stack.publish(env)

    wait_until(lambda: notif.events("message_processed"), what="message processed")
    assert outcomes(notif) == ["timeout_ambiguous", "replayed"]
    assert gw.events("fault_injected_lost_response")
    assert gw.events("notification_replayed")
    # exactly one remote effect, linked locally, same correlation id end to end
    assert stack.scalar("SELECT count(*) FROM gateway.deliveries") == 1
    remote_id, corr = stack.sql("SELECT delivery_id, correlation_id FROM gateway.deliveries")[0]
    assert corr == "corr-lost-response"
    local = stack.sql("SELECT gateway_delivery_id, gateway_replayed FROM notifications.sent")
    assert local == [(remote_id, True)]


def test_naive_client_duplicates_the_remote_effect(stack):
    """Counter-example: same fault, retry WITHOUT an idempotency key -> the customer is notified twice."""
    stack.start_gateway()
    stack.gateway_faults(loseNextResponses=1, loseResponseDelayMs=1500)
    notif = stack.start_consumer("notifications", GATEWAY_CLIENT_MODE="naive", GATEWAY_API_VERSION="v1")
    stack.publish(event("corr-naive"))
    wait_until(lambda: notif.events("message_processed"), what="message processed")
    assert outcomes(notif) == ["timeout_ambiguous", "sent"]
    wait_until(lambda: stack.scalar("SELECT count(*) FROM gateway.deliveries") == 2, what="duplicate delivery")


def test_deadline_cancels_remote_work_that_cannot_finish(stack):
    """Provider slower than the caller's budget: the server cancels before COMMIT -> no effect;
    the message is retried later through the retry queue and succeeds once the provider is fast again."""
    gw = stack.start_gateway()
    stack.gateway_faults(latencyMs=1500)
    notif = stack.start_consumer("notifications", RETRY_DELAYS_MS="1500,1500,1500")
    stack.publish(event("corr-deadline"))

    wait_until(lambda: notif.events("message_retry_scheduled"), timeout=10, what="queue-level retry")
    assert gw.events("deadline_exceeded")
    assert set(outcomes(notif)) == {"timeout_ambiguous"}
    assert stack.scalar("SELECT count(*) FROM gateway.deliveries") == 0  # cancelled work left no effect

    stack.gateway_faults(latencyMs=0)
    wait_until(lambda: notif.events("message_processed"), timeout=10, what="processed after recovery")
    assert stack.scalar("SELECT count(*) FROM gateway.deliveries") == 1
    assert stack.scalar("SELECT count(*) FROM notifications.sent") == 1


def test_provider_unavailable_is_retried_then_recovers(stack):
    stack.start_gateway()
    stack.gateway_faults(unavailable=True)
    notif = stack.start_consumer("notifications", RETRY_DELAYS_MS="800,800,800")
    stack.publish(event("corr-503"))
    wait_until(lambda: notif.events("message_retry_scheduled"), what="queue-level retry")
    assert set(outcomes(notif)) == {"retryable_error"}
    stack.gateway_faults(unavailable=False)
    wait_until(lambda: notif.events("message_processed"), timeout=10, what="processed after recovery")
    assert stack.scalar("SELECT count(*) FROM gateway.deliveries") == 1
    assert stack.queue_depth("notifications.dlq") == 0


def test_v2_requires_idempotency_key_and_v1_stays_compatible(stack):
    import httpx
    stack.start_gateway()
    base = stack.gateway_url = "http://localhost:8013"
    v2 = httpx.post(f"{base}/v2/notifications", json={"recipient": {"customerId": "c", "channel": "email"},
                                                       "template": "T"})
    assert v2.status_code == 400 and v2.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"
    v1 = httpx.post(f"{base}/v1/notifications", json={"customerId": "c", "template": "T"})
    assert v1.status_code == 201 and v1.json()["apiVersion"] == "v1"
    k = {"Idempotency-Key": "k-reuse-123"}
    assert httpx.post(f"{base}/v1/notifications", json={"customerId": "c", "template": "T"}, headers=k).status_code == 201
    reused = httpx.post(f"{base}/v1/notifications", json={"customerId": "other", "template": "T"}, headers=k)
    assert reused.status_code == 409
