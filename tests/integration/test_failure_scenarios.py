"""Failure scenarios for increment 1. Each test states: initial state, injected failure,
expected observable behaviour, and final state."""
import json
import uuid

import pytest

from pad.common.envelope import new_envelope
from pad.consumers.runtime import CRASH_EXIT_CODE
from tests.integration.conftest import wait_until

pytestmark = pytest.mark.integration

ITEMS = [{"sku": "SKU-RED-MUG", "quantity": 2}, {"sku": "SKU-TEA", "quantity": 1}]


def created_event(order_id=None, version=1, corr="corr-test"):
    return new_envelope("order.created", {"orderId": order_id or str(uuid.uuid4()), "orderVersion": version,
                                          "customerId": "c-1", "items": ITEMS}, corr)


def _crash_before_ack(stack, dedup: str):
    # initial state: inventory consumer configured to die right after COMMIT, before ACK
    crashing = stack.start_consumer("inventory", FAIL_POINT="crash_after_commit_before_ack", DEDUP=dedup)
    stack.start_api()
    r = stack.api.post("/v1/orders", json={"customerId": "c-1", "items": ITEMS},
                       headers={"Idempotency-Key": f"k-{uuid.uuid4()}", "X-Correlation-ID": "corr-crash"})
    order_id = r.json()["orderId"]

    # observed: process dies with the injected exit code, effect already committed
    wait_until(lambda: crashing.p.poll() is not None, what="consumer crash")
    assert crashing.p.returncode == CRASH_EXIT_CODE
    assert crashing.events("fault_injected_crash")
    assert stack.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id=%s", (order_id,)) == 2
    # ...but the message was never ACKed: the broker still holds it
    wait_until(lambda: stack.queue_depth("inventory.order-events") == 1, what="message back in queue")

    # recovery: restart the consumer (normal config), broker redelivers
    recovered = stack.start_consumer("inventory", DEDUP=dedup)
    wait_until(lambda: recovered.events("message_processed"), what="redelivery processed")
    wait_until(lambda: stack.queue_depth("inventory.order-events") == 0, what="queue drained")
    return order_id, recovered


def test_crash_after_commit_before_ack_has_no_duplicate_effect(stack):
    order_id, recovered = _crash_before_ack(stack, dedup="on")
    processed = recovered.events("message_processed")[0]
    assert processed["outcome"] == "duplicate_ignored"
    assert processed["redelivered"] is True
    assert processed["correlationId"] == "corr-crash"
    # final state: exactly one reservation per item, one processed record
    assert stack.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id=%s", (order_id,)) == 2
    assert stack.scalar("SELECT count(*) FROM inventory.processed_messages") == 1


def test_without_dedup_the_same_crash_duplicates_the_effect(stack):
    """Counter-example on the notifications consumer (which has no per-order version check):
    with the dedup table switched off, the same crash produces a second notification."""
    crashing = stack.start_consumer("notifications", FAIL_POINT="crash_after_commit_before_ack", DEDUP="off")
    stack.publish(created_event(corr="corr-nodedup"))
    wait_until(lambda: crashing.p.poll() is not None, what="consumer crash")
    assert stack.scalar("SELECT count(*) FROM notifications.sent") == 1
    recovered = stack.start_consumer("notifications", DEDUP="off")
    wait_until(lambda: recovered.events("message_processed"), what="redelivery processed")
    assert recovered.events("message_processed")[0]["outcome"] == "applied"
    assert stack.scalar("SELECT count(*) FROM notifications.sent") == 2  # duplicate local effect
    # increment 2: the remote side is still protected by the Idempotency-Key derived from messageId
    assert stack.scalar("SELECT count(*) FROM gateway.deliveries") == 1


def test_inventory_version_check_is_a_second_line_of_defence(stack):
    """Inventory also rejects the redelivery via orderVersion even without the dedup table."""
    order_id, recovered = _crash_before_ack(stack, dedup="off")
    assert recovered.events("message_processed")[0]["outcome"] == "stale_skipped"
    assert stack.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id=%s", (order_id,)) == 2


def test_duplicate_publication_is_absorbed(stack):
    stack.start_consumer("inventory")
    notif = stack.start_consumer("notifications")
    env = created_event()
    stack.publish(env)
    stack.publish(env)  # e.g. outbox relay crashed after broker confirm, before marking the row
    wait_until(lambda: len(notif.events("message_processed")) == 2, what="both copies handled")
    assert sorted(e["outcome"] for e in notif.events("message_processed")) == ["applied", "duplicate_ignored"]
    assert stack.scalar("SELECT count(*) FROM notifications.sent") == 1
    wait_until(lambda: stack.scalar("SELECT count(*) FROM inventory.processed_messages") == 1)
    assert stack.scalar("SELECT count(*) FROM inventory.reservations") == 2


@pytest.mark.parametrize("body,code", [
    (b"{this is not json", "INVALID_JSON"),
    (json.dumps({**created_event(), "schemaVersion": 2}).encode(), "UNSUPPORTED_SCHEMA_VERSION"),
    (json.dumps({**created_event(), "payload": {"orderId": "x"}}).encode(), "CONTRACT_VIOLATION"),
])
def test_poison_message_goes_to_dlq_without_retry(stack, body, code):
    notif = stack.start_consumer("notifications")
    stack.publish_raw(body, "order.created", message_id=str(uuid.uuid4()))
    wait_until(lambda: stack.queue_depth("notifications.dlq") == 1, what="message in DLQ")
    dead = stack.drain("notifications.dlq")[0]
    assert dead.headers["x-error-code"] == code
    assert dead.headers["x-attempts"] == 1
    assert not notif.events("message_retry_scheduled")  # never retried
    assert stack.queue_depth("notifications.order-events") == 0


def test_transient_failure_is_retried_with_backoff_then_dead_lettered(stack):
    notif = stack.start_consumer("notifications", FAIL_POINT="transient_always")
    stack.publish(created_event(corr="corr-transient"))
    wait_until(lambda: stack.queue_depth("notifications.dlq") == 1, timeout=15, what="DLQ after retries")

    retries = notif.events("message_retry_scheduled")
    assert [r["nextAttempt"] for r in retries] == [2, 3, 4]
    # delays follow RETRY_DELAYS_MS=100,200,300 with +/-10% jitter
    for r, base in zip(retries, (100, 200, 300)):
        assert 0.9 * base - 1 <= r["retryInMs"] <= 1.1 * base + 1
    dead = stack.drain("notifications.dlq")[0]
    assert dead.headers["x-error-code"] == "RETRIES_EXHAUSTED"
    assert dead.headers["x-attempts"] == 4
    assert dead.correlation_id == "corr-transient"
    assert stack.scalar("SELECT count(*) FROM notifications.sent") == 0  # every attempt rolled back


def test_transient_failure_recovers_when_dependency_returns(stack):
    """First attempts fail, the consumer is fixed while the message waits in a retry queue -> processed once."""
    failing = stack.start_consumer("notifications", FAIL_POINT="transient_always", RETRY_DELAYS_MS="1500,1500,1500")
    stack.publish(created_event())
    wait_until(lambda: failing.events("message_retry_scheduled"), what="first retry scheduled")
    failing.stop()
    healthy = stack.start_consumer("notifications", RETRY_DELAYS_MS="1500,1500,1500")
    wait_until(lambda: healthy.events("message_processed"), timeout=10, what="processed after recovery")
    assert healthy.events("message_processed")[0]["attempt"] == 2
    assert stack.scalar("SELECT count(*) FROM notifications.sent") == 1
    assert stack.queue_depth("notifications.dlq") == 0


def test_out_of_order_events_do_not_resurrect_a_cancelled_order(stack):
    inv = stack.start_consumer("inventory")
    order_id = str(uuid.uuid4())
    cancelled = new_envelope("order.cancelled", {"orderId": order_id, "orderVersion": 2}, "corr-ooo")
    stack.publish(cancelled)                      # v2 arrives first (e.g. v1 was being retried)
    stack.publish(created_event(order_id, version=1))
    wait_until(lambda: len(inv.events("message_processed")) == 2)
    assert [e["outcome"] for e in inv.events("message_processed")] == ["applied", "stale_skipped"]
    assert stack.scalar("SELECT status FROM inventory.order_state WHERE order_id=%s", (order_id,)) == "CANCELLED"
    assert stack.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id=%s", (order_id,)) == 0


def test_crash_loop_is_stopped_by_delivery_limit(stack):
    """A message that kills the process every time never reaches app-level retry logic.
    The quorum queue's x-delivery-limit dead-letters it instead of looping forever."""
    crashes = 0
    for i in range(6):
        p = stack.start_consumer("notifications", FAIL_POINT="crash_after_commit_before_ack", DEDUP="off",
                                 DELIVERY_LIMIT="2")
        if i == 0:
            stack.publish(created_event())
        wait_until(lambda: p.p.poll() is not None or stack.queue_depth("notifications.dlq") == 1,
                   what="crash or DLQ")
        if p.p.poll() is not None:
            crashes += 1
        if stack.queue_depth("notifications.dlq") == 1:
            break
    assert 1 <= crashes <= 3  # delivery-limit 2 => at most 3 deliveries
    assert stack.queue_depth("notifications.dlq") == 1
    assert stack.queue_depth("notifications.order-events") == 0
