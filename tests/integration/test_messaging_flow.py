import uuid

import pytest

from tests.integration.conftest import wait_until

pytestmark = pytest.mark.integration

ITEMS = [{"sku": "SKU-RED-MUG", "quantity": 2}, {"sku": "SKU-TEA", "quantity": 1}]


def create(stack, key=None, body=None, corr=None):
    headers = {"Idempotency-Key": key or f"key-{uuid.uuid4()}"}
    if corr:
        headers["X-Correlation-ID"] = corr
    return stack.api.post("/v1/orders", json=body or {"customerId": "c-42", "items": ITEMS}, headers=headers)


def test_nominal_flow_propagates_correlation_id(stack):
    inv = stack.start_consumer("inventory")
    notif = stack.start_consumer("notifications")
    api = stack.start_api()

    r = create(stack, corr="corr-nominal-1")
    assert r.status_code == 201
    assert r.headers["X-Correlation-ID"] == "corr-nominal-1"
    order_id = r.json()["orderId"]

    wait_until(lambda: stack.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id=%s", (order_id,)) == 2,
               what="reservations")
    wait_until(lambda: stack.scalar("SELECT count(*) FROM notifications.sent WHERE order_id=%s", (order_id,)) == 1,
               what="notification")
    assert stack.api.get(f"/v1/orders/{order_id}").json()["status"] == "CREATED"

    # the same correlationId appears in API, outbox, both consumers' records and logs
    assert stack.scalar("SELECT correlation_id FROM orders.outbox") == "corr-nominal-1"
    assert stack.scalar("SELECT correlation_id FROM inventory.processed_messages") == "corr-nominal-1"
    assert stack.scalar("SELECT correlation_id FROM notifications.processed_messages") == "corr-nominal-1"
    for proc, event in ((api, "message_published"), (inv, "message_processed"), (notif, "message_processed")):
        assert any(l.get("correlationId") == "corr-nominal-1" for l in proc.events(event)), proc.name


def test_cancel_releases_reservation(stack):
    stack.start_consumer("inventory")
    stack.start_api()
    order_id = create(stack).json()["orderId"]
    wait_until(lambda: stack.scalar("SELECT count(*) FROM inventory.reservations WHERE status='RESERVED'") == 2)

    r = stack.api.post(f"/v1/orders/{order_id}/cancel")
    assert r.json() == {**r.json(), "status": "CANCELLED", "version": 2}
    assert stack.api.post(f"/v1/orders/{order_id}/cancel").status_code == 200  # idempotent no-op
    assert stack.scalar("SELECT count(*) FROM orders.outbox WHERE routing_key='order.cancelled'") == 1

    wait_until(lambda: stack.scalar("SELECT count(*) FROM inventory.reservations WHERE status='RELEASED'") == 2)
    assert stack.scalar("SELECT status FROM inventory.order_state") == "CANCELLED"


def test_create_is_idempotent_by_key(stack):
    stack.start_api()
    first = create(stack, key="client-req-0001")
    replay = create(stack, key="client-req-0001")
    assert (first.status_code, replay.status_code) == (201, 200)
    assert first.json()["orderId"] == replay.json()["orderId"]
    assert stack.scalar("SELECT count(*) FROM orders.orders") == 1
    assert stack.scalar("SELECT count(*) FROM orders.outbox") == 1  # one event, not two

    conflict = create(stack, key="client-req-0001", body={"customerId": "someone-else", "items": ITEMS})
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


def test_api_contract_errors(stack):
    stack.start_api()
    no_key = stack.api.post("/v1/orders", json={"customerId": "c", "items": ITEMS})
    assert no_key.status_code == 400 and no_key.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"
    bad = create(stack, body={"customerId": "c", "items": []})
    assert bad.status_code == 422 and bad.json()["error"]["code"] == "VALIDATION_FAILED"
    missing = stack.api.get(f"/v1/orders/{uuid.uuid4()}")
    assert missing.status_code == 404 and missing.json()["error"]["code"] == "ORDER_NOT_FOUND"


def test_events_wait_in_outbox_until_routable(stack):
    """No consumer queue yet -> broker returns the message (mandatory) -> row stays unpublished, nothing lost."""
    api = stack.start_api()
    order_id = create(stack).json()["orderId"]
    wait_until(lambda: api.events("message_publish_failed"), what="unroutable publish rejected")
    assert stack.scalar("SELECT count(*) FROM orders.outbox WHERE published_at IS NULL") == 1

    stack.start_consumer("inventory")  # declares and binds its queue
    wait_until(lambda: stack.scalar("SELECT count(*) FROM inventory.reservations WHERE order_id=%s", (order_id,)) == 2,
               what="delivery after queue appeared")
    assert stack.scalar("SELECT count(*) FROM orders.outbox WHERE published_at IS NULL") == 0
