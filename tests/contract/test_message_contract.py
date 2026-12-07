"""Contract tests: what the producer emits must satisfy order-event.v1, and consumers must
tolerate additive changes while rejecting breaking ones."""
import copy
import json
import uuid

import pytest

from pad.common.envelope import contracts_dir, new_envelope, parse_body, validate_envelope
from pad.common.errors import PermanentError

EXAMPLES = sorted((contracts_dir() / "messages" / "examples").glob("*.json"))


def _created():
    return new_envelope("order.created", {"orderId": str(uuid.uuid4()), "orderVersion": 1, "customerId": "c-1",
                                          "items": [{"sku": "SKU-1", "quantity": 2}]}, "corr-1")


def _cancelled():
    return new_envelope("order.cancelled", {"orderId": str(uuid.uuid4()), "orderVersion": 2}, "corr-1")


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda p: p.name)
def test_published_examples_are_valid(path):
    validate_envelope(json.loads(path.read_text()))


def test_examples_exist():
    assert len(EXAMPLES) >= 2


@pytest.mark.parametrize("factory", [_created, _cancelled])
def test_producer_output_is_valid(factory):
    validate_envelope(factory())


def test_consumer_ignores_unknown_fields():
    env = _created()
    env["newOptionalEnvelopeField"] = "x"
    env["payload"]["giftWrap"] = True
    env["payload"]["items"][0]["note"] = "fragile"
    validate_envelope(env)  # additive change => still v1, must not break


@pytest.mark.parametrize("field", ["messageId", "correlationId", "messageType", "schemaVersion", "occurredAt", "payload"])
def test_missing_envelope_field_is_rejected(field):
    env = _created()
    del env[field]
    with pytest.raises(PermanentError):
        validate_envelope(env)


def test_unknown_schema_version_is_non_retryable():
    env = _created()
    env["schemaVersion"] = 2
    with pytest.raises(PermanentError) as e:
        validate_envelope(env)
    assert e.value.code == "UNSUPPORTED_SCHEMA_VERSION"


@pytest.mark.parametrize("mutate", [
    lambda e: e["payload"].pop("orderVersion"),
    lambda e: e["payload"].__setitem__("items", []),
    lambda e: e["payload"]["items"][0].__setitem__("quantity", 0),
    lambda e: e.__setitem__("messageId", "not-a-uuid"),
    lambda e: e.__setitem__("occurredAt", "2026-12-07T10:00:00+02:00"),  # must be UTC 'Z'
    lambda e: e.__setitem__("messageType", "order.shipped"),
])
def test_breaking_payload_changes_are_rejected(mutate):
    env = copy.deepcopy(_created())
    mutate(env)
    with pytest.raises(PermanentError) as e:
        validate_envelope(env)
    assert e.value.code == "CONTRACT_VIOLATION"


def test_parse_body_roundtrip():
    env = _created()
    assert parse_body(json.dumps(env).encode())["messageId"] == env["messageId"]
