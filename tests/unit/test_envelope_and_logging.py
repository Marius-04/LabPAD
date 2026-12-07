import json
import logging
import uuid

import pytest

from pad.common.envelope import new_envelope, parse_body
from pad.common.errors import PermanentError
from pad.common.logging import JsonFormatter, correlation_id_var, log, setup_logging
from pad.order_service.repository import request_hash


def _created(**overrides):
    env = new_envelope("order.created", {"orderId": str(uuid.uuid4()), "orderVersion": 1, "customerId": "c1",
                                         "items": [{"sku": "A", "quantity": 1}]}, "corr-1")
    env.update(overrides)
    return env


def test_new_envelope_has_required_fields():
    env = _created()
    assert set(env) >= {"messageId", "correlationId", "messageType", "schemaVersion", "occurredAt", "payload"}
    assert env["occurredAt"].endswith("Z")
    uuid.UUID(env["messageId"])


def test_invalid_json_is_permanent():
    with pytest.raises(PermanentError) as e:
        parse_body(b"{not json")
    assert e.value.code == "INVALID_JSON"


def test_request_hash_is_order_independent_for_keys():
    assert request_hash({"a": 1, "b": 2}) == request_hash({"b": 2, "a": 1})
    assert request_hash({"a": 1}) != request_hash({"a": 2})


def test_json_log_line_contains_diagnostic_fields(capsys):
    setup_logging("unit-test")
    token = correlation_id_var.set("corr-xyz")
    try:
        log(logging.getLogger("t"), logging.INFO, "message_processed", outcome="applied", durationMs=3.2)
    finally:
        correlation_id_var.reset(token)
    line = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert line["component"] == "unit-test"
    assert line["event"] == "message_processed"
    assert line["correlationId"] == "corr-xyz"
    assert line["outcome"] == "applied"
    assert line["ts"].endswith("Z")


def test_formatter_reports_exception_type():
    try:
        raise RuntimeError("db down")
    except RuntimeError:
        import sys
        record = logging.LogRecord("t", logging.ERROR, __file__, 1, "x", None, sys.exc_info())
    assert json.loads(JsonFormatter().format(record))["error"] == "RuntimeError: db down"
