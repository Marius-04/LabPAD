"""Consumer-side contract tests for the Notification Gateway: what our client sends must match the
published schemas, and the schemas must keep v1 compatible after v2 was introduced."""
import json
import uuid

import pytest
from jsonschema import Draft202012Validator, FormatChecker

from pad.common.envelope import contracts_dir
from pad.consumers.gateway_client import GatewayClient, GatewayConfig
from pad.gateway.app import SendV1, SendV2

DIR = contracts_dir() / "http" / "notification-gateway"


def schema(name):
    return Draft202012Validator(json.loads((DIR / name).read_text()), format_checker=FormatChecker())


CLIENT = GatewayClient(GatewayConfig(base_url="http://gw"))


@pytest.mark.parametrize("version,schema_file", [("v1", "send-request.v1.schema.json"),
                                                 ("v2", "send-request.v2.schema.json")])
def test_client_requests_match_published_schema(version, schema_file):
    _, body = CLIENT.build_request(version, "c-1", "ORDER_CONFIRMATION", str(uuid.uuid4()))
    schema(schema_file).validate(body)


def test_v1_request_is_not_a_valid_v2_request():
    """v2 is a breaking change -> justified as a new version, not an edit of v1."""
    _, v1 = CLIENT.build_request("v1", "c-1", "T", "o")
    assert list(schema("send-request.v2.schema.json").iter_errors(v1))


def test_server_models_accept_what_the_schemas_describe():
    SendV1.model_validate({"customerId": "c", "template": "T"})  # minimal legacy v1 still accepted
    SendV1.model_validate({"customerId": "c", "template": "T", "orderId": "o", "channel": "sms"})
    SendV2.model_validate({"recipient": {"customerId": "c", "channel": "push"}, "template": "T"})


def test_success_response_example_matches_schema():
    schema("send-response.schema.json").validate(
        {"deliveryId": str(uuid.uuid4()), "status": "ACCEPTED", "apiVersion": "v2", "createdAt": "2026-12-07T10:00:00Z"})


@pytest.mark.parametrize("code", ["VALIDATION_FAILED", "MISSING_IDEMPOTENCY_KEY", "IDEMPOTENCY_KEY_REUSED",
                                  "PROVIDER_UNAVAILABLE", "DEADLINE_EXCEEDED"])
def test_error_codes_used_by_client_are_in_contract(code):
    schema("error.schema.json").validate({"error": {"code": code, "message": "m"}})
