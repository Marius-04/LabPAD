"""Message envelope: build and validate against contracts/messages/order-event.v1.schema.json."""
from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

from pad.common.errors import PermanentError

SUPPORTED_SCHEMA_VERSIONS = {1}
EXCHANGE = "orders.events"


def contracts_dir() -> Path:
    env = os.environ.get("PAD_CONTRACTS_DIR")
    return Path(env) if env else Path(__file__).resolve().parents[3] / "contracts"


@lru_cache(maxsize=None)
def _validator(version: int) -> Draft202012Validator:
    path = contracts_dir() / "messages" / f"order-event.v{version}.schema.json"
    schema = json.loads(path.read_text())
    return Draft202012Validator(schema, format_checker=FormatChecker())


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_envelope(message_type: str, payload: dict[str, Any], correlation_id: str,
                 message_id: str | None = None, occurred_at: str | None = None) -> dict[str, Any]:
    return {
        "messageId": message_id or str(uuid.uuid4()),
        "correlationId": correlation_id,
        "messageType": message_type,
        "schemaVersion": 1,
        "occurredAt": occurred_at or utc_now_iso(),
        "payload": payload,
    }


def validate_envelope(data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise PermanentError("INVALID_MESSAGE", "message body is not a JSON object")
    version = data.get("schemaVersion")
    if version not in SUPPORTED_SCHEMA_VERSIONS:
        raise PermanentError("UNSUPPORTED_SCHEMA_VERSION", f"schemaVersion={version!r} not supported")
    errors = sorted(_validator(version).iter_errors(data), key=lambda e: list(e.path))
    if errors:
        first = errors[0]
        where = "/".join(str(p) for p in first.path) or "<root>"
        raise PermanentError("CONTRACT_VIOLATION", f"{where}: {first.message}")
    try:
        datetime.fromisoformat(data["occurredAt"].replace("Z", "+00:00"))
    except ValueError as exc:
        raise PermanentError("CONTRACT_VIOLATION", f"occurredAt: {exc}") from exc
    return data


def parse_body(body: bytes) -> dict[str, Any]:
    try:
        data = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PermanentError("INVALID_JSON", str(exc)) from exc
    return validate_envelope(data)
