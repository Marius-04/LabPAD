"""Configuration is read from the environment only (see .env.example). No defaults for secrets."""
from __future__ import annotations

import os
from dataclasses import dataclass


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"missing required environment variable {name}")
    return value


@dataclass(frozen=True)
class Settings:
    database_url: str
    amqp_url: str
    log_level: str
    outbox_poll_interval_ms: int
    outbox_batch_size: int
    retry_delays_ms: tuple[int, ...]
    retry_jitter: float
    prefetch_count: int
    delivery_limit: int
    fail_point: str

    @classmethod
    def from_env(cls, require_amqp: bool = True) -> "Settings":
        delays = os.environ.get("RETRY_DELAYS_MS", "1000,2000,4000,8000")
        return cls(
            database_url=_required("DATABASE_URL"),
            amqp_url=_required("AMQP_URL") if require_amqp else os.environ.get("AMQP_URL", ""),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
            outbox_poll_interval_ms=int(os.environ.get("OUTBOX_POLL_INTERVAL_MS", "200")),
            outbox_batch_size=int(os.environ.get("OUTBOX_BATCH_SIZE", "100")),
            retry_delays_ms=tuple(int(x) for x in delays.split(",") if x.strip()),
            retry_jitter=float(os.environ.get("RETRY_JITTER", "0.2")),
            prefetch_count=int(os.environ.get("PREFETCH_COUNT", "10")),
            delivery_limit=int(os.environ.get("DELIVERY_LIMIT", "10")),
            fail_point=os.environ.get("FAIL_POINT", "none"),
        )
