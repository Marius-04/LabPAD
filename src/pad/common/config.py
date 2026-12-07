"""Configuration is read from the environment only (see .env.example). No defaults for secrets.

Secrets (increment 4): passwords are read from files mounted by the platform (Docker secrets),
named by <NAME>_FILE, e.g. DB_PASSWORD_FILE=/run/secrets/postgres_password. A full DATABASE_URL /
AMQP_URL in the environment still wins (used by local test runs)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"missing required environment variable {name}")
    return value


def secret(name: str) -> str:
    """Value of secret `name`: from the file in <name>_FILE, else from <name>. Never logged."""
    path = os.environ.get(f"{name}_FILE")
    if path:
        try:
            return Path(path).read_text().strip()
        except OSError as exc:
            raise RuntimeError(f"cannot read secret file for {name}: {exc.strerror}") from None
    return _required(name)


def database_url() -> str:
    if os.environ.get("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    return (f"postgresql://{quote(_required('DB_USER'))}:{quote(secret('DB_PASSWORD'), safe='')}"
            f"@{_required('DB_HOST')}:{os.environ.get('DB_PORT', '5432')}/{_required('DB_NAME')}")


def amqp_url() -> str:
    if os.environ.get("AMQP_URL"):
        return os.environ["AMQP_URL"]
    return (f"amqp://{quote(_required('AMQP_USER'))}:{quote(secret('AMQP_PASSWORD'), safe='')}"
            f"@{_required('AMQP_HOST')}:{os.environ.get('AMQP_PORT', '5672')}/")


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
            database_url=database_url(),
            amqp_url=amqp_url() if require_amqp else "",
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
            outbox_poll_interval_ms=int(os.environ.get("OUTBOX_POLL_INTERVAL_MS", "200")),
            outbox_batch_size=int(os.environ.get("OUTBOX_BATCH_SIZE", "100")),
            retry_delays_ms=tuple(int(x) for x in delays.split(",") if x.strip()),
            retry_jitter=float(os.environ.get("RETRY_JITTER", "0.2")),
            prefetch_count=int(os.environ.get("PREFETCH_COUNT", "10")),
            delivery_limit=int(os.environ.get("DELIVERY_LIMIT", "10")),
            fail_point=os.environ.get("FAIL_POINT", "none"),
        )
