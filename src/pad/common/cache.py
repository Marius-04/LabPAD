"""Cache abstraction. RedisCache is fail-open: if Redis is down, reads miss and writes are skipped
(the system gets slower, not wrong). MemoryCache is used by unit tests."""
from __future__ import annotations

import json
import logging
import time
from typing import Any, Protocol

from pad.common.logging import log

logger = logging.getLogger("pad.cache")


class Cache(Protocol):
    async def get(self, key: str) -> Any | None: ...
    async def set(self, key: str, value: Any, ttl_s: int) -> None: ...
    async def delete(self, *keys: str) -> None: ...


class MemoryCache:
    def __init__(self, clock=time.monotonic):
        self.data: dict[str, tuple[float, Any]] = {}
        self.clock = clock

    async def get(self, key):
        item = self.data.get(key)
        if item is None or item[0] < self.clock():
            return None
        return item[1]

    async def set(self, key, value, ttl_s):
        self.data[key] = (self.clock() + ttl_s, value)

    async def delete(self, *keys):
        for k in keys:
            self.data.pop(k, None)


class RedisCache:
    def __init__(self, url: str, op_timeout_s: float = 0.1):
        import redis.asyncio as redis
        self.client = redis.from_url(url, socket_timeout=op_timeout_s, socket_connect_timeout=op_timeout_s)

    async def get(self, key):
        try:
            raw = await self.client.get(key)
        except Exception as exc:  # noqa: BLE001
            log(logger, logging.WARNING, "cache_unavailable", op="get", error=f"{type(exc).__name__}: {exc}")
            return None
        return json.loads(raw) if raw is not None else None

    async def set(self, key, value, ttl_s):
        try:
            await self.client.set(key, json.dumps(value), ex=ttl_s)
        except Exception as exc:  # noqa: BLE001
            log(logger, logging.WARNING, "cache_unavailable", op="set", error=f"{type(exc).__name__}: {exc}")

    async def delete(self, *keys):
        try:
            await self.client.delete(*keys)
        except Exception as exc:  # noqa: BLE001
            log(logger, logging.WARNING, "cache_unavailable", op="delete", error=f"{type(exc).__name__}: {exc}")

    async def ping(self) -> bool:
        try:
            return bool(await self.client.ping())
        except Exception:  # noqa: BLE001
            return False

    async def close(self):
        await self.client.aclose()
