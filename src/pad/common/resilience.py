"""Resilience primitives (increment 3): circuit breaker and bulkhead (concurrency limit)."""
from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import Callable

from pad.common.logging import log

logger = logging.getLogger("pad.resilience")


class CircuitOpenError(Exception):
    pass


class BulkheadFullError(Exception):
    pass


class CircuitBreaker:
    """closed --(N consecutive failures)--> open --(open_seconds)--> half_open --(1 probe)--> closed | open.

    While open, calls fail immediately instead of waiting for a dependency that is known to be failing.
    State is per process (each replica learns on its own)."""

    def __init__(self, name: str, failure_threshold: int = 5, open_seconds: float = 5.0,
                 clock: Callable[[], float] = time.monotonic):
        self.name = name
        self.failure_threshold = failure_threshold
        self.open_seconds = open_seconds
        self.clock = clock
        self.state = "closed"
        self.failures = 0
        self.opened_at = 0.0
        self._probe_in_flight = False

    def _transition(self, new: str, **fields) -> None:
        if new != self.state:
            log(logger, logging.WARNING, "circuit_state_changed", breaker=self.name, fromState=self.state,
                toState=new, **fields)
            self.state = new

    def allow(self) -> bool:
        if self.state == "open" and self.clock() - self.opened_at >= self.open_seconds:
            self._transition("half_open")
            self._probe_in_flight = False
        if self.state == "closed":
            return True
        if self.state == "half_open" and not self._probe_in_flight:
            self._probe_in_flight = True
            return True
        return False

    def record_success(self) -> None:
        self.failures = 0
        self._probe_in_flight = False
        self._transition("closed")

    def record_failure(self) -> None:
        self._probe_in_flight = False
        self.failures += 1
        if self.state == "half_open" or self.failures >= self.failure_threshold:
            self.opened_at = self.clock()
            self._transition("open", consecutiveFailures=self.failures)


class Bulkhead:
    """Caps concurrent calls to one dependency. Waiting for a slot is bounded: if no slot frees up
    within acquire_timeout the call is rejected instead of queueing (and holding a request) forever."""

    def __init__(self, name: str, max_concurrent: int, acquire_timeout_ms: int = 50):
        self.name = name
        self.max_concurrent = max_concurrent
        self._sem = asyncio.Semaphore(max_concurrent)
        self.acquire_timeout = acquire_timeout_ms / 1000
        self.rejected = 0

    @property
    def in_use(self) -> int:
        return self.max_concurrent - self._sem._value  # noqa: SLF001 - observability only

    @asynccontextmanager
    async def slot(self):
        try:
            await asyncio.wait_for(self._sem.acquire(), timeout=self.acquire_timeout)
        except TimeoutError:
            self.rejected += 1
            raise BulkheadFullError(f"{self.name}: {self.max_concurrent} calls already in flight") from None
        try:
            yield
        finally:
            self._sem.release()
