from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """Bounded retry: attempt 1 is the first delivery; attempt n+1 waits delays_ms[n-1] (+/- jitter).
    After len(delays_ms) retries the message goes to the DLQ. Never infinite."""

    delays_ms: tuple[int, ...]
    jitter: float = 0.2

    @property
    def max_attempts(self) -> int:
        return len(self.delays_ms) + 1

    def tier_for(self, attempt: int) -> int | None:
        """Retry tier (0-based) to use after `attempt` failed, or None if attempts are exhausted."""
        if attempt < 1:
            raise ValueError("attempt starts at 1")
        return attempt - 1 if attempt <= len(self.delays_ms) else None

    def delay_ms(self, tier: int, rng: random.Random | None = None) -> int:
        base = self.delays_ms[tier]
        r = (rng or random).uniform(-self.jitter, self.jitter)
        return max(1, int(base * (1 + r)))
