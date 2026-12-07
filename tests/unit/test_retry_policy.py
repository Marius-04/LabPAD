import random

import pytest

from pad.common.retry import RetryPolicy


def test_attempts_are_bounded():
    p = RetryPolicy((100, 200, 400))
    assert p.max_attempts == 4
    assert [p.tier_for(a) for a in (1, 2, 3, 4, 5)] == [0, 1, 2, None, None]


def test_attempt_must_start_at_one():
    with pytest.raises(ValueError):
        RetryPolicy((100,)).tier_for(0)


def test_jitter_stays_within_bounds_and_varies():
    p = RetryPolicy((1000,), jitter=0.2)
    rng = random.Random(7)
    samples = [p.delay_ms(0, rng) for _ in range(500)]
    assert all(800 <= s <= 1200 for s in samples)
    assert len(set(samples)) > 50  # spread out -> no synchronized retry storm


def test_no_jitter_is_exact():
    assert RetryPolicy((250, 500), jitter=0).delay_ms(1) == 500
