"""Tests for Anthropic vision rate limiter."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from backend.vision import claude_rate_limit as rl


@pytest.fixture(autouse=True)
def _restore_limiter_globals(monkeypatch) -> None:
    """The bucket is module state that acquire_vision_slot rebinds; record the current
    values so monkeypatch puts them back and no test leaves a drained bucket behind."""
    monkeypatch.setattr(rl, "_tokens", rl._tokens)
    monkeypatch.setattr(rl, "_last_refill", rl._last_refill)


def test_acquire_vision_slot_blocks_when_bucket_empty(monkeypatch) -> None:
    monkeypatch.setenv("ANTHROPIC_VISION_RPM", "60")  # 1 token per second
    now = [100.0]
    slept: list[float] = []

    def _sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += seconds

    # Fake clock and zero jitter: the limiter's own time and sleep, not the wall clock.
    monkeypatch.setattr(
        rl, "time", SimpleNamespace(monotonic=lambda: now[0], sleep=_sleep)
    )
    monkeypatch.setattr(rl.random, "uniform", lambda a, b: 0.0)
    monkeypatch.setattr(rl, "_tokens", 0.0)
    monkeypatch.setattr(rl, "_last_refill", now[0])
    rl.acquire_vision_slot(cost=1.0)
    rl.acquire_vision_slot(cost=1.0)
    # An empty bucket refilling at 1/s makes each acquire wait for one token: ~2 s in all.
    assert len(slept) == 2
    assert sum(slept) == pytest.approx(2.0)
    assert slept[0] == pytest.approx(1.0)


def test_anthropic_messages_create_retries_429(monkeypatch) -> None:
    monkeypatch.setenv("ANTHROPIC_VISION_RPM", "120")
    monkeypatch.setenv("ANTHROPIC_VISION_MAX_RETRIES", "3")
    client = MagicMock()
    err = Exception("429 rate limit")
    err.status_code = 429
    ok = MagicMock()
    client.messages.create.side_effect = [err, ok]
    from backend.llm import client as llm

    with patch.object(rl, "acquire_vision_slot"):
        with patch.object(llm, "_sleep"):
            out = rl.anthropic_messages_create(client, model="m", max_tokens=1, messages=[])
    assert out is ok
    assert client.messages.create.call_count == 2
