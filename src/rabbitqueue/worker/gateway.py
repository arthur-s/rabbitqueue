"""Simulated external SMS gateway with realistic latency, errors, and chaos toggles.

Kept 1-to-1 identical to pgqueue.worker.gateway.
"""

from __future__ import annotations

import asyncio
import math
import random
import time
from dataclasses import dataclass
from enum import StrEnum

from rabbitqueue.models import ClaimedSms


class SendOutcome(StrEnum):
    """Result of an SMS provider delivery attempt."""

    SENT = "sent"
    TRANSIENT_ERROR = "transient_error"
    PERMANENT_ERROR = "permanent_error"
    SIMULATED_CRASH = "simulated_crash"


@dataclass(slots=True)
class SendResult:
    """Outcome and measured latency of sending one SMS."""

    outcome: SendOutcome
    latency_ms: float
    error_message: str | None = None


class MockSmsGateway:
    """Async SMS gateway emulator supporting configurable multi-second delays and chaos."""

    def __init__(
        self,
        *,
        mean_latency_ms: float = 2000.0,
        latency_jitter_pct: float = 0.25,
        min_latency_ms: float = 200.0,
        max_latency_ms: float = 15000.0,
        transient_error_rate: float = 0.02,
        permanent_error_rate: float = 0.005,
        seed: int = 42,
    ) -> None:
        self.mean_latency_ms = mean_latency_ms
        self.latency_jitter_pct = latency_jitter_pct
        self.min_latency_ms = min_latency_ms
        self.max_latency_ms = max_latency_ms

        self._base_transient_error_rate = transient_error_rate
        self.transient_error_rate = transient_error_rate
        self.permanent_error_rate = permanent_error_rate
        self.crash_rate = 0.0

        self._rng = random.Random(seed)

    def set_chaos(
        self,
        *,
        transient_error_rate: float | None = None,
        crash_rate: float = 0.0,
    ) -> None:
        """Dynamically adjust error/crash injection rates during Phase 4 chaos testing."""
        if transient_error_rate is not None:
            self.transient_error_rate = transient_error_rate
        self.crash_rate = crash_rate

    def reset_chaos(self) -> None:
        """Restore baseline error rates and disable simulated worker crashes."""
        self.transient_error_rate = self._base_transient_error_rate
        self.crash_rate = 0.0

    def _sample_delay_seconds(self) -> float:
        """Sample a realistic log-normal latency centered on mean_latency_ms."""
        if self.latency_jitter_pct <= 0.0:
            ms = self.mean_latency_ms
        else:
            sigma = self.latency_jitter_pct
            mu = math.log(max(self.mean_latency_ms, 1.0)) - 0.5 * sigma * sigma
            ms = self._rng.lognormvariate(mu, sigma)
            # Occasional 1% slow carrier tail (2x-3x)
            if self._rng.random() < 0.01:
                ms *= self._rng.uniform(1.8, 2.8)
        clamped = max(self.min_latency_ms, min(self.max_latency_ms, ms))
        return clamped / 1000.0

    async def send(self, sms: ClaimedSms) -> SendResult:
        """Simulate sending an SMS over network (must run outside any broker lock)."""
        started = time.perf_counter()
        delay_sec = self._sample_delay_seconds()

        roll = self._rng.random()
        if roll < self.crash_rate:
            # Simulate worker dying mid-flight before ack/nack so broker requeues unacked SMS
            await asyncio.sleep(min(delay_sec * 0.3, 0.5))
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            return SendResult(
                outcome=SendOutcome.SIMULATED_CRASH,
                latency_ms=elapsed_ms,
                error_message="simulated worker crash before ack",
            )

        await asyncio.sleep(delay_sec)
        elapsed_ms = (time.perf_counter() - started) * 1000.0

        roll_after = self._rng.random()
        if roll_after < self.permanent_error_rate:
            return SendResult(
                outcome=SendOutcome.PERMANENT_ERROR,
                latency_ms=elapsed_ms,
                error_message=f"400 invalid destination phone ({sms.phone})",
            )
        if roll_after < self.permanent_error_rate + self.transient_error_rate:
            return SendResult(
                outcome=SendOutcome.TRANSIENT_ERROR,
                latency_ms=elapsed_ms,
                error_message="503 carrier rate limit / temporary gateway timeout",
            )

        return SendResult(outcome=SendOutcome.SENT, latency_ms=elapsed_ms)
