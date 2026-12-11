"""Multi-tenant SMS traffic generator driving OTP streams, bulk waves, VIP waves, and chaos.

Kept 1-to-1 identical to pgqueue.loadgen.generator for deterministic comparison.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Callable

from rabbitqueue.broker.protocol import QueueBackend
from rabbitqueue.config import Settings
from rabbitqueue.loadgen.profiles import (
    OTP_ACCOUNT_IDS,
    STD_BULK_IDS,
    VIP_1_ID,
    VIP_2_ID,
    LoadPhase,
    LoadProfile,
)
from rabbitqueue.models import Lane, NewSmsMessage
from rabbitqueue.worker.gateway import MockSmsGateway

logger = logging.getLogger(__name__)


class LoadGenerator:
    """Executes a deterministic 5-phase LoadProfile against any QueueBackend."""

    def __init__(
        self,
        backend: QueueBackend,
        gateway: MockSmsGateway,
        profile: LoadProfile,
        settings: Settings,
        *,
        seed: int = 42,
        on_phase_change: Callable[[LoadPhase], None] | None = None,
        on_enqueued: Callable[[int], None] | None = None,
        on_canceled: Callable[[int], None] | None = None,
    ) -> None:
        self._backend = backend
        self._gateway = gateway
        self._profile = profile
        self._settings = settings
        self._rng = random.Random(seed)
        self._on_phase_change = on_phase_change
        self._on_enqueued = on_enqueued
        self._on_canceled = on_canceled
        self._campaign_seq = 1000
        self._total_enqueued = 0
        self._current_phase: LoadPhase = profile.phases[0]

    @property
    def current_phase(self) -> LoadPhase:
        return self._current_phase

    @property
    def total_enqueued(self) -> int:
        return self._total_enqueued

    def _next_campaign_id(self) -> int:
        self._campaign_seq += 1
        return self._campaign_seq

    def _scaled_count(self, capacity_seconds: float, *, minimum: int = 5) -> int:
        """Compute message count proportional to channel capacity and load_scale."""
        raw = self._settings.theoretical_capacity_rps * capacity_seconds * self._settings.load_scale
        return max(minimum, round(raw))

    def _make_batch(
        self,
        account_id: int,
        count: int,
        lane: Lane,
        *,
        campaign_id: int | None = None,
    ) -> list[NewSmsMessage]:
        prefix = "OTP" if lane == Lane.TRANSACTIONAL else "PROMO"
        max_att = self._settings.max_attempts
        return [
            NewSmsMessage(
                account_id=account_id,
                campaign_id=campaign_id,
                lane=lane,
                phone=f"+79{self._rng.randint(100000000, 999999999)}",
                body=f"[{prefix}] Code/msg #{self._rng.randint(100000, 999999)}",
                max_attempts=max_att,
            )
            for _ in range(count)
        ]

    async def _enqueue(
        self,
        account_id: int,
        count: int,
        lane: Lane,
        *,
        campaign_id: int | None = None,
    ) -> int:
        if count <= 0:
            return 0
        batch = self._make_batch(account_id, count, lane, campaign_id=campaign_id)
        inserted = await self._backend.enqueue_batch(batch)
        self._total_enqueued += inserted
        if self._on_enqueued is not None:
            self._on_enqueued(inserted)
        return inserted

    async def _sleep_or_stop(self, seconds: float, stop_event: asyncio.Event) -> bool:
        """Sleep up to `seconds`, returning True immediately if stop_event fires."""
        if seconds <= 0:
            return stop_event.is_set()
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
            return True
        except TimeoutError:
            return False

    async def _run_otp_stream(
        self,
        phase: LoadPhase,
        phase_stop: asyncio.Event,
        global_stop: asyncio.Event,
    ) -> None:
        """Emit steady transactional OTP SMS across all 10 OTP service accounts."""
        target_rps = max(
            0.1,
            self._settings.theoretical_capacity_rps
            * phase.otp_capacity_ratio
            * self._settings.load_scale,
        )
        mean_interval = 1.0 / target_rps
        while not phase_stop.is_set() and not global_stop.is_set():
            delay = self._rng.expovariate(1.0 / mean_interval)
            delay = min(delay, mean_interval * 4.0)
            try:
                await asyncio.wait_for(phase_stop.wait(), timeout=delay)
                break
            except TimeoutError:
                pass
            if global_stop.is_set() or phase_stop.is_set():
                break
            account_id = self._rng.choice(OTP_ACCOUNT_IDS)
            await self._enqueue(account_id, 1, Lane.TRANSACTIONAL)

    async def _run_phase_workload(
        self,
        phase: LoadPhase,
        stop_event: asyncio.Event,
    ) -> None:
        dur = float(phase.duration_sec)
        active_dur = dur * phase.stop_generation_at_ratio
        phase_stop = asyncio.Event()

        if phase.chaos_enabled:
            self._gateway.set_chaos(
                transient_error_rate=self._settings.gateway_chaos_transient_error_rate,
                crash_rate=self._settings.gateway_chaos_crash_rate,
            )
        else:
            self._gateway.reset_chaos()

        otp_task = asyncio.create_task(self._run_otp_stream(phase, phase_stop, stop_event))
        started = time.monotonic()

        try:
            if phase.name == "baseline":
                wave_interval = max(5.0, active_dur / 4.0)
                wave_size = self._scaled_count(wave_interval * 0.18, minimum=4)
                while (time.monotonic() - started) < active_dur and not stop_event.is_set():
                    await self._enqueue(
                        STD_BULK_IDS[2],
                        wave_size,
                        Lane.BULK,
                        campaign_id=self._next_campaign_id(),
                    )
                    remaining = active_dur - (time.monotonic() - started)
                    if await self._sleep_or_stop(min(wave_interval, remaining), stop_event):
                        break

            elif phase.name == "noisy_neighbor_storm":
                size_a = self._scaled_count(active_dur * 0.52, minimum=25)
                size_b = self._scaled_count(active_dur * 0.44, minimum=20)
                small_c = self._scaled_count(active_dur * 0.04, minimum=5)

                await self._enqueue(
                    STD_BULK_IDS[0], size_a, Lane.BULK, campaign_id=self._next_campaign_id()
                )
                if await self._sleep_or_stop(min(15.0, active_dur * 0.05), stop_event):
                    return
                await self._enqueue(
                    STD_BULK_IDS[1], size_b, Lane.BULK, campaign_id=self._next_campaign_id()
                )

                c_interval = max(6.0, active_dur / 4.0)
                while (time.monotonic() - started) < active_dur and not stop_event.is_set():
                    if await self._sleep_or_stop(
                        min(c_interval, active_dur - (time.monotonic() - started)),
                        stop_event,
                    ):
                        break
                    if (time.monotonic() - started) < active_dur - 2.0:
                        await self._enqueue(
                            STD_BULK_IDS[2],
                            small_c,
                            Lane.BULK,
                            campaign_id=self._next_campaign_id(),
                        )

            elif phase.name == "vip_reservation":
                std_each = self._scaled_count(active_dur * 0.14, minimum=10)
                for acct_id in STD_BULK_IDS:
                    await self._enqueue(
                        acct_id, std_each, Lane.BULK, campaign_id=self._next_campaign_id()
                    )

                if await self._sleep_or_stop(min(20.0, active_dur * 0.06), stop_event):
                    return
                vip1_size = self._scaled_count(active_dur * 0.34, minimum=18)
                vip2_size = self._scaled_count(active_dur * 0.14, minimum=10)
                await self._enqueue(
                    VIP_1_ID, vip1_size, Lane.BULK, campaign_id=self._next_campaign_id()
                )
                await self._enqueue(
                    VIP_2_ID, vip2_size, Lane.BULK, campaign_id=self._next_campaign_id()
                )

                remaining = active_dur - (time.monotonic() - started)
                await self._sleep_or_stop(remaining, stop_event)

            elif phase.name == "chaos_and_failures":
                cancel_campaign_id = self._next_campaign_id()
                cancel_size = self._scaled_count(active_dur * 0.35, minimum=15)
                await self._enqueue(
                    STD_BULK_IDS[3], cancel_size, Lane.BULK, campaign_id=cancel_campaign_id
                )
                await self._enqueue(
                    VIP_1_ID,
                    self._scaled_count(active_dur * 0.25, minimum=12),
                    Lane.BULK,
                    campaign_id=self._next_campaign_id(),
                )
                await self._enqueue(
                    STD_BULK_IDS[0],
                    self._scaled_count(active_dur * 0.20, minimum=10),
                    Lane.BULK,
                    campaign_id=self._next_campaign_id(),
                )

                cancel_after = min(45.0, active_dur * 0.35)
                if not await self._sleep_or_stop(cancel_after, stop_event):
                    canceled = await self._backend.cancel_campaign(cancel_campaign_id)
                    logger.info(
                        "Phase 4: canceled campaign=%d (immediate=%d; RabbitMQ drains lazily)",
                        cancel_campaign_id,
                        canceled,
                    )
                    if self._on_canceled is not None and canceled > 0:
                        self._on_canceled(canceled)

                remaining = active_dur - (time.monotonic() - started)
                await self._sleep_or_stop(remaining, stop_event)

            else:  # soak_and_drain
                mix_size = self._scaled_count(active_dur * 0.22, minimum=8)
                await self._enqueue(
                    VIP_1_ID, mix_size, Lane.BULK, campaign_id=self._next_campaign_id()
                )
                await self._enqueue(
                    STD_BULK_IDS[0], mix_size, Lane.BULK, campaign_id=self._next_campaign_id()
                )
                await self._enqueue(
                    STD_BULK_IDS[1], mix_size, Lane.BULK, campaign_id=self._next_campaign_id()
                )

                remaining_active = active_dur - (time.monotonic() - started)
                await self._sleep_or_stop(remaining_active, stop_event)

                phase_stop.set()
                drain_tail = dur - (time.monotonic() - started)
                await self._sleep_or_stop(drain_tail, stop_event)
        finally:
            phase_stop.set()
            otp_task.cancel()
            await asyncio.gather(otp_task, return_exceptions=True)

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run all load phases in order until duration elapses or stop_event is set."""
        try:
            for phase in self._profile.phases:
                if stop_event.is_set():
                    break
                self._current_phase = phase
                logger.info(
                    "Starting phase %d/%d: %s (%ds) — %s",
                    phase.index,
                    len(self._profile.phases),
                    phase.name,
                    phase.duration_sec,
                    phase.description,
                )
                if self._on_phase_change is not None:
                    self._on_phase_change(phase)
                await self._run_phase_workload(phase, stop_event)
        finally:
            self._gateway.reset_chaos()
