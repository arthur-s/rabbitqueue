"""Async worker pool executing Claim -> Send -> Ack/Nack lifecycle against RabbitMQ."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from rabbitqueue.broker.repository import RabbitQueueBackend
from rabbitqueue.models import AccountConfig, ClaimedSms
from rabbitqueue.worker.gateway import MockSmsGateway, SendOutcome, SendResult

logger = logging.getLogger(__name__)

ClaimLatencyCallback = Callable[[float], None]
DeliveryCallback = Callable[[ClaimedSms, SendResult, str, datetime], None]
CrashCallback = Callable[[ClaimedSms], None]


class WorkerPool:
    """Manages N concurrent async workers sharing the global AMQP channel token pool."""

    def __init__(
        self,
        backend: RabbitQueueBackend,
        gateway: MockSmsGateway,
        *,
        worker_prefix: str = "worker",
        concurrency: int = 10,
        lease_duration: timedelta = timedelta(seconds=30),
        tx_reserved_channels: int = 2,
        retry_base_backoff_seconds: float = 5.0,
        poll_fallback_seconds: float = 1.0,
        contention_jitter_ms: int = 15,
        accounts: dict[int, AccountConfig] | None = None,
        on_claim_latency: ClaimLatencyCallback | None = None,
        on_delivery: DeliveryCallback | None = None,
        on_simulated_crash: CrashCallback | None = None,
    ) -> None:
        self._backend = backend
        self._gateway = gateway
        self._worker_prefix = worker_prefix
        self._concurrency = concurrency
        self._lease_duration = lease_duration
        self._tx_reserved_channels = tx_reserved_channels
        self._retry_base_backoff = retry_base_backoff_seconds
        self._poll_fallback = poll_fallback_seconds
        self._contention_jitter_ms = contention_jitter_ms
        self._accounts = accounts or {}
        self._on_claim_latency = on_claim_latency
        self._on_delivery = on_delivery
        self._on_simulated_crash = on_simulated_crash

    async def _worker_loop(self, worker_id: str, stop_event: asyncio.Event) -> None:
        rng = random.Random(hash(worker_id))
        last_gen = self._backend.wakeup_generation
        consecutive_empty = 0

        while not stop_event.is_set():
            try:
                t0 = time.perf_counter()
                claimed = await self._backend.claim_next(
                    worker_id=worker_id,
                    lease_duration=self._lease_duration,
                    tx_reserved_channels=self._tx_reserved_channels,
                )
                claim_ms = (time.perf_counter() - t0) * 1000.0
                if self._on_claim_latency is not None:
                    self._on_claim_latency(claim_ms)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.exception("Worker %s claim error: %s", worker_id, exc)
                await asyncio.sleep(0.5)
                continue

            if claimed is None:
                consecutive_empty += 1
                if consecutive_empty <= 2:
                    jitter_sec = rng.uniform(0.005, max(0.01, self._contention_jitter_ms / 1000.0))
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop_event.wait(), timeout=jitter_sec)
                    continue

                last_gen = await self._backend.wait_for_wakeup(
                    last_gen, timeout=self._poll_fallback
                )
                consecutive_empty = 0
                continue

            consecutive_empty = 0
            # Send SMS strictly OUTSIDE any scheduler lock
            result = await self._gateway.send(claimed)
            finished_at = datetime.now(UTC)

            if result.outcome == SendOutcome.SIMULATED_CRASH:
                # Drop AMQP channel without ack so RabbitMQ immediately requeues SMS & channel token
                with contextlib.suppress(Exception):
                    await self._backend.simulate_crash(
                        message_id=claimed.message_id,
                        channel_id=claimed.channel_id,
                        worker_id=worker_id,
                    )
                if self._on_simulated_crash is not None:
                    self._on_simulated_crash(claimed)
                # Brief reconnect backoff simulating worker recovery
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=0.2)
                continue

            try:
                if result.outcome == SendOutcome.SENT:
                    acked = await self._backend.ack(
                        message_id=claimed.message_id,
                        channel_id=claimed.channel_id,
                        worker_id=worker_id,
                    )
                    final_status = "sent" if acked else "stale"
                elif result.outcome == SendOutcome.PERMANENT_ERROR:
                    final_status = await self._backend.nack(
                        message_id=claimed.message_id,
                        channel_id=claimed.channel_id,
                        worker_id=worker_id,
                        error=result.error_message or "permanent error",
                        permanent=True,
                        backoff=timedelta(0),
                    )
                else:
                    backoff_sec = self._retry_base_backoff * (2 ** max(0, claimed.attempts - 1))
                    final_status = await self._backend.nack(
                        message_id=claimed.message_id,
                        channel_id=claimed.channel_id,
                        worker_id=worker_id,
                        error=result.error_message or "transient error",
                        permanent=False,
                        backoff=timedelta(seconds=backoff_sec),
                    )

                if self._on_delivery is not None:
                    self._on_delivery(claimed, result, final_status, finished_at)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    "Worker %s ack/nack error on msg=%s: %s",
                    worker_id,
                    claimed.message_id,
                    exc,
                )

    async def run(self, stop_event: asyncio.Event) -> None:
        """Launch worker tasks and wait for graceful shutdown on stop_event."""
        tasks = [
            asyncio.create_task(
                self._worker_loop(f"{self._worker_prefix}-{i}", stop_event),
                name=f"rabbitqueue-{self._worker_prefix}-{i}",
            )
            for i in range(1, self._concurrency + 1)
        ]
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
