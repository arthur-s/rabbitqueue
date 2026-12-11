"""Backend-agnostic QueueBackend protocol shared identically with pgqueue."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Protocol

from rabbitqueue.models import (
    AccountConfig,
    ClaimedSms,
    NewSmsMessage,
    QueueSnapshot,
    RabbitHealthStats,
)


class QueueBackend(Protocol):
    """Common queue interface compatible across pgqueue and rabbitqueue."""

    async def enqueue_batch(self, messages: Sequence[NewSmsMessage]) -> int:
        """Persist/publish a batch of SMS messages and notify waiting workers."""
        ...

    async def claim_next(
        self,
        worker_id: str,
        lease_duration: timedelta,
        tx_reserved_channels: int,
    ) -> ClaimedSms | None:
        """Claim one eligible SMS on a global channel slot."""
        ...

    async def ack(self, message_id: int, channel_id: int, worker_id: str) -> bool:
        """Mark SMS as sent and release the sending channel."""
        ...

    async def nack(
        self,
        message_id: int,
        channel_id: int,
        worker_id: str,
        error: str,
        permanent: bool,
        backoff: timedelta,
    ) -> str:
        """Handle transient retry or permanent failure and return resulting status."""
        ...

    async def simulate_crash(self, message_id: int, channel_id: int, worker_id: str) -> bool:
        """Simulate abrupt worker crash by dropping the AMQP channel without ack."""
        ...

    async def cancel_campaign(self, campaign_id: int) -> int:
        """Mark a campaign canceled (lazy drop across RabbitMQ workers & retry router)."""
        ...

    async def reclaim_expired_leases(self, backoff: timedelta) -> int:
        """Force-close AMQP channels for locally hung workers whose lease expired."""
        ...

    async def get_snapshot(self) -> QueueSnapshot:
        """Collect current channel occupancy, queue depths, and per-account stats."""
        ...

    async def get_status_counts(self) -> dict[str, int]:
        """Return total message counts grouped by MessageStatus."""
        ...

    async def get_accounts(self) -> dict[int, AccountConfig]:
        """Return all configured accounts keyed by account_id."""
        ...

    async def get_health_stats(self) -> RabbitHealthStats:
        """Query RabbitMQ Management HTTP API for broker RAM, queues, and unacked counts."""
        ...
