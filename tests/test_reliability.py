"""Integration tests for TTL/DLX retries, crashes, lease recovery, cancellation, and contention."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

from rabbitqueue.broker.repository import RabbitQueueBackend
from rabbitqueue.models import Lane, NewSmsMessage
from rabbitqueue.worker.maintenance import promote_retry_ready_once

LEASE = timedelta(seconds=30)


def _msgs(
    account_id: int, count: int, *, campaign_id: int | None = None, max_attempts: int = 3
) -> list[NewSmsMessage]:
    return [
        NewSmsMessage(
            account_id=account_id,
            campaign_id=campaign_id,
            phone=f"+7922000{i:04d}",
            body=f"msg #{i}",
            lane=Lane.BULK,
            max_attempts=max_attempts,
        )
        for i in range(count)
    ]


async def test_tiered_ttl_dlx_retries_until_dead_and_permanent_fails(
    tiered_backend: RabbitQueueBackend,
) -> None:
    """Broker-native TTL+DLX retries up to max_attempts -> dead (sms.dlq); permanent -> failed."""
    await tiered_backend.enqueue_batch(_msgs(account_id=3, count=1, max_attempts=2))

    # Attempt 1 -> transient -> sms.retry.bulk.1 (TTL=100ms) -> DLX back to sms.bulk
    c1 = await tiered_backend.claim_next("w-1", LEASE, tx_reserved_channels=2)
    assert c1 is not None and c1.attempts == 1
    st1 = await tiered_backend.nack(
        c1.message_id, c1.channel_id, "w-1", "503 temporary", False, timedelta(milliseconds=100)
    )
    assert st1 == "scheduled"

    # Wait for RabbitMQ TTL (100ms) + DLX routing back into sms.bulk
    c2 = None
    for _ in range(30):
        await asyncio.sleep(0.05)
        c2 = await tiered_backend.claim_next("w-1", LEASE, tx_reserved_channels=2)
        if c2 is not None:
            break
    assert c2 is not None
    assert c2.message_id == c1.message_id
    assert c2.attempts == 2

    # Attempt 2 (== max_attempts) -> dead (routed to sms.dlq)
    st2 = await tiered_backend.nack(
        c2.message_id, c2.channel_id, "w-1", "503 exhausted", False, timedelta(milliseconds=100)
    )
    assert st2 == "dead"

    # Permanent error -> failed immediately on attempt 1 (routed to sms.failed)
    await tiered_backend.enqueue_batch(_msgs(account_id=3, count=1, max_attempts=3))
    c3 = await tiered_backend.claim_next("w-1", LEASE, tx_reserved_channels=2)
    assert c3 is not None
    st3 = await tiered_backend.nack(
        c3.message_id, c3.channel_id, "w-1", "400 bad phone", True, timedelta(0)
    )
    assert st3 == "failed"

    counts = await tiered_backend.get_status_counts()
    assert counts.get("dead") == 1
    assert counts.get("failed") == 1


async def test_per_tenant_ttl_dlx_and_retry_router_until_dead(
    per_tenant_backend: RabbitQueueBackend,
) -> None:
    """Per-tenant retries expire via retry.wait.1 -> retry.ready -> RetryRouter -> acct queue."""
    await per_tenant_backend.enqueue_batch(_msgs(account_id=3, count=1, max_attempts=2))

    c1 = await per_tenant_backend.claim_next("w-1", LEASE, tx_reserved_channels=2)
    assert c1 is not None and c1.attempts == 1
    st1 = await per_tenant_backend.nack(
        c1.message_id, c1.channel_id, "w-1", "503", False, timedelta(milliseconds=100)
    )
    assert st1 == "scheduled"

    # Wait for TTL (100ms) -> sms.retry.ready, then run RetryRouter promoter
    promoted = 0
    for _ in range(30):
        await asyncio.sleep(0.05)
        promoted = await promote_retry_ready_once(per_tenant_backend)
        if promoted > 0:
            break
    assert promoted == 1

    c2 = await per_tenant_backend.claim_next("w-1", LEASE, tx_reserved_channels=2)
    assert c2 is not None
    assert c2.message_id == c1.message_id
    assert c2.attempts == 2

    st2 = await per_tenant_backend.nack(
        c2.message_id, c2.channel_id, "w-1", "503", False, timedelta(milliseconds=100)
    )
    assert st2 == "dead"


async def test_simulated_crash_requeues_sms_and_channel_token(
    per_tenant_backend: RabbitQueueBackend,
) -> None:
    """Dropping worker AMQP channel causes RabbitMQ to requeue both channel token and SMS."""
    await per_tenant_backend.enqueue_batch(_msgs(account_id=3, count=1))
    c1 = await per_tenant_backend.claim_next("w-crash", LEASE, tx_reserved_channels=2)
    assert c1 is not None and c1.attempts == 1

    assert await per_tenant_backend.simulate_crash(c1.message_id, c1.channel_id, "w-crash") is True

    # Brief pause for RabbitMQ broker-side channel close requeue
    c2 = None
    for _ in range(20):
        c2 = await per_tenant_backend.claim_next("w-healthy", LEASE, tx_reserved_channels=2)
        if c2 is not None:
            break
        await asyncio.sleep(0.03)

    assert c2 is not None
    assert c2.message_id == c1.message_id
    assert c2.attempts == 2
    assert await per_tenant_backend.ack(c2.message_id, c2.channel_id, "w-healthy") is True


async def test_reaper_reclaims_expired_lease_and_blocks_zombie_worker(
    tiered_backend: RabbitQueueBackend,
) -> None:
    """Expired lease forces AMQP channel close; late ack/nack from zombie worker are rejected."""
    await tiered_backend.enqueue_batch(_msgs(account_id=3, count=1))
    first = await tiered_backend.claim_next("worker-zombie", LEASE, tx_reserved_channels=2)
    assert first is not None

    # Force lease expiration without sleeping 30s
    delivery = tiered_backend._in_flight[(first.message_id, first.channel_id)]  # noqa: SLF001
    delivery.lease_until = datetime.now(UTC) - timedelta(seconds=5)

    reclaimed = await tiered_backend.reclaim_expired_leases(backoff=timedelta(0))
    assert reclaimed == 1

    second = None
    for _ in range(20):
        second = await tiered_backend.claim_next("worker-fresh", LEASE, tx_reserved_channels=2)
        if second is not None:
            break
        await asyncio.sleep(0.03)

    assert second is not None
    assert second.message_id == first.message_id
    assert second.attempts == 2

    # Zombie worker late ack & nack must both be rejected
    assert await tiered_backend.ack(first.message_id, first.channel_id, "worker-zombie") is False
    stale = await tiered_backend.nack(
        first.message_id,
        first.channel_id,
        "worker-zombie",
        error="late error",
        permanent=True,
        backoff=timedelta(0),
    )
    assert stale == "stale"

    # Fresh worker finishes cleanly
    assert await tiered_backend.ack(second.message_id, second.channel_id, "worker-fresh") is True
    counts = await tiered_backend.get_status_counts()
    assert counts.get("sent") == 1


async def test_lazy_cancel_campaign_both_topologies(
    any_backend: RabbitQueueBackend,
) -> None:
    """Canceling a campaign drops remaining queued messages lazily without touching in-flight."""
    backend = any_backend
    await backend.enqueue_batch(_msgs(account_id=3, count=20, campaign_id=777))

    in_flight_1 = await backend.claim_next("w-1", LEASE, tx_reserved_channels=2)
    in_flight_2 = await backend.claim_next("w-2", LEASE, tx_reserved_channels=2)
    assert in_flight_1 is not None and in_flight_2 is not None

    # Mark campaign canceled (RabbitMQ lazy tombstone)
    await backend.cancel_campaign(777)

    # Next claim drains and discards all 18 remaining canceled messages without returning any
    drained = await backend.claim_next("w-3", LEASE, tx_reserved_channels=2)
    assert drained is None

    # In-flight messages complete normally
    assert await backend.ack(in_flight_1.message_id, in_flight_1.channel_id, "w-1") is True
    assert await backend.ack(in_flight_2.message_id, in_flight_2.channel_id, "w-2") is True

    counts = await backend.get_status_counts()
    assert counts == {"sent": 2, "canceled": 18}


async def test_high_contention_20_workers_respects_10_channel_limit(
    any_backend: RabbitQueueBackend,
) -> None:
    """20 concurrent workers + 6 producers must never exceed 10 channels or duplicate msgs."""
    backend = any_backend
    for acct_id in (1, 2, 3, 4, 5, 8, 9):
        await backend.enqueue_batch(_msgs(account_id=acct_id, count=10))

    async def claim_task(idx: int):
        return await backend.claim_next(f"race-w-{idx}", LEASE, tx_reserved_channels=2)

    async def insert_task(idx: int):
        return await backend.enqueue_batch(_msgs(account_id=3 + (idx % 3), count=5))

    results = await asyncio.gather(
        *[claim_task(i) for i in range(20)],
        *[insert_task(i) for i in range(6)],
    )
    claimed = [r for r in results[:20] if r is not None]
    msg_ids = [c.message_id for c in claimed]
    channel_ids = [c.channel_id for c in claimed]

    assert 1 <= len(claimed) <= 10
    assert len(set(msg_ids)) == len(msg_ids)
    assert len(set(channel_ids)) == len(channel_ids)


async def test_live_queue_depth_and_drain_to_zero(any_backend: RabbitQueueBackend) -> None:
    """Queue depths and status counts must reflect live broker state without RobustChannel cache."""
    backend = any_backend

    # Prime passive queue inspection when queues are empty (previously froze RobustChannel cache!)
    snap0 = await backend.get_snapshot()
    counts0 = await backend.get_status_counts()
    assert snap0.bulk_queue_depth == 0
    assert counts0.get("queued", 0) == 0
    assert counts0.get("processing", 0) == 0

    await backend.enqueue_batch(_msgs(account_id=3, count=5))
    snap1 = await backend.get_snapshot()
    counts1 = await backend.get_status_counts()
    assert snap1.bulk_queue_depth == 5
    assert counts1.get("queued", 0) == 5

    c1 = await backend.claim_next("w-drain-1", LEASE, tx_reserved_channels=2)
    c2 = await backend.claim_next("w-drain-2", LEASE, tx_reserved_channels=2)
    assert c1 is not None and c2 is not None

    snap2 = await backend.get_snapshot()
    counts2 = await backend.get_status_counts()
    assert snap2.bulk_queue_depth == 3
    assert counts2.get("queued", 0) == 3
    assert counts2.get("processing", 0) == 2

    assert await backend.ack(c1.message_id, c1.channel_id, "w-drain-1") is True
    assert await backend.ack(c2.message_id, c2.channel_id, "w-drain-2") is True

    for idx in range(3):
        c = await backend.claim_next(f"w-drain-rest-{idx}", LEASE, tx_reserved_channels=2)
        assert c is not None
        assert await backend.ack(c.message_id, c.channel_id, f"w-drain-rest-{idx}") is True

    snap_end = await backend.get_snapshot()
    counts_end = await backend.get_status_counts()
    assert snap_end.bulk_queue_depth == 0
    assert counts_end.get("queued", 0) == 0
    assert counts_end.get("scheduled", 0) == 0
    assert counts_end.get("processing", 0) == 0
    assert counts_end.get("sent", 0) == 5
