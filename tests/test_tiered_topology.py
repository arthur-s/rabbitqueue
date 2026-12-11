"""Integration tests for classic 'tiered' RabbitMQ topology (sms.tx, sms.vip, sms.bulk)."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from rabbitqueue.broker.repository import RabbitQueueBackend
from rabbitqueue.models import Lane, NewSmsMessage

LEASE = timedelta(seconds=30)


def _bulk(account_id: int, count: int) -> list[NewSmsMessage]:
    return [
        NewSmsMessage(
            account_id=account_id,
            phone=f"+7900000{i:04d}",
            body=f"bulk #{i}",
            lane=Lane.BULK,
        )
        for i in range(count)
    ]


def _tx(account_id: int, count: int) -> list[NewSmsMessage]:
    return [
        NewSmsMessage(
            account_id=account_id,
            phone=f"+7911000{i:04d}",
            body=f"OTP #{i}",
            lane=Lane.TRANSACTIONAL,
        )
        for i in range(count)
    ]


async def test_tiered_otp_bypasses_large_bulk_queue(tiered_backend: RabbitQueueBackend) -> None:
    """sms.tx priority queue must serve OTP immediately despite a large sms.bulk backlog."""
    await tiered_backend.enqueue_batch(_bulk(account_id=3, count=200))

    for i in range(8):
        claimed = await tiered_backend.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        assert claimed is not None
        assert claimed.account_id == 3

    # 2 OTP messages arrive into sms.tx
    await tiered_backend.enqueue_batch(_tx(account_id=8, count=1) + _tx(account_id=9, count=1))

    c9 = await tiered_backend.claim_next("w-8", LEASE, tx_reserved_channels=2)
    c10 = await tiered_backend.claim_next("w-9", LEASE, tx_reserved_channels=2)
    assert c9 is not None and c10 is not None
    assert {c9.account_id, c10.account_id} == {8, 9}
    assert c9.lane == Lane.TRANSACTIONAL and c10.lane == Lane.TRANSACTIONAL


async def test_tiered_vip_gets_priority_over_bulk(tiered_backend: RabbitQueueBackend) -> None:
    """sms.vip takes freed channels ahead of sms.bulk while below combined VIP quota."""
    await tiered_backend.enqueue_batch(_bulk(account_id=3, count=40))

    claims = []
    for i in range(10):
        c = await tiered_backend.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        assert c is not None
        claims.append(c)

    # Free 4 channels, then VIP-1 submits messages to sms.vip
    for idx, c in enumerate(claims[:4]):
        assert await tiered_backend.ack(c.message_id, c.channel_id, f"w-{idx}") is True

    await tiered_backend.enqueue_batch(_bulk(account_id=1, count=15))

    vip_claims = []
    for i in range(4):
        c = await tiered_backend.claim_next(f"w-vip-{i}", LEASE, tx_reserved_channels=2)
        assert c is not None
        vip_claims.append(c)

    assert [c.account_id for c in vip_claims] == [1, 1, 1, 1]


async def test_tiered_shows_fifo_noisy_neighbor_in_bulk(
    tiered_backend: RabbitQueueBackend,
) -> None:
    """Classic tiered sms.bulk is FIFO: std_bulk_a blocks std_bulk_b (honest HoL demonstration)."""
    await tiered_backend.enqueue_batch(_bulk(account_id=3, count=20))
    await tiered_backend.enqueue_batch(_bulk(account_id=4, count=20))

    claimed_accounts: list[int] = []
    for i in range(6):
        c = await tiered_backend.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        assert c is not None
        claimed_accounts.append(c.account_id)

    # In classic tiered RabbitMQ, all 6 come from account 3 (FIFO head-of-line blocking)
    assert claimed_accounts == [3, 3, 3, 3, 3, 3]


async def test_tiered_enforces_global_channel_limit(tiered_backend: RabbitQueueBackend) -> None:
    """Token queue sms.channels.tokens strictly enforces <= 10 parallel channels."""
    await tiered_backend.enqueue_batch(_bulk(account_id=3, count=30))

    claimed = []
    for i in range(15):
        c = await tiered_backend.claim_next(f"w-{i}", LEASE, tx_reserved_channels=2)
        if c is not None:
            claimed.append(c)

    assert len(claimed) == 10
    assert len({c.channel_id for c in claimed}) == 10


async def test_tiered_management_api_health_stats(tiered_backend: RabbitQueueBackend) -> None:
    """Management HTTP API returns live broker version, RAM, queues, and ready/unacked counts."""
    await tiered_backend.enqueue_batch(_bulk(account_id=3, count=5))
    c1 = await tiered_backend.claim_next("w-health", LEASE, tx_reserved_channels=2)
    assert c1 is not None

    # RabbitMQ Management stats refresh asynchronously after queue creation
    health = await tiered_backend.get_health_stats()
    for _ in range(60):
        if (
            health.connections_count >= 1
            and health.messages_ready == 4
            and health.messages_unacked == 1
        ):
            break
        await asyncio.sleep(0.1)
        health = await tiered_backend.get_health_stats()

    assert health.broker_version.startswith("RabbitMQ")
    assert health.memory_mb > 0.0
    assert health.queues_count >= 14
    assert health.connections_count >= 1
    assert health.messages_ready == 4
    assert health.messages_unacked == 1
