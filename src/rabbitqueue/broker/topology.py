"""RabbitMQ topology definitions for 'tiered' and 'per-tenant' modes, retry/DLX, and tokens."""

from __future__ import annotations

import contextlib
import json
import logging

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractChannel, AbstractRobustConnection
from aiormq.exceptions import ChannelPreconditionFailed

from rabbitqueue.config import Settings, TopologyMode
from rabbitqueue.models import AccountConfig, AccountTier, Lane

logger = logging.getLogger(__name__)

# Exchanges
EXCHANGE_MAIN = "sms.exchange"
EXCHANGE_RETRY = "sms.retry.exchange"
EXCHANGE_DLX = "sms.dlx"
EXCHANGE_WAKEUP = "sms.wakeup"
EXCHANGE_EVENTS = "sms.events"
EXCHANGE_CONTROL = "sms.control"

# Shared infrastructure queues
QUEUE_TOKENS = "sms.channels.tokens"
QUEUE_DLQ = "sms.dlq"
QUEUE_FAILED = "sms.failed"
QUEUE_RETRY_READY = "sms.retry.ready"

# Tiered mode primary queues
QUEUE_TX = "sms.tx"
QUEUE_VIP = "sms.vip"
QUEUE_BULK = "sms.bulk"
TIERED_TIERS = ("tx", "vip", "bulk")
RETRY_BUCKETS = (1, 2, 3)


def retry_bucket_ttls_ms(base_backoff_seconds: float) -> dict[int, int]:
    """Compute exponential TTL durations in milliseconds for retry buckets 1..3."""
    base_ms = max(50, int(round(base_backoff_seconds * 1000.0)))
    return {
        1: base_ms,
        2: base_ms * 2,
        3: base_ms * 4,
    }


def retry_bucket_for_attempt(attempt: int) -> int:
    """Map 1-based attempt number to retry delay bucket 1..3."""
    return min(3, max(1, attempt))


def tiered_routing_key(account: AccountConfig, lane: Lane) -> str:
    """Return routing key for 'tiered' mode: 'tx', 'vip', or 'bulk'."""
    if lane == Lane.TRANSACTIONAL:
        return "tx"
    if account.tier == AccountTier.VIP:
        return "vip"
    return "bulk"


def per_tenant_routing_key(account_id: int, lane: Lane) -> str:
    """Return routing key for 'per-tenant' mode: 'acct.<id>.tx' or 'acct.<id>.bulk'."""
    suffix = "tx" if lane == Lane.TRANSACTIONAL else "bulk"
    return f"acct.{account_id}.{suffix}"


def per_tenant_queue_name(account_id: int, lane: Lane) -> str:
    """Return queue name for 'per-tenant' mode: 'sms.acct.<id>.tx' or 'sms.acct.<id>.bulk'."""
    suffix = "tx" if lane == Lane.TRANSACTIONAL else "bulk"
    return f"sms.acct.{account_id}.{suffix}"


def routing_key_for(topology: TopologyMode, account: AccountConfig, lane: Lane) -> str:
    """Return the main-exchange routing key for a message in the active topology."""
    if topology == "tiered":
        return tiered_routing_key(account, lane)
    return per_tenant_routing_key(account.id, lane)


def tiered_retry_queue_name(tier: str, bucket: int) -> str:
    return f"sms.retry.{tier}.{bucket}"


def tiered_retry_routing_key(tier: str, bucket: int) -> str:
    return f"retry.{tier}.{bucket}"


def per_tenant_retry_queue_name(bucket: int) -> str:
    return f"sms.retry.wait.{bucket}"


def per_tenant_retry_routing_key(bucket: int) -> str:
    return f"retry.wait.{bucket}"


def all_primary_queues(topology: TopologyMode, accounts: dict[int, AccountConfig]) -> list[str]:
    """Return all active main SMS queues for the selected topology."""
    if topology == "tiered":
        return [QUEUE_TX, QUEUE_VIP, QUEUE_BULK]
    queues: list[str] = []
    for acct_id in sorted(accounts):
        queues.append(per_tenant_queue_name(acct_id, Lane.TRANSACTIONAL))
        queues.append(per_tenant_queue_name(acct_id, Lane.BULK))
    return queues


def all_retry_queues(topology: TopologyMode) -> list[str]:
    """Return all delayed retry queues for the selected topology."""
    if topology == "tiered":
        return [
            tiered_retry_queue_name(tier, bucket)
            for tier in TIERED_TIERS
            for bucket in RETRY_BUCKETS
        ]
    return [per_tenant_retry_queue_name(bucket) for bucket in RETRY_BUCKETS] + [QUEUE_RETRY_READY]


def all_known_queues(accounts: dict[int, AccountConfig]) -> list[str]:
    """Return the union of all queues across BOTH topologies for clean broker reset."""
    names: list[str] = [
        QUEUE_TOKENS,
        QUEUE_DLQ,
        QUEUE_FAILED,
        QUEUE_RETRY_READY,
        QUEUE_TX,
        QUEUE_VIP,
        QUEUE_BULK,
    ]
    for tier in TIERED_TIERS:
        for bucket in RETRY_BUCKETS:
            names.append(tiered_retry_queue_name(tier, bucket))
    for bucket in RETRY_BUCKETS:
        names.append(per_tenant_retry_queue_name(bucket))
    for acct_id in sorted(accounts):
        names.append(per_tenant_queue_name(acct_id, Lane.TRANSACTIONAL))
        names.append(per_tenant_queue_name(acct_id, Lane.BULK))
    return names


async def _declare_queue_with_ttl_reconcile(
    connection: AbstractRobustConnection,
    channel: AbstractChannel,
    queue_name: str,
    arguments: dict[str, object],
) -> tuple[AbstractChannel, aio_pika.abc.AbstractQueue]:
    """Declare a TTL queue, recreating it cleanly if empty and TTL arguments changed."""
    try:
        queue = await channel.declare_queue(queue_name, durable=True, arguments=arguments)
        return channel, queue
    except ChannelPreconditionFailed:
        # Channel closes on PRECONDITION_FAILED in AMQP; open a fresh channel and recreate if empty
        fresh = await connection.channel(publisher_confirms=True)
        await fresh.queue_delete(queue_name, if_empty=True)
        queue = await fresh.declare_queue(queue_name, durable=True, arguments=arguments)
        return fresh, queue


async def init_topology(
    connection: AbstractRobustConnection,
    settings: Settings,
    accounts: dict[int, AccountConfig],
    *,
    reseed_tokens: bool = True,
    dedicated_channels: dict[int, int] | None = None,
) -> list[str]:
    """Declare exchanges, queues, retry/DLX bindings, and seed N channel tokens."""
    ch = await connection.channel(publisher_confirms=True)
    declared: list[str] = []
    try:
        # 1. Core exchanges
        ex_main = await ch.declare_exchange(EXCHANGE_MAIN, ExchangeType.DIRECT, durable=True)
        ex_retry = await ch.declare_exchange(EXCHANGE_RETRY, ExchangeType.DIRECT, durable=True)
        ex_dlx = await ch.declare_exchange(EXCHANGE_DLX, ExchangeType.DIRECT, durable=True)
        await ch.declare_exchange(EXCHANGE_WAKEUP, ExchangeType.FANOUT, durable=False)
        await ch.declare_exchange(EXCHANGE_EVENTS, ExchangeType.FANOUT, durable=False)
        await ch.declare_exchange(EXCHANGE_CONTROL, ExchangeType.FANOUT, durable=False)

        # 2. Terminal DLQ & Failed queues
        q_dlq = await ch.declare_queue(QUEUE_DLQ, durable=True)
        await q_dlq.bind(ex_dlx, routing_key="dlq")
        declared.append(QUEUE_DLQ)

        q_failed = await ch.declare_queue(QUEUE_FAILED, durable=True)
        await q_failed.bind(ex_dlx, routing_key="failed")
        declared.append(QUEUE_FAILED)

        # 3. Topology-specific primary & retry/DLX queues
        ttls = retry_bucket_ttls_ms(settings.retry_base_backoff_seconds)

        if settings.topology == "tiered":
            for tier in TIERED_TIERS:
                q_name = f"sms.{tier}"
                q = await ch.declare_queue(q_name, durable=True)
                await q.bind(ex_main, routing_key=tier)
                declared.append(q_name)

                for bucket, ttl_ms in ttls.items():
                    rq_name = tiered_retry_queue_name(tier, bucket)
                    ch, rq = await _declare_queue_with_ttl_reconcile(
                        connection,
                        ch,
                        rq_name,
                        arguments={
                            "x-message-ttl": ttl_ms,
                            "x-dead-letter-exchange": EXCHANGE_MAIN,
                            "x-dead-letter-routing-key": tier,
                        },
                    )
                    # Re-fetch exchange handles in case channel was reopened
                    ex_retry = await ch.get_exchange(EXCHANGE_RETRY, ensure=False)
                    await rq.bind(ex_retry, routing_key=tiered_retry_routing_key(tier, bucket))
                    declared.append(rq_name)
        else:
            # per-tenant mode: 2 queues per account + 3 shared delay buckets + retry.ready
            for acct_id in sorted(accounts):
                for lane in (Lane.TRANSACTIONAL, Lane.BULK):
                    q_name = per_tenant_queue_name(acct_id, lane)
                    rk = per_tenant_routing_key(acct_id, lane)
                    q = await ch.declare_queue(q_name, durable=True)
                    await q.bind(ex_main, routing_key=rk)
                    declared.append(q_name)

            q_ready = await ch.declare_queue(QUEUE_RETRY_READY, durable=True)
            await q_ready.bind(ex_retry, routing_key="retry.ready")
            declared.append(QUEUE_RETRY_READY)

            for bucket, ttl_ms in ttls.items():
                rq_name = per_tenant_retry_queue_name(bucket)
                ch, rq = await _declare_queue_with_ttl_reconcile(
                    connection,
                    ch,
                    rq_name,
                    arguments={
                        "x-message-ttl": ttl_ms,
                        "x-dead-letter-exchange": EXCHANGE_RETRY,
                        "x-dead-letter-routing-key": "retry.ready",
                    },
                )
                ex_retry = await ch.get_exchange(EXCHANGE_RETRY, ensure=False)
                await rq.bind(ex_retry, routing_key=per_tenant_retry_routing_key(bucket))
                declared.append(rq_name)

        # 4. Global channel token semaphore queue (exact N tokens: channel_id = 1..N)
        q_tokens = await ch.declare_queue(QUEUE_TOKENS, durable=True)
        declared.append(QUEUE_TOKENS)
        target_channels = settings.effective_channels
        current_tokens = int(q_tokens.declaration_result.message_count or 0)
        if reseed_tokens or current_tokens != target_channels:
            await q_tokens.purge()
            dedicated = dedicated_channels or {}
            for channel_id in range(1, target_channels + 1):
                token_payload = {
                    "channel_id": channel_id,
                    "dedicated_account_id": dedicated.get(channel_id),
                }
                await ch.default_exchange.publish(
                    Message(
                        body=json.dumps(token_payload).encode("utf-8"),
                        delivery_mode=DeliveryMode.PERSISTENT,
                        content_type="application/json",
                    ),
                    routing_key=QUEUE_TOKENS,
                )

        return declared
    finally:
        if not ch.is_closed:
            await ch.close()


async def reset_topology(
    connection: AbstractRobustConnection,
    settings: Settings,
    accounts: dict[int, AccountConfig],
    *,
    dedicated_channels: dict[int, int] | None = None,
) -> list[str]:
    """Delete all known sms.* queues & exchanges across both topologies, then re-initialize."""
    ch = await connection.channel(publisher_confirms=False)
    try:
        for q_name in all_known_queues(accounts):
            with contextlib.suppress(Exception):
                await ch.queue_delete(q_name, if_unused=False, if_empty=False)
        for ex_name in (
            EXCHANGE_MAIN,
            EXCHANGE_RETRY,
            EXCHANGE_DLX,
            EXCHANGE_WAKEUP,
            EXCHANGE_EVENTS,
            EXCHANGE_CONTROL,
        ):
            with contextlib.suppress(Exception):
                await ch.exchange_delete(ex_name, if_unused=False)
    finally:
        if not ch.is_closed:
            await ch.close()

    return await init_topology(
        connection,
        settings,
        accounts,
        reseed_tokens=True,
        dedicated_channels=dedicated_channels,
    )
