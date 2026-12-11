"""Background maintenance loops: per-tenant DLX RetryRouter and local lease watchdog Reaper."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import Callable
from datetime import timedelta

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractIncomingMessage

from rabbitqueue.broker.repository import RabbitQueueBackend
from rabbitqueue.broker.topology import EXCHANGE_MAIN, QUEUE_RETRY_READY
from rabbitqueue.models import Lane

logger = logging.getLogger(__name__)


async def run_reaper_loop(
    backend: RabbitQueueBackend,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float = 5.0,
    retry_backoff: timedelta = timedelta(seconds=5),
    on_reclaim: Callable[[int], None] | None = None,
) -> None:
    """Periodically drop AMQP channels for locally hung deliveries past lease_until."""
    while not stop_event.is_set():
        try:
            reclaimed = await backend.reclaim_expired_leases(retry_backoff)
            if reclaimed > 0:
                logger.info("Reaper reclaimed %d expired lease(s)", reclaimed)
                if on_reclaim is not None:
                    on_reclaim(reclaimed)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("Reaper loop error: %s", exc)

        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)


async def _route_single_retry_message(
    backend: RabbitQueueBackend,
    msg: AbstractIncomingMessage,
) -> bool:
    """Republish one expired retry message from sms.retry.ready back to its per-tenant queue."""
    try:
        payload = json.loads(msg.body.decode("utf-8"))
    except Exception:  # noqa: BLE001
        await msg.ack()
        return False

    acct_id = int(payload["account_id"])
    lane = Lane(int(payload["lane"]))
    campaign_raw = payload.get("campaign_id")
    campaign_id = int(campaign_raw) if campaign_raw is not None else None

    if campaign_id is not None and campaign_id in backend.state.canceled_campaigns:
        await msg.ack()
        backend.state.record_finish(
            channel_id=None, account_id=acct_id, lane=lane, status="canceled"
        )
        if backend._on_canceled is not None:  # noqa: SLF001
            backend._on_canceled(1)  # noqa: SLF001
        await backend._emit_event(  # noqa: SLF001
            "channel.finished",
            {
                "channel_id": None,
                "message_id": int(payload["message_id"]),
                "account_id": acct_id,
                "lane": int(lane),
                "status": "canceled",
            },
        )
        return False

    origin_rk = str(payload["origin_routing_key"])
    ch = await backend.connection_manager.get_publish_channel()
    ex_main = await ch.get_exchange(EXCHANGE_MAIN, ensure=False)
    await ex_main.publish(
        Message(
            body=msg.body,
            delivery_mode=DeliveryMode.PERSISTENT,
            content_type="application/json",
            headers=dict(msg.headers or {}),
        ),
        routing_key=origin_rk,
    )
    await msg.ack()

    backend.state.mark_queue_active(acct_id, lane)
    await backend._emit_event(  # noqa: SLF001
        "retry.promoted",
        {"account_id": acct_id, "lane": int(lane)},
    )
    await backend._emit_wakeup("retry_promoted")  # noqa: SLF001
    return True


async def promote_retry_ready_once(backend: RabbitQueueBackend, *, limit: int = 1000) -> int:
    """Drain currently ready messages from sms.retry.ready back into per-tenant queues."""
    if backend.settings.topology != "per-tenant":
        return 0
    ch = await backend.connection_manager.open_channel(publisher_confirms=False)
    promoted = 0
    try:
        q = await ch.get_queue(QUEUE_RETRY_READY, ensure=False)
        for _ in range(limit):
            msg = await q.get(no_ack=False, fail=False)
            if msg is None:
                break
            if await _route_single_retry_message(backend, msg):
                promoted += 1
        return promoted
    finally:
        if not ch.is_closed:
            await ch.close()


async def run_retry_router_loop(
    backend: RabbitQueueBackend,
    stop_event: asyncio.Event,
    *,
    prefetch: int = 50,
    on_promote: Callable[[int], None] | None = None,
) -> None:
    """Consume sms.retry.ready (per-tenant mode) and route expired retries to per-account queues.

    In 'tiered' mode, RabbitMQ dead-letters retry queues directly back to sms.exchange
    natively, so this loop simply idles until shutdown.
    """
    if backend.settings.topology != "per-tenant":
        await stop_event.wait()
        return

    ch = await backend.connection_manager.open_channel(publisher_confirms=False)
    try:
        await ch.set_qos(prefetch_count=prefetch)
        q_ready = await ch.get_queue(QUEUE_RETRY_READY, ensure=False)

        async def _on_message(msg: AbstractIncomingMessage) -> None:
            try:
                routed = await _route_single_retry_message(backend, msg)
                if routed and on_promote is not None:
                    on_promote(1)
            except Exception as exc:  # noqa: BLE001
                logger.exception("RetryRouter failed on message: %s", exc)
                with contextlib.suppress(Exception):
                    await msg.nack(requeue=True)

        await q_ready.consume(_on_message, no_ack=False)
        await stop_event.wait()
    finally:
        if not ch.is_closed:
            with contextlib.suppress(Exception):
                await ch.close()
