"""RabbitMQ implementation of QueueBackend supporting 'tiered' and 'per-tenant' topologies."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractIncomingMessage

from rabbitqueue.accounts import build_default_accounts
from rabbitqueue.broker.connection import BrokerConnectionManager
from rabbitqueue.broker.management import RabbitManagementClient
from rabbitqueue.broker.state import SchedulerState
from rabbitqueue.broker.topology import (
    EXCHANGE_CONTROL,
    EXCHANGE_DLX,
    EXCHANGE_EVENTS,
    EXCHANGE_MAIN,
    EXCHANGE_RETRY,
    EXCHANGE_WAKEUP,
    QUEUE_BULK,
    QUEUE_DLQ,
    QUEUE_FAILED,
    QUEUE_TOKENS,
    QUEUE_TX,
    QUEUE_VIP,
    all_primary_queues,
    all_retry_queues,
    init_topology,
    per_tenant_queue_name,
    per_tenant_retry_routing_key,
    reset_topology,
    retry_bucket_for_attempt,
    routing_key_for,
    tiered_retry_routing_key,
    tiered_routing_key,
)
from rabbitqueue.config import Settings
from rabbitqueue.models import (
    AccountConfig,
    ClaimedSms,
    Lane,
    NewSmsMessage,
    QueueSnapshot,
    RabbitHealthStats,
)

logger = logging.getLogger(__name__)

ExternalDeliveryCallback = Callable[[dict[str, Any]], None]
CanceledCallback = Callable[[int], None]
CrashEventCallback = Callable[[dict[str, Any]], None]


@dataclass(slots=True)
class InFlightDelivery:
    """Tracks an unacked SMS + unacked channel token held by a local worker."""

    message_id: int
    channel_id: int
    worker_id: str
    account_id: int
    lane: Lane
    campaign_id: int | None
    phone: str
    body: str
    attempts: int
    max_attempts: int
    enqueued_at: datetime
    claimed_at: datetime
    lease_until: datetime
    origin_routing_key: str
    sms_msg: AbstractIncomingMessage
    token_msg: AbstractIncomingMessage


class RabbitQueueBackend:
    """QueueBackend backed exclusively by RabbitMQ (AMQP + Management HTTP API)."""

    def __init__(
        self,
        settings: Settings,
        *,
        accounts: dict[int, AccountConfig] | None = None,
        dedicated_channels: dict[int, int] | None = None,
        on_canceled: CanceledCallback | None = None,
        on_external_delivery: ExternalDeliveryCallback | None = None,
        on_external_crash: CrashEventCallback | None = None,
    ) -> None:
        self.settings = settings
        self.accounts = accounts or build_default_accounts(settings)
        self._dedicated = dedicated_channels or {}
        self._instance_id = uuid.uuid4().hex[:12]

        self._conn = BrokerConnectionManager(
            settings.amqp_url,
            prefetch_count=settings.prefetch_count,
        )
        self._mgmt = RabbitManagementClient(
            settings.management_url,
            username=settings.management_user,
            password=settings.management_password,
            vhost=settings.vhost,
        )
        self.state = SchedulerState(
            self.accounts,
            settings.effective_channels,
            dedicated_channels=self._dedicated,
        )

        self._on_canceled = on_canceled
        self._on_external_delivery = on_external_delivery
        self._on_external_crash = on_external_crash

        # Monotonic int64 message_id counter (unique across CLI invocations & PIDs)
        self._msg_id_seq = (int(time.time() * 1000) % 100_000_000) * 10_000 + (
            os.getpid() % 100
        ) * 100

        # Active local unacked deliveries keyed by (message_id, channel_id)
        self._in_flight: dict[tuple[int, int], InFlightDelivery] = {}
        self._sched_lock = asyncio.Lock()
        self._worker_locks: dict[str, asyncio.Lock] = {}
        self._last_broker_sync_mono: float = 0.0

        # Wakeup notification (AMQP counterpart to PostgreSQL LISTEN/NOTIFY)
        self._wakeup_gen = 0
        self._wakeup_event = asyncio.Event()

    def _next_message_id(self) -> int:
        self._msg_id_seq += 1
        return self._msg_id_seq

    def _worker_lock(self, worker_id: str) -> asyncio.Lock:
        lock = self._worker_locks.get(worker_id)
        if lock is None:
            lock = asyncio.Lock()
            self._worker_locks[worker_id] = lock
        return lock

    @property
    def connection_manager(self) -> BrokerConnectionManager:
        return self._conn

    @property
    def management_client(self) -> RabbitManagementClient:
        return self._mgmt

    @property
    def wakeup_generation(self) -> int:
        return self._wakeup_gen

    def notify_local_wakeup(self) -> None:
        """Wake any local workers waiting for work."""
        self._wakeup_gen += 1
        self._wakeup_event.set()
        self._wakeup_event = asyncio.Event()

    async def wait_for_wakeup(self, last_gen: int, timeout: float) -> int:
        """Wait until wakeup generation advances or timeout expires."""
        if self._wakeup_gen != last_gen:
            return self._wakeup_gen
        ev = self._wakeup_event
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        return self._wakeup_gen

    async def connect(self) -> None:
        await self._conn.connect()

    async def close(self) -> None:
        await self._conn.close()
        await self._mgmt.close()

    async def init_broker(self, *, reseed_tokens: bool = True) -> list[str]:
        """Declare exchanges, queues, DLX/retry bindings, and seed channel tokens."""
        await self.connect()
        return await init_topology(
            self._conn.connection,
            self.settings,
            self.accounts,
            reseed_tokens=reseed_tokens,
            dedicated_channels=self._dedicated,
        )

    async def reset_broker(self) -> list[str]:
        """Delete all sms.* queues/exchanges, reset local state, and re-initialize topology."""
        await self.connect()
        self._in_flight.clear()
        self.state.reset()
        return await reset_topology(
            self._conn.connection,
            self.settings,
            self.accounts,
            dedicated_channels=self._dedicated,
        )

    async def _publish_fanout(self, exchange_name: str, payload: dict[str, Any]) -> None:
        try:
            ch = await self._conn.get_publish_channel()
            ex = await ch.get_exchange(exchange_name, ensure=False)
            await ex.publish(
                Message(
                    body=json.dumps(payload).encode("utf-8"),
                    delivery_mode=DeliveryMode.NOT_PERSISTENT,
                    content_type="application/json",
                ),
                routing_key="",
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug("Fanout publish to %s failed: %s", exchange_name, exc)

    async def _emit_event(self, event_type: str, data: dict[str, Any]) -> None:
        payload = {"type": event_type, "origin": self._instance_id, **data}
        await self._publish_fanout(EXCHANGE_EVENTS, payload)

    async def _emit_wakeup(self, reason: str = "enqueue") -> None:
        self.notify_local_wakeup()
        await self._publish_fanout(EXCHANGE_WAKEUP, {"reason": reason, "origin": self._instance_id})

    async def run_event_listener(self, stop_event: asyncio.Event) -> None:
        """Subscribe to sms.wakeup, sms.control, and sms.events for distributed sync."""
        ch = await self._conn.open_channel(publisher_confirms=False)
        try:
            q_wake = await ch.declare_queue("", exclusive=True, auto_delete=True)
            await q_wake.bind(EXCHANGE_WAKEUP)

            q_ctrl = await ch.declare_queue("", exclusive=True, auto_delete=True)
            await q_ctrl.bind(EXCHANGE_CONTROL)

            q_ev = await ch.declare_queue("", exclusive=True, auto_delete=True)
            await q_ev.bind(EXCHANGE_EVENTS)

            async def _on_wakeup(msg: AbstractIncomingMessage) -> None:
                self.notify_local_wakeup()

            async def _on_control(msg: AbstractIncomingMessage) -> None:
                try:
                    data = json.loads(msg.body.decode("utf-8"))
                except Exception:  # noqa: BLE001
                    return
                if data.get("type") == "campaign.canceled":
                    cid = int(data["campaign_id"])
                    self.state.canceled_campaigns.add(cid)

            async def _on_event(msg: AbstractIncomingMessage) -> None:
                try:
                    data = json.loads(msg.body.decode("utf-8"))
                except Exception:  # noqa: BLE001
                    return
                if data.get("origin") == self._instance_id:
                    return
                self._apply_external_event(data)

            await q_wake.consume(_on_wakeup, no_ack=True)
            await q_ctrl.consume(_on_control, no_ack=True)
            await q_ev.consume(_on_event, no_ack=True)

            await stop_event.wait()
        finally:
            if not ch.is_closed:
                with contextlib.suppress(Exception):
                    await ch.close()

    def _apply_external_event(self, data: dict[str, Any]) -> None:
        """Apply lifecycle events emitted by remote containers / processes."""
        ev_type = data.get("type")
        if ev_type == "batch.enqueued":
            acct_id = int(data["account_id"])
            lane = Lane(int(data["lane"]))
            count = int(data["count"])
            self.state.record_enqueue(acct_id, lane, count)
            self.notify_local_wakeup()
        elif ev_type == "retry.promoted":
            acct_id = int(data["account_id"])
            lane = Lane(int(data["lane"]))
            self.state.mark_queue_active(acct_id, lane)
            self.notify_local_wakeup()
        elif ev_type == "channel.claimed":
            lease_str = data.get("lease_until")
            lease_dt = datetime.fromisoformat(lease_str) if lease_str else None
            self.state.record_claim(
                channel_id=int(data["channel_id"]),
                message_id=int(data["message_id"]),
                account_id=int(data["account_id"]),
                lane=Lane(int(data["lane"])),
                worker_id=str(data["worker_id"]),
                lease_until=lease_dt,
            )
        elif ev_type == "channel.finished":
            status = str(data["status"])
            ch_id = data.get("channel_id")
            self.state.record_finish(
                channel_id=int(ch_id) if ch_id is not None else None,
                account_id=int(data["account_id"]),
                lane=Lane(int(data["lane"])),
                status=status,
            )
            if status == "canceled" and self._on_canceled is not None:
                self._on_canceled(1)
            if self._on_external_delivery is not None and status in (
                "sent",
                "scheduled",
                "failed",
                "dead",
            ):
                self._on_external_delivery(data)
        elif ev_type == "channel.crashed":
            self.state.record_crash(
                channel_id=int(data["channel_id"]),
                account_id=int(data["account_id"]),
                lane=Lane(int(data["lane"])),
            )
            if self._on_external_crash is not None:
                self._on_external_crash(data)
        elif ev_type == "channel.reclaimed":
            self.state.record_reclaim(
                channel_id=int(data["channel_id"]),
                account_id=int(data["account_id"]),
                lane=Lane(int(data["lane"])),
            )

    async def enqueue_batch(self, messages: Sequence[NewSmsMessage]) -> int:
        if not messages:
            return 0

        now = datetime.now(UTC)
        ch = await self._conn.get_publish_channel()
        ex_main = await ch.get_exchange(EXCHANGE_MAIN, ensure=False)
        ex_retry = await ch.get_exchange(EXCHANGE_RETRY, ensure=False)

        per_acct_lane: dict[tuple[int, Lane], int] = {}
        pub_tasks = []

        for msg in messages:
            acct = self.accounts.get(msg.account_id)
            if acct is None:
                acct = AccountConfig(id=msg.account_id, name=f"acct_{msg.account_id}")
            msg_id = self._next_message_id()
            origin_rk = routing_key_for(self.settings.topology, acct, msg.lane)
            body_dict = {
                "message_id": msg_id,
                "account_id": msg.account_id,
                "campaign_id": msg.campaign_id,
                "lane": int(msg.lane),
                "phone": msg.phone,
                "body": msg.body,
                "attempts": 0,
                "max_attempts": msg.max_attempts,
                "enqueued_at": now.isoformat(),
                "origin_routing_key": origin_rk,
            }
            headers: dict[str, Any] = {
                "x-message-id": msg_id,
                "x-account-id": msg.account_id,
                "x-lane": int(msg.lane),
                "x-attempts": 0,
                "x-origin-routing-key": origin_rk,
            }
            if msg.campaign_id is not None:
                headers["x-campaign-id"] = msg.campaign_id

            if msg.available_at is not None and msg.available_at > now:
                delay_ms = max(1, int((msg.available_at - now).total_seconds() * 1000))
                amqp_msg = Message(
                    body=json.dumps(body_dict).encode("utf-8"),
                    delivery_mode=DeliveryMode.PERSISTENT,
                    content_type="application/json",
                    headers=headers,
                    expiration=delay_ms / 1000.0,
                )
                if self.settings.topology == "tiered":
                    tier = tiered_routing_key(acct, msg.lane)
                    rk = tiered_retry_routing_key(tier, 1)
                else:
                    rk = per_tenant_retry_routing_key(1)
                pub_tasks.append((ex_retry, amqp_msg, rk))
            else:
                amqp_msg = Message(
                    body=json.dumps(body_dict).encode("utf-8"),
                    delivery_mode=DeliveryMode.PERSISTENT,
                    content_type="application/json",
                    headers=headers,
                )
                pub_tasks.append((ex_main, amqp_msg, origin_rk))

            key = (msg.account_id, msg.lane)
            per_acct_lane[key] = per_acct_lane.get(key, 0) + 1

        # Publish in pipelined chunks of 100 with publisher confirms
        chunk_size = 100
        for idx in range(0, len(pub_tasks), chunk_size):
            chunk = pub_tasks[idx : idx + chunk_size]
            await asyncio.gather(*(ex.publish(m, routing_key=rk) for ex, m, rk in chunk))

        for (acct_id, lane), cnt in per_acct_lane.items():
            self.state.record_enqueue(acct_id, lane, cnt)
            await self._emit_event(
                "batch.enqueued",
                {"account_id": acct_id, "lane": int(lane), "count": cnt},
            )

        await self._emit_wakeup("enqueue")
        return len(messages)

    async def sync_active_queues_from_broker(self, *, force: bool = False) -> None:
        """Refresh active (account_id, lane) set in per-tenant mode via passive declare."""
        if self.settings.topology != "per-tenant":
            return
        now_mono = time.monotonic()
        if not force and (now_mono - self._last_broker_sync_mono) < 0.25:
            return
        self._last_broker_sync_mono = now_mono

        ch = await self._conn.get_stats_channel()
        for acct_id in sorted(self.accounts):
            for lane in (Lane.TRANSACTIONAL, Lane.BULK):
                q_name = per_tenant_queue_name(acct_id, lane)
                try:
                    q = await ch.declare_queue(q_name, passive=True)
                    if int(q.declaration_result.message_count or 0) > 0:
                        self.state.mark_queue_active(acct_id, lane)
                except Exception:  # noqa: BLE001
                    pass

    async def _pull_sms_tiered(
        self,
        worker_ch: Any,
        dedicated_account_id: int | None,
    ) -> tuple[AbstractIncomingMessage, dict[str, Any]] | None:
        """Pull the next non-canceled SMS from sms.tx -> sms.vip -> sms.bulk."""
        if dedicated_account_id is not None:
            acct = self.accounts.get(dedicated_account_id)
            if acct and acct.tier.value == "vip":
                queue_order = [QUEUE_TX, QUEUE_VIP]
            else:
                queue_order = [QUEUE_TX, QUEUE_BULK]
        else:
            queue_order = self.state.tiered_queue_order()

        while True:
            got_canceled = False
            for q_name in queue_order:
                q = await worker_ch.get_queue(q_name, ensure=False)
                msg = await q.get(no_ack=False, fail=False)
                if msg is None:
                    continue
                payload = json.loads(msg.body.decode("utf-8"))
                campaign_id = payload.get("campaign_id")
                if campaign_id is not None and int(campaign_id) in self.state.canceled_campaigns:
                    await msg.ack()
                    acct_id = int(payload["account_id"])
                    lane = Lane(int(payload["lane"]))
                    self.state.record_finish(
                        channel_id=None, account_id=acct_id, lane=lane, status="canceled"
                    )
                    if self._on_canceled is not None:
                        self._on_canceled(1)
                    await self._emit_event(
                        "channel.finished",
                        {
                            "channel_id": None,
                            "message_id": int(payload["message_id"]),
                            "account_id": acct_id,
                            "lane": int(lane),
                            "status": "canceled",
                        },
                    )
                    got_canceled = True
                    break
                return msg, payload
            if not got_canceled:
                return None

    async def _pull_sms_per_tenant(
        self,
        worker_ch: Any,
        tx_reserved_channels: int,
        dedicated_account_id: int | None,
    ) -> tuple[AbstractIncomingMessage, dict[str, Any], float, int, Lane] | None:
        """Pull the next non-canceled SMS using 5-tier WFQ across per-account queues."""
        if not self.state.active_queues:
            await self.sync_active_queues_from_broker(force=False)

        tried_empty: set[tuple[int, Lane]] = set()

        while True:
            async with self._sched_lock:
                ranked = self.state.rank_per_tenant_candidates(
                    tx_reserved_channels,
                    dedicated_account_id=dedicated_account_id,
                    exclude=tried_empty,
                )
                if not ranked:
                    return None
                acct_id, lane, eff_vtime = ranked[0]
                self.state.reserve_tentative(acct_id, lane)

            q_name = per_tenant_queue_name(acct_id, lane)
            try:
                q = await worker_ch.get_queue(q_name, ensure=False)
                msg = await q.get(no_ack=False, fail=False)
            except BaseException:
                async with self._sched_lock:
                    self.state.release_tentative(acct_id, lane)
                raise

            if msg is None:
                async with self._sched_lock:
                    self.state.release_tentative(acct_id, lane)
                    self.state.mark_queue_empty(acct_id, lane)
                tried_empty.add((acct_id, lane))
                continue

            payload = json.loads(msg.body.decode("utf-8"))
            campaign_id = payload.get("campaign_id")
            if campaign_id is not None and int(campaign_id) in self.state.canceled_campaigns:
                await msg.ack()
                async with self._sched_lock:
                    self.state.release_tentative(acct_id, lane)
                    self.state.record_finish(
                        channel_id=None, account_id=acct_id, lane=lane, status="canceled"
                    )
                if self._on_canceled is not None:
                    self._on_canceled(1)
                await self._emit_event(
                    "channel.finished",
                    {
                        "channel_id": None,
                        "message_id": int(payload["message_id"]),
                        "account_id": acct_id,
                        "lane": int(lane),
                        "status": "canceled",
                    },
                )
                continue

            # Caller releases tentative atomically while committing record_claim (or on error)
            return msg, payload, eff_vtime, acct_id, lane

    async def claim_next(
        self,
        worker_id: str,
        lease_duration: timedelta,
        tx_reserved_channels: int,
    ) -> ClaimedSms | None:
        """Acquire a global channel token from sms.channels.tokens and claim one eligible SMS."""
        async with self._worker_lock(worker_id):
            worker_ch = await self._conn.get_worker_channel(worker_id)
            token_q = await worker_ch.get_queue(QUEUE_TOKENS, ensure=False)

            skipped_tokens: list[AbstractIncomingMessage] = []
            chosen_token: AbstractIncomingMessage | None = None
            chosen_channel_id: int | None = None
            sms_msg: AbstractIncomingMessage | None = None
            payload: dict[str, Any] | None = None
            eff_vtime: float | None = None
            tentative_key: tuple[int, Lane] | None = None

            try:
                # Loop only iterates >1 time if we bypass a dedicated channel token whose owner is idle
                while True:
                    tok = await token_q.get(no_ack=False, fail=False)
                    if tok is None:
                        break
                    tok_data = json.loads(tok.body.decode("utf-8"))
                    channel_id = int(tok_data["channel_id"])
                    dedicated_acct = tok_data.get("dedicated_account_id")
                    dedicated_id = int(dedicated_acct) if dedicated_acct is not None else None

                    if self.settings.topology == "tiered":
                        res = await self._pull_sms_tiered(worker_ch, dedicated_id)
                        if res is not None:
                            sms_msg, payload = res
                            chosen_token = tok
                            chosen_channel_id = channel_id
                            break
                    else:
                        res_pt = await self._pull_sms_per_tenant(
                            worker_ch, tx_reserved_channels, dedicated_id
                        )
                        if res_pt is not None:
                            sms_msg, payload, eff_vtime, t_acct, t_lane = res_pt
                            tentative_key = (t_acct, t_lane)
                            chosen_token = tok
                            chosen_channel_id = channel_id
                            break

                    # If this token was dedicated to an idle account, set it aside and try a shared token
                    if dedicated_id is not None:
                        skipped_tokens.append(tok)
                        continue

                    # Shared token found no work across any queue -> release immediately
                    await tok.nack(requeue=True)
                    break

                # Always return any bypassed dedicated tokens back to sms.channels.tokens
                for skipped in skipped_tokens:
                    await skipped.nack(requeue=True)
                skipped_tokens.clear()

                if (
                    chosen_token is None
                    or chosen_channel_id is None
                    or sms_msg is None
                    or payload is None
                ):
                    return None

                now = datetime.now(UTC)
                lease_until = now + lease_duration
                base_attempts = int(payload.get("attempts", 0))
                # AMQP redelivered=True indicates crash/channel-drop redelivery of an in-flight attempt
                attempts = base_attempts + 2 if sms_msg.redelivered else base_attempts + 1

                message_id = int(payload["message_id"])
                account_id = int(payload["account_id"])
                lane = Lane(int(payload["lane"]))
                campaign_raw = payload.get("campaign_id")
                campaign_id = int(campaign_raw) if campaign_raw is not None else None
                enqueued_at = datetime.fromisoformat(str(payload["enqueued_at"]))

                delivery = InFlightDelivery(
                    message_id=message_id,
                    channel_id=chosen_channel_id,
                    worker_id=worker_id,
                    account_id=account_id,
                    lane=lane,
                    campaign_id=campaign_id,
                    phone=str(payload["phone"]),
                    body=str(payload["body"]),
                    attempts=attempts,
                    max_attempts=int(payload.get("max_attempts", self.settings.max_attempts)),
                    enqueued_at=enqueued_at,
                    claimed_at=now,
                    lease_until=lease_until,
                    origin_routing_key=str(payload["origin_routing_key"]),
                    sms_msg=sms_msg,
                    token_msg=chosen_token,
                )

                async with self._sched_lock:
                    if tentative_key is not None:
                        self.state.release_tentative(tentative_key[0], tentative_key[1])
                        tentative_key = None
                    self._in_flight[(message_id, chosen_channel_id)] = delivery
                    self.state.record_claim(
                        channel_id=chosen_channel_id,
                        message_id=message_id,
                        account_id=account_id,
                        lane=lane,
                        worker_id=worker_id,
                        lease_until=lease_until,
                        eff_vtime=eff_vtime,
                    )

                await self._emit_event(
                    "channel.claimed",
                    {
                        "channel_id": chosen_channel_id,
                        "message_id": message_id,
                        "account_id": account_id,
                        "lane": int(lane),
                        "worker_id": worker_id,
                        "attempts": attempts,
                        "enqueued_at": enqueued_at.isoformat(),
                        "claimed_at": now.isoformat(),
                        "lease_until": lease_until.isoformat(),
                    },
                )

                return ClaimedSms(
                    channel_id=chosen_channel_id,
                    message_id=message_id,
                    account_id=account_id,
                    lane=lane,
                    phone=delivery.phone,
                    body=delivery.body,
                    attempts=attempts,
                    enqueued_at=enqueued_at,
                    claimed_at=now,
                )
            except BaseException:
                # Guarantee zero token/message/tentative leaks on cancellation or error
                if tentative_key is not None:
                    self.state.release_tentative(tentative_key[0], tentative_key[1])
                    tentative_key = None
                for skipped in skipped_tokens:
                    with contextlib.suppress(Exception):
                        await skipped.nack(requeue=True)
                if sms_msg is not None and (
                    chosen_channel_id is None
                    or (int(payload["message_id"]), chosen_channel_id) not in self._in_flight  # type: ignore[index]
                ):
                    with contextlib.suppress(Exception):
                        await sms_msg.nack(requeue=True)
                if chosen_token is not None and (
                    chosen_channel_id is None
                    or payload is None
                    or (int(payload["message_id"]), chosen_channel_id) not in self._in_flight
                ):
                    with contextlib.suppress(Exception):
                        await chosen_token.nack(requeue=True)
                raise

    async def ack(self, message_id: int, channel_id: int, worker_id: str) -> bool:
        """Acknowledge SMS delivery and return the channel token to sms.channels.tokens."""
        async with self._worker_lock(worker_id):
            async with self._sched_lock:
                delivery = self._in_flight.get((message_id, channel_id))
                if delivery is None or delivery.worker_id != worker_id:
                    return False
                self._in_flight.pop((message_id, channel_id), None)

            await delivery.sms_msg.ack()
            await delivery.token_msg.nack(requeue=True)

            finished_at = datetime.now(UTC)
            async with self._sched_lock:
                self.state.record_finish(
                    channel_id=channel_id,
                    account_id=delivery.account_id,
                    lane=delivery.lane,
                    status="sent",
                )

            await self._emit_event(
                "channel.finished",
                {
                    "channel_id": channel_id,
                    "message_id": message_id,
                    "account_id": delivery.account_id,
                    "lane": int(delivery.lane),
                    "worker_id": worker_id,
                    "status": "sent",
                    "attempts": delivery.attempts,
                    "enqueued_at": delivery.enqueued_at.isoformat(),
                    "claimed_at": delivery.claimed_at.isoformat(),
                    "finished_at": finished_at.isoformat(),
                    "send_latency_ms": round(
                        (finished_at - delivery.claimed_at).total_seconds() * 1000.0, 2
                    ),
                },
            )
            self.notify_local_wakeup()
            return True

    async def nack(
        self,
        message_id: int,
        channel_id: int,
        worker_id: str,
        error: str,
        permanent: bool,
        backoff: timedelta,
    ) -> str:
        """Route failed SMS to sms.failed, sms.dlq, or TTL/DLX retry bucket, then release token."""
        async with self._worker_lock(worker_id):
            async with self._sched_lock:
                delivery = self._in_flight.get((message_id, channel_id))
                if delivery is None or delivery.worker_id != worker_id:
                    return "stale"
                self._in_flight.pop((message_id, channel_id), None)

            ch = await self._conn.get_publish_channel()
            payload = {
                "message_id": delivery.message_id,
                "account_id": delivery.account_id,
                "campaign_id": delivery.campaign_id,
                "lane": int(delivery.lane),
                "phone": delivery.phone,
                "body": delivery.body,
                "attempts": delivery.attempts,
                "max_attempts": delivery.max_attempts,
                "enqueued_at": delivery.enqueued_at.isoformat(),
                "origin_routing_key": delivery.origin_routing_key,
                "last_error": error,
            }
            headers: dict[str, Any] = {
                "x-message-id": delivery.message_id,
                "x-account-id": delivery.account_id,
                "x-lane": int(delivery.lane),
                "x-attempts": delivery.attempts,
                "x-origin-routing-key": delivery.origin_routing_key,
                "x-last-error": error[:200],
            }
            if delivery.campaign_id is not None:
                headers["x-campaign-id"] = delivery.campaign_id

            if permanent:
                final_status = "failed"
                ex_dlx = await ch.get_exchange(EXCHANGE_DLX, ensure=False)
                await ex_dlx.publish(
                    Message(
                        body=json.dumps(payload).encode("utf-8"),
                        delivery_mode=DeliveryMode.PERSISTENT,
                        content_type="application/json",
                        headers=headers,
                    ),
                    routing_key="failed",
                )
            elif delivery.attempts >= delivery.max_attempts:
                final_status = "dead"
                ex_dlx = await ch.get_exchange(EXCHANGE_DLX, ensure=False)
                await ex_dlx.publish(
                    Message(
                        body=json.dumps(payload).encode("utf-8"),
                        delivery_mode=DeliveryMode.PERSISTENT,
                        content_type="application/json",
                        headers=headers,
                    ),
                    routing_key="dlq",
                )
            else:
                final_status = "scheduled"
                bucket = retry_bucket_for_attempt(delivery.attempts)
                ex_retry = await ch.get_exchange(EXCHANGE_RETRY, ensure=False)
                if self.settings.topology == "tiered":
                    acct = self.accounts.get(delivery.account_id) or AccountConfig(
                        id=delivery.account_id, name=f"acct_{delivery.account_id}"
                    )
                    tier = tiered_routing_key(acct, delivery.lane)
                    retry_rk = tiered_retry_routing_key(tier, bucket)
                else:
                    retry_rk = per_tenant_retry_routing_key(bucket)

                # Queue-level x-message-ttl enforces exponential backoff without TTL HoL blocking
                await ex_retry.publish(
                    Message(
                        body=json.dumps(payload).encode("utf-8"),
                        delivery_mode=DeliveryMode.PERSISTENT,
                        content_type="application/json",
                        headers=headers,
                    ),
                    routing_key=retry_rk,
                )

            await delivery.sms_msg.ack()
            await delivery.token_msg.nack(requeue=True)

            finished_at = datetime.now(UTC)
            async with self._sched_lock:
                self.state.record_finish(
                    channel_id=channel_id,
                    account_id=delivery.account_id,
                    lane=delivery.lane,
                    status=final_status,
                )

            await self._emit_event(
                "channel.finished",
                {
                    "channel_id": channel_id,
                    "message_id": message_id,
                    "account_id": delivery.account_id,
                    "lane": int(delivery.lane),
                    "worker_id": worker_id,
                    "status": final_status,
                    "attempts": delivery.attempts,
                    "enqueued_at": delivery.enqueued_at.isoformat(),
                    "claimed_at": delivery.claimed_at.isoformat(),
                    "finished_at": finished_at.isoformat(),
                    "send_latency_ms": round(
                        (finished_at - delivery.claimed_at).total_seconds() * 1000.0, 2
                    ),
                },
            )
            self.notify_local_wakeup()
            return final_status

    async def simulate_crash(self, message_id: int, channel_id: int, worker_id: str) -> bool:
        """Drop worker AMQP channel without ack so RabbitMQ requeues SMS & channel token."""
        async with self._worker_lock(worker_id):
            async with self._sched_lock:
                delivery = self._in_flight.get((message_id, channel_id))
                if delivery is None or delivery.worker_id != worker_id:
                    return False
                self._in_flight.pop((message_id, channel_id), None)

            await self._conn.drop_worker_channel(worker_id)

            async with self._sched_lock:
                self.state.record_crash(
                    channel_id=channel_id,
                    account_id=delivery.account_id,
                    lane=delivery.lane,
                )

            await self._emit_event(
                "channel.crashed",
                {
                    "channel_id": channel_id,
                    "message_id": message_id,
                    "account_id": delivery.account_id,
                    "lane": int(delivery.lane),
                    "worker_id": worker_id,
                },
            )
            await self._emit_wakeup("crash_requeue")
            return True

    async def cancel_campaign(self, campaign_id: int) -> int:
        """Broadcast lazy cancellation tombstone across all workers and RetryRouter.

        Unlike PostgreSQL's synchronous UPDATE, RabbitMQ cannot delete messages mid-queue,
        so matching messages are discarded immediately upon dequeue without calling the gateway.
        Returns 0 immediately; exact canceled counts accumulate as messages are dropped.
        """
        self.state.canceled_campaigns.add(campaign_id)
        await self._publish_fanout(
            EXCHANGE_CONTROL,
            {
                "type": "campaign.canceled",
                "campaign_id": campaign_id,
                "origin": self._instance_id,
            },
        )
        return 0

    async def reclaim_expired_leases(self, backoff: timedelta) -> int:  # noqa: ARG002
        """Force-close AMQP channels for hung local deliveries whose lease_until expired."""
        now = datetime.now(UTC)
        expired: list[InFlightDelivery] = []
        async with self._sched_lock:
            for key, delivery in list(self._in_flight.items()):
                if delivery.lease_until <= now:
                    expired.append(delivery)
                    self._in_flight.pop(key, None)

        for delivery in expired:
            await self._conn.drop_worker_channel(delivery.worker_id)
            async with self._sched_lock:
                self.state.record_reclaim(
                    channel_id=delivery.channel_id,
                    account_id=delivery.account_id,
                    lane=delivery.lane,
                )
            await self._emit_event(
                "channel.reclaimed",
                {
                    "channel_id": delivery.channel_id,
                    "message_id": delivery.message_id,
                    "account_id": delivery.account_id,
                    "lane": int(delivery.lane),
                    "worker_id": delivery.worker_id,
                },
            )

        if expired:
            await self._emit_wakeup("reclaim")
        return len(expired)

    async def get_accounts(self) -> dict[int, AccountConfig]:
        return dict(self.accounts)

    async def _passive_queue_count(self, queue_name: str) -> int:
        ch = await self._conn.get_stats_channel()
        try:
            q = await ch.declare_queue(queue_name, passive=True)
            return int(q.declaration_result.message_count or 0)
        except Exception:  # noqa: BLE001
            return 0

    async def get_status_counts(self) -> dict[str, int]:
        """Return live message status counts combining AMQP queue depths and lifecycle counters."""
        queued_total = 0
        for q_name in all_primary_queues(self.settings.topology, self.accounts):
            queued_total += await self._passive_queue_count(q_name)

        scheduled_total = 0
        for rq_name in all_retry_queues(self.settings.topology):
            scheduled_total += await self._passive_queue_count(rq_name)

        ready_tokens = await self._passive_queue_count(QUEUE_TOKENS)
        tokens_in_use = max(0, self.settings.effective_channels - ready_tokens)
        processing_total = max(self.state.active_channels_count, tokens_in_use)

        dlq_count = await self._passive_queue_count(QUEUE_DLQ)
        failed_q_count = await self._passive_queue_count(QUEUE_FAILED)

        counts: dict[str, int] = {}
        if queued_total > 0:
            counts["queued"] = queued_total
        if scheduled_total > 0:
            counts["scheduled"] = scheduled_total
        if processing_total > 0:
            counts["processing"] = processing_total
        if self.state.sent_total > 0:
            counts["sent"] = self.state.sent_total
        if max(self.state.failed_total, failed_q_count) > 0:
            counts["failed"] = max(self.state.failed_total, failed_q_count)
        if max(self.state.dead_total, dlq_count) > 0:
            counts["dead"] = max(self.state.dead_total, dlq_count)
        if self.state.canceled_total > 0:
            counts["canceled"] = self.state.canceled_total
        return counts

    async def get_snapshot(self) -> QueueSnapshot:
        """Assemble real-time QueueSnapshot from AMQP queue depths and channel/account state."""
        scheduled_count = 0
        for rq_name in all_retry_queues(self.settings.topology):
            scheduled_count += await self._passive_queue_count(rq_name)

        if self.settings.topology == "tiered":
            tx_depth = await self._passive_queue_count(QUEUE_TX)
            vip_depth = await self._passive_queue_count(QUEUE_VIP)
            bulk_depth = await self._passive_queue_count(QUEUE_BULK)
            return self.state.build_snapshot(
                tx_queue_depth=tx_depth,
                bulk_queue_depth=vip_depth + bulk_depth,
                scheduled_count=scheduled_count,
                per_account_depths=None,
            )

        # per-tenant mode: exact per-account depths straight from RabbitMQ queues!
        tx_depth = 0
        bulk_depth = 0
        per_acct: dict[tuple[int, Lane], int] = {}
        for acct_id in sorted(self.accounts):
            q_tx = await self._passive_queue_count(
                per_tenant_queue_name(acct_id, Lane.TRANSACTIONAL)
            )
            q_bulk = await self._passive_queue_count(per_tenant_queue_name(acct_id, Lane.BULK))
            per_acct[(acct_id, Lane.TRANSACTIONAL)] = q_tx
            per_acct[(acct_id, Lane.BULK)] = q_bulk
            tx_depth += q_tx
            bulk_depth += q_bulk
            if q_tx > 0:
                self.state.mark_queue_active(acct_id, Lane.TRANSACTIONAL)
            if q_bulk > 0:
                self.state.mark_queue_active(acct_id, Lane.BULK)

        return self.state.build_snapshot(
            tx_queue_depth=tx_depth,
            bulk_queue_depth=bulk_depth,
            scheduled_count=scheduled_count,
            per_account_depths=per_acct,
        )

    async def get_health_stats(self) -> RabbitHealthStats:
        return await self._mgmt.get_health_stats()
