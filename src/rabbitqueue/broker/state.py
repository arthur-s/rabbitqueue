"""In-memory and event-synced scheduling, channel, account, and WFQ state tracker."""

from __future__ import annotations

from datetime import datetime

from rabbitqueue.models import (
    AccountConfig,
    AccountSnapshot,
    AccountTier,
    ChannelState,
    Lane,
    QueueSnapshot,
)


class SchedulerState:
    """Tracks global channel slots, per-account in_flight, WFQ vtime, and lazy cancellations.

    Synchronized locally within a process and across distributed worker containers
    via the `sms.events` and `sms.control` fanout exchanges.
    """

    def __init__(
        self,
        accounts: dict[int, AccountConfig],
        total_channels: int,
        *,
        dedicated_channels: dict[int, int] | None = None,
    ) -> None:
        self.accounts = accounts
        self.total_channels = total_channels
        self._dedicated = dedicated_channels or {}

        self.channels: dict[int, ChannelState] = {
            cid: ChannelState(
                channel_id=cid,
                dedicated_account_id=self._dedicated.get(cid),
            )
            for cid in range(1, total_channels + 1)
        }

        # Scheduling & WFQ state
        self.in_flight_by_account: dict[int, int] = {aid: 0 for aid in accounts}
        self.tentative_by_account: dict[int, int] = {aid: 0 for aid in accounts}
        self.tentative_tx: int = 0
        self.vtime_by_account: dict[int, float] = {aid: 0.0 for aid in accounts}
        self.sys_vtime: float = 0.0
        self.active_queues: set[tuple[int, Lane]] = set()
        self.canceled_campaigns: set[int] = set()

        # Accounting counters (also used to compute per-account queued depths in tiered mode)
        self.enqueued_by_acct_lane: dict[tuple[int, Lane], int] = {}
        self.completed_by_acct_lane: dict[tuple[int, Lane], int] = {}
        self.retrying_by_acct_lane: dict[tuple[int, Lane], int] = {}
        self.sent_by_account: dict[int, int] = {aid: 0 for aid in accounts}

        self.enqueued_total = 0
        self.sent_total = 0
        self.retried_total = 0
        self.failed_total = 0
        self.dead_total = 0
        self.canceled_total = 0
        self.reclaimed_leases = 0
        self.simulated_crashes = 0

    def reset(self) -> None:
        """Reset all runtime counters and virtual clocks cleanly."""
        for cid, ch in self.channels.items():
            self.channels[cid] = ChannelState(
                channel_id=cid,
                dedicated_account_id=ch.dedicated_account_id,
            )
        for aid in self.accounts:
            self.in_flight_by_account[aid] = 0
            self.tentative_by_account[aid] = 0
            self.vtime_by_account[aid] = 0.0
            self.sent_by_account[aid] = 0
        self.tentative_tx = 0
        self.sys_vtime = 0.0
        self.active_queues.clear()
        self.canceled_campaigns.clear()
        self.enqueued_by_acct_lane.clear()
        self.completed_by_acct_lane.clear()
        self.retrying_by_acct_lane.clear()
        self.enqueued_total = 0
        self.sent_total = 0
        self.retried_total = 0
        self.failed_total = 0
        self.dead_total = 0
        self.canceled_total = 0
        self.reclaimed_leases = 0
        self.simulated_crashes = 0

    def _effective_in_flight(self, account_id: int) -> int:
        return self.in_flight_by_account.get(account_id, 0) + self.tentative_by_account.get(
            account_id, 0
        )

    @property
    def active_channels_count(self) -> int:
        return sum(1 for ch in self.channels.values() if ch.message_id is not None)

    @property
    def global_tx_in_flight(self) -> int:
        committed = sum(
            1
            for ch in self.channels.values()
            if ch.message_id is not None and ch.lane == Lane.TRANSACTIONAL
        )
        return committed + self.tentative_tx

    @property
    def vip_in_flight(self) -> int:
        return sum(
            1
            for ch in self.channels.values()
            if ch.message_id is not None and ch.account_tier == AccountTier.VIP.value
        )

    @property
    def vip_guaranteed_total(self) -> int:
        return sum(
            acct.guaranteed_channels
            for acct in self.accounts.values()
            if acct.tier == AccountTier.VIP
        )

    def tiered_queue_order(self) -> list[str]:
        """Return work-conserving priority order for 'tiered' mode.

        OTP (sms.tx) always goes first. VIP (sms.vip) has priority over sms.bulk up to the
        combined VIP guaranteed share; beyond that, sms.bulk runs first with VIP bursting
        whenever sms.bulk is empty.
        """
        if self.vip_in_flight < self.vip_guaranteed_total:
            return ["sms.tx", "sms.vip", "sms.bulk"]
        return ["sms.tx", "sms.bulk", "sms.vip"]

    def rank_per_tenant_candidates(
        self,
        tx_reserved_channels: int,
        *,
        dedicated_account_id: int | None = None,
        exclude: set[tuple[int, Lane]] | None = None,
    ) -> list[tuple[int, Lane, float]]:
        """Rank active (account_id, lane) pairs using the exact 5-tier WFQ policy from pgqueue.

        Returns ordered list of (account_id, lane, eff_vtime).
        """
        excluded = exclude or set()
        global_tx = self.global_tx_in_flight
        scored: list[tuple[tuple[int, float, float, int, int], int, Lane, float]] = []

        for acct_id, lane in self.active_queues:
            if (acct_id, lane) in excluded:
                continue
            if dedicated_account_id is not None and acct_id != dedicated_account_id:
                continue
            acct = self.accounts.get(acct_id)
            if acct is None:
                continue

            in_flight = self._effective_in_flight(acct_id)
            eff_vtime = max(self.vtime_by_account.get(acct_id, 0.0), self.sys_vtime)

            if dedicated_account_id is not None:
                tier_rank = 0
            elif (
                lane == Lane.TRANSACTIONAL
                and global_tx < tx_reserved_channels
                and in_flight < acct.max_channels
            ):
                tier_rank = 0
            elif in_flight < acct.guaranteed_channels:
                tier_rank = 1
            elif lane == Lane.TRANSACTIONAL and in_flight < acct.max_channels:
                tier_rank = 2
            elif lane == Lane.BULK and in_flight < acct.max_channels:
                tier_rank = 3
            elif acct.burst_allowed:
                tier_rank = 4
            else:
                continue

            ratio = (
                in_flight / max(acct.guaranteed_channels, 1)
                if tier_rank == 1
                else in_flight / acct.weight
            )
            sort_key = (tier_rank, ratio, eff_vtime, int(lane), acct_id)
            scored.append((sort_key, acct_id, lane, eff_vtime))

        scored.sort(key=lambda item: item[0])
        return [(acct_id, lane, eff_vtime) for _, acct_id, lane, eff_vtime in scored]

    def reserve_tentative(self, account_id: int, lane: Lane) -> None:
        self.tentative_by_account[account_id] = self.tentative_by_account.get(account_id, 0) + 1
        if lane == Lane.TRANSACTIONAL:
            self.tentative_tx += 1

    def release_tentative(self, account_id: int, lane: Lane) -> None:
        cur = self.tentative_by_account.get(account_id, 0)
        self.tentative_by_account[account_id] = max(0, cur - 1)
        if lane == Lane.TRANSACTIONAL:
            self.tentative_tx = max(0, self.tentative_tx - 1)

    def mark_queue_active(self, account_id: int, lane: Lane) -> None:
        if account_id in self.accounts:
            self.active_queues.add((account_id, lane))

    def mark_queue_empty(self, account_id: int, lane: Lane) -> None:
        self.active_queues.discard((account_id, lane))

    def record_enqueue(self, account_id: int, lane: Lane, count: int) -> None:
        if count <= 0:
            return
        key = (account_id, lane)
        self.enqueued_by_acct_lane[key] = self.enqueued_by_acct_lane.get(key, 0) + count
        self.enqueued_total += count
        self.mark_queue_active(account_id, lane)

    def record_claim(
        self,
        *,
        channel_id: int,
        message_id: int,
        account_id: int,
        lane: Lane,
        worker_id: str,
        lease_until: datetime | None,
        eff_vtime: float | None = None,
    ) -> None:
        acct = self.accounts.get(account_id)
        acct_name = acct.name if acct else f"acct_{account_id}"
        acct_tier = acct.tier.value if acct else AccountTier.STANDARD.value
        weight = acct.weight if acct else 1.0

        # If channel previously held another account (e.g. missed finish event), clear cleanly
        prev = self.channels.get(channel_id)
        if prev is not None and prev.message_id is not None and prev.account_id is not None:
            self.in_flight_by_account[prev.account_id] = max(
                0, self.in_flight_by_account.get(prev.account_id, 0) - 1
            )

        self.channels[channel_id] = ChannelState(
            channel_id=channel_id,
            dedicated_account_id=self._dedicated.get(channel_id),
            message_id=message_id,
            account_id=account_id,
            account_name=acct_name,
            account_tier=acct_tier,
            lane=lane,
            worker_id=worker_id,
            lease_until=lease_until,
        )
        self.in_flight_by_account[account_id] = self.in_flight_by_account.get(account_id, 0) + 1

        # Advance WFQ virtual clocks
        base_vt = (
            eff_vtime
            if eff_vtime is not None
            else max(self.vtime_by_account.get(account_id, 0.0), self.sys_vtime)
        )
        self.vtime_by_account[account_id] = base_vt + (1.0 / max(weight, 0.01))
        self.sys_vtime = max(self.sys_vtime, base_vt)

        # If this message came back from retry, decrement retrying tracker
        key = (account_id, lane)
        if self.retrying_by_acct_lane.get(key, 0) > 0:
            self.retrying_by_acct_lane[key] -= 1

    def record_finish(
        self,
        *,
        channel_id: int | None,
        account_id: int,
        lane: Lane,
        status: str,
    ) -> None:
        if channel_id is not None:
            ch = self.channels.get(channel_id)
            if ch is not None and ch.message_id is not None:
                prev_acct = ch.account_id
                self.channels[channel_id] = ChannelState(
                    channel_id=channel_id,
                    dedicated_account_id=ch.dedicated_account_id,
                )
                if prev_acct is not None:
                    self.in_flight_by_account[prev_acct] = max(
                        0, self.in_flight_by_account.get(prev_acct, 0) - 1
                    )

        key = (account_id, lane)
        if status == "sent":
            self.sent_total += 1
            self.sent_by_account[account_id] = self.sent_by_account.get(account_id, 0) + 1
            self.completed_by_acct_lane[key] = self.completed_by_acct_lane.get(key, 0) + 1
        elif status == "scheduled":
            self.retried_total += 1
            self.retrying_by_acct_lane[key] = self.retrying_by_acct_lane.get(key, 0) + 1
        elif status == "failed":
            self.failed_total += 1
            self.completed_by_acct_lane[key] = self.completed_by_acct_lane.get(key, 0) + 1
        elif status == "dead":
            self.dead_total += 1
            self.completed_by_acct_lane[key] = self.completed_by_acct_lane.get(key, 0) + 1
        elif status == "canceled":
            self.canceled_total += 1
            self.completed_by_acct_lane[key] = self.completed_by_acct_lane.get(key, 0) + 1

    def record_crash(self, *, channel_id: int, account_id: int, lane: Lane) -> None:
        ch = self.channels.get(channel_id)
        if ch is not None and ch.message_id is not None:
            prev_acct = ch.account_id
            self.channels[channel_id] = ChannelState(
                channel_id=channel_id,
                dedicated_account_id=ch.dedicated_account_id,
            )
            if prev_acct is not None:
                self.in_flight_by_account[prev_acct] = max(
                    0, self.in_flight_by_account.get(prev_acct, 0) - 1
                )
        self.simulated_crashes += 1
        self.reclaimed_leases += 1
        self.mark_queue_active(account_id, lane)

    def record_reclaim(self, *, channel_id: int, account_id: int, lane: Lane) -> None:
        ch = self.channels.get(channel_id)
        if ch is not None and ch.message_id is not None:
            prev_acct = ch.account_id
            self.channels[channel_id] = ChannelState(
                channel_id=channel_id,
                dedicated_account_id=ch.dedicated_account_id,
            )
            if prev_acct is not None:
                self.in_flight_by_account[prev_acct] = max(
                    0, self.in_flight_by_account.get(prev_acct, 0) - 1
                )
        self.reclaimed_leases += 1
        self.mark_queue_active(account_id, lane)

    def estimated_queued(self, account_id: int, lane: Lane) -> int:
        key = (account_id, lane)
        enq = self.enqueued_by_acct_lane.get(key, 0)
        done = self.completed_by_acct_lane.get(key, 0)
        retrying = self.retrying_by_acct_lane.get(key, 0)
        in_flight_lane = sum(
            1
            for ch in self.channels.values()
            if ch.message_id is not None and ch.account_id == account_id and ch.lane == lane
        )
        return max(0, enq - done - retrying - in_flight_lane)

    def build_snapshot(
        self,
        *,
        tx_queue_depth: int,
        bulk_queue_depth: int,
        scheduled_count: int,
        per_account_depths: dict[tuple[int, Lane], int] | None = None,
    ) -> QueueSnapshot:
        """Assemble a QueueSnapshot matching pgqueue's exact structure."""
        ordered_channels = [self.channels[cid] for cid in sorted(self.channels)]
        active_channels = 0
        tx_used = 0
        vip_used = 0
        std_used = 0
        in_flight_live: dict[int, int] = {}

        for ch in ordered_channels:
            if ch.message_id is not None:
                active_channels += 1
                if ch.account_id is not None:
                    in_flight_live[ch.account_id] = in_flight_live.get(ch.account_id, 0) + 1
                if ch.lane == Lane.TRANSACTIONAL:
                    tx_used += 1
                if ch.account_tier == AccountTier.VIP.value:
                    vip_used += 1
                else:
                    std_used += 1

        acct_snaps: list[AccountSnapshot] = []
        for aid in sorted(self.accounts):
            acct = self.accounts[aid]
            if per_account_depths is not None:
                q_tx = per_account_depths.get((aid, Lane.TRANSACTIONAL), 0)
                q_bulk = per_account_depths.get((aid, Lane.BULK), 0)
            else:
                q_tx = self.estimated_queued(aid, Lane.TRANSACTIONAL)
                q_bulk = self.estimated_queued(aid, Lane.BULK)
            acct_snaps.append(
                AccountSnapshot(
                    account_id=aid,
                    name=acct.name,
                    tier=acct.tier.value,
                    guaranteed_channels=acct.guaranteed_channels,
                    in_flight=in_flight_live.get(aid, 0),
                    queued_tx=q_tx,
                    queued_bulk=q_bulk,
                    sent_total=self.sent_by_account.get(aid, 0),
                )
            )

        return QueueSnapshot(
            active_channels=active_channels,
            total_channels=self.total_channels,
            tx_channels_used=tx_used,
            vip_channels_used=vip_used,
            standard_channels_used=std_used,
            tx_queue_depth=tx_queue_depth,
            bulk_queue_depth=bulk_queue_depth,
            processing_count=active_channels,
            scheduled_count=scheduled_count,
            channels=ordered_channels,
            accounts=acct_snaps,
        )
