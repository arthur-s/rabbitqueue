"""Streaming telemetry collector writing CSV/JSON/gzip artifacts during load tests.

Preserves 1-to-1 artifact contract compatibility with pgqueue for `compare`, while recording
RabbitMQ Management HTTP API metrics in timeseries.csv and summary.json[backend_health].
"""

from __future__ import annotations

import asyncio
import contextlib
import csv
import gzip
import io
import logging
import math
import time
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

from rabbitqueue.broker.repository import RabbitQueueBackend
from rabbitqueue.loadgen.profiles import LoadPhase
from rabbitqueue.models import (
    AccountConfig,
    ClaimedSms,
    Lane,
    QueueSnapshot,
    RabbitHealthStats,
)
from rabbitqueue.telemetry.schema import LatencyStats, PhaseSummary, RunMetadata, RunSummary
from rabbitqueue.worker.gateway import SendResult

logger = logging.getLogger(__name__)


def compute_latency_stats(values: list[float]) -> LatencyStats:
    """Compute exact mean and p50/p95/p99/max percentiles from a sample list."""
    if not values:
        return LatencyStats()
    ordered = sorted(values)
    n = len(ordered)

    def pct(p: float) -> float:
        idx = min(n - 1, max(0, math.ceil(p * n) - 1))
        return round(ordered[idx], 2)

    return LatencyStats(
        count=n,
        mean_ms=round(sum(ordered) / n, 2),
        p50_ms=pct(0.50),
        p95_ms=pct(0.95),
        p99_ms=pct(0.99),
        max_ms=round(ordered[-1], 2),
    )


def compute_jains_fairness(shares: list[float]) -> float:
    """Compute Jain's Fairness Index in (0, 1], where 1.0 is perfect fairness."""
    positives = [x for x in shares if x >= 0]
    n = len(positives)
    if n == 0:
        return 1.0
    total = sum(positives)
    sum_sq = sum(x * x for x in positives)
    if sum_sq <= 0:
        return 1.0
    return round((total * total) / (n * sum_sq), 4)


class TelemetryCollector:
    """Streams per-message latencies to gzip CSV and samples periodic timeseries."""

    def __init__(
        self,
        run_dir: Path,
        metadata: RunMetadata,
        repository: RabbitQueueBackend,
        accounts: dict[int, AccountConfig],
        *,
        sample_interval_sec: float = 1.0,
        per_account_interval_sec: float = 5.0,
    ) -> None:
        self.run_dir = run_dir
        self.metadata = metadata
        self._repo = repository
        self._accounts = accounts
        self._sample_interval = sample_interval_sec
        self._per_account_interval = per_account_interval_sec

        self._started_monotonic = time.monotonic()
        self._current_phase_name = metadata.phases[0].name if metadata.phases else "run"

        # Live rolling state for dashboard and incremental metrics
        self.latest_snapshot: QueueSnapshot | None = None
        self.latest_health: RabbitHealthStats = RabbitHealthStats()
        self.enqueued_count = 0
        self.sent_count = 0
        self.retried_count = 0
        self.failed_count = 0
        self.dead_count = 0
        self.canceled_count = 0
        self.reclaimed_leases = 0
        self.simulated_crashes = 0
        self.current_rps = 0.0

        self._recent_claim_ms: deque[float] = deque(maxlen=500)
        self._all_claim_ms: list[float] = []
        self._recent_tx_wait_ms: deque[float] = deque(maxlen=500)
        self._prev_sent_by_account: dict[int, int] = {}

        # Open file handles
        self._ts_file: TextIO | None = None
        self._ts_writer: csv.writer | None = None
        self._acct_file: TextIO | None = None
        self._acct_writer: csv.writer | None = None
        self._msg_gz: io.TextIOWrapper | None = None
        self._msg_writer: csv.writer | None = None
        self._msg_rows_since_flush = 0

    @property
    def elapsed_sec(self) -> float:
        return max(0.0, time.monotonic() - self._started_monotonic)

    @property
    def current_phase_name(self) -> str:
        return self._current_phase_name

    @property
    def recent_tx_wait_stats(self) -> LatencyStats:
        return compute_latency_stats(list(self._recent_tx_wait_ms))

    @property
    def recent_claim_stats(self) -> LatencyStats:
        return compute_latency_stats(list(self._recent_claim_ms))

    def set_phase(self, phase: LoadPhase) -> None:
        self._current_phase_name = phase.name

    def record_enqueued(self, count: int) -> None:
        self.enqueued_count += count

    def record_canceled(self, count: int) -> None:
        self.canceled_count += count

    def record_reclaimed(self, count: int) -> None:
        self.reclaimed_leases += count

    def record_simulated_crash(self, _sms: ClaimedSms) -> None:
        self.simulated_crashes += 1
        # RabbitMQ automatically requeues unacked messages on AMQP channel drop
        self.reclaimed_leases += 1

    def record_external_crash(self, _event: dict[str, Any]) -> None:
        self.simulated_crashes += 1
        self.reclaimed_leases += 1

    def record_claim_latency(self, latency_ms: float) -> None:
        self._recent_claim_ms.append(latency_ms)
        if len(self._all_claim_ms) < 200_000:
            self._all_claim_ms.append(latency_ms)

    def _write_message_row(
        self,
        *,
        message_id: int,
        account_id: int,
        lane: Lane,
        enqueued_at: datetime,
        claimed_at: datetime,
        finished_at: datetime,
        send_latency_ms: float,
        final_status: str,
        attempts: int,
        channel_id: int,
    ) -> None:
        if final_status == "sent":
            self.sent_count += 1
        elif final_status == "scheduled":
            self.retried_count += 1
        elif final_status == "failed":
            self.failed_count += 1
        elif final_status == "dead":
            self.dead_count += 1

        enqueued_ms = int(enqueued_at.timestamp() * 1000)
        claimed_ms = int(claimed_at.timestamp() * 1000)
        finished_ms = int(finished_at.timestamp() * 1000)
        queue_wait_ms = max(0.0, (claimed_at - enqueued_at).total_seconds() * 1000.0)
        e2e_ms = max(0.0, (finished_at - enqueued_at).total_seconds() * 1000.0)

        if lane == Lane.TRANSACTIONAL and final_status == "sent":
            self._recent_tx_wait_ms.append(queue_wait_ms)

        acct = self._accounts.get(account_id)
        acct_name = acct.name if acct else f"acct_{account_id}"
        tier = acct.tier.value if acct else "standard"

        if self._msg_writer is not None:
            self._msg_writer.writerow(
                [
                    message_id,
                    account_id,
                    acct_name,
                    tier,
                    int(lane),
                    self._current_phase_name,
                    enqueued_ms,
                    claimed_ms,
                    finished_ms,
                    round(queue_wait_ms, 2),
                    round(send_latency_ms, 2),
                    round(e2e_ms, 2),
                    final_status,
                    attempts,
                    channel_id,
                ]
            )
            self._msg_rows_since_flush += 1
            if self._msg_rows_since_flush >= 100 and self._msg_gz is not None:
                self._msg_gz.flush()
                self._msg_rows_since_flush = 0

    def record_delivery(
        self,
        sms: ClaimedSms,
        result: SendResult,
        final_status: str,
        finished_at: datetime,
    ) -> None:
        """Stream one local completed/retried/failed delivery to message_latencies.csv.gz."""
        self._write_message_row(
            message_id=sms.message_id,
            account_id=sms.account_id,
            lane=sms.lane,
            enqueued_at=sms.enqueued_at,
            claimed_at=sms.claimed_at,
            finished_at=finished_at,
            send_latency_ms=result.latency_ms,
            final_status=final_status,
            attempts=sms.attempts,
            channel_id=sms.channel_id,
        )

    def record_external_delivery(self, event: dict[str, Any]) -> None:
        """Stream one delivery reported by an external Docker worker via sms.events."""
        try:
            enq_dt = datetime.fromisoformat(str(event["enqueued_at"]))
            clm_dt = datetime.fromisoformat(str(event["claimed_at"]))
            fin_dt = datetime.fromisoformat(str(event["finished_at"]))
            self._write_message_row(
                message_id=int(event["message_id"]),
                account_id=int(event["account_id"]),
                lane=Lane(int(event["lane"])),
                enqueued_at=enq_dt,
                claimed_at=clm_dt,
                finished_at=fin_dt,
                send_latency_ms=float(event.get("send_latency_ms", 0.0)),
                final_status=str(event["status"]),
                attempts=int(event.get("attempts", 1)),
                channel_id=int(event.get("channel_id") or 0),
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug("Ignoring malformed external delivery event: %s", exc)

    async def start(self) -> None:
        """Create run directory, write initial metadata.json, and open CSV writers."""
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self._started_monotonic = time.monotonic()

        (self.run_dir / "metadata.json").write_text(
            self.metadata.model_dump_json(indent=2),
            encoding="utf-8",
        )

        self._ts_file = (self.run_dir / "timeseries.csv").open("w", newline="", encoding="utf-8")
        self._ts_writer = csv.writer(self._ts_file)
        self._ts_writer.writerow(
            [
                "elapsed_sec",
                "phase",
                "active_channels",
                "total_channels",
                "tx_channels_used",
                "vip_channels_used",
                "standard_channels_used",
                "tx_queue_depth",
                "bulk_queue_depth",
                "processing_count",
                "scheduled_count",
                "sent_rps",
                "enqueued_total",
                "sent_total",
                "claim_p95_ms",
                "rmq_messages_ready",
                "rmq_messages_unacked",
                "rmq_memory_mb",
                "rmq_queues_count",
                "rmq_connections_count",
                "rmq_channels_count",
            ]
        )

        self._acct_file = (self.run_dir / "per_account_timeseries.csv").open(
            "w", newline="", encoding="utf-8"
        )
        self._acct_writer = csv.writer(self._acct_file)
        self._acct_writer.writerow(
            [
                "elapsed_sec",
                "phase",
                "account_id",
                "account_name",
                "tier",
                "guaranteed_channels",
                "in_flight",
                "queued_tx",
                "queued_bulk",
                "sent_total",
                "sent_delta",
            ]
        )

        self._msg_gz = gzip.open(  # noqa: SIM115
            self.run_dir / "message_latencies.csv.gz",
            mode="wt",
            newline="",
            encoding="utf-8",
        )
        self._msg_writer = csv.writer(self._msg_gz)
        self._msg_writer.writerow(
            [
                "message_id",
                "account_id",
                "account_name",
                "tier",
                "lane",
                "phase",
                "enqueued_ms",
                "claimed_ms",
                "finished_ms",
                "queue_wait_ms",
                "send_latency_ms",
                "e2e_latency_ms",
                "status",
                "attempts",
                "channel_id",
            ]
        )

    async def run_sampler(self, stop_event: asyncio.Event) -> None:
        """Periodically sample global, per-account, and RabbitMQ Management health metrics."""
        last_sent = 0
        last_sample_time = time.monotonic()
        last_acct_sample_time = 0.0

        while not stop_event.is_set():
            try:
                now_mono = time.monotonic()
                snap = await self._repo.get_snapshot()
                health = await self._repo.get_health_stats()
                self.latest_snapshot = snap
                self.latest_health = health

                dt = max(0.1, now_mono - last_sample_time)
                broker_sent_total = sum(a.sent_total for a in snap.accounts)
                sent_now = max(self.sent_count, broker_sent_total)
                self.sent_count = sent_now
                rps = max(0.0, (sent_now - last_sent) / dt)
                self.current_rps = rps
                last_sent = sent_now
                last_sample_time = now_mono

                elapsed = round(self.elapsed_sec, 2)
                claim_p95 = self.recent_claim_stats.p95_ms

                if self._ts_writer is not None and self._ts_file is not None:
                    self._ts_writer.writerow(
                        [
                            elapsed,
                            self._current_phase_name,
                            snap.active_channels,
                            snap.total_channels,
                            snap.tx_channels_used,
                            snap.vip_channels_used,
                            snap.standard_channels_used,
                            snap.tx_queue_depth,
                            snap.bulk_queue_depth,
                            snap.processing_count,
                            snap.scheduled_count,
                            round(rps, 2),
                            self.enqueued_count,
                            sent_now,
                            claim_p95,
                            health.messages_ready,
                            health.messages_unacked,
                            health.memory_mb,
                            health.queues_count,
                            health.connections_count,
                            health.channels_count,
                        ]
                    )
                    self._ts_file.flush()

                if (
                    now_mono - last_acct_sample_time >= self._per_account_interval
                    and self._acct_writer is not None
                    and self._acct_file is not None
                ):
                    last_acct_sample_time = now_mono
                    for acct in snap.accounts:
                        prev_sent = self._prev_sent_by_account.get(acct.account_id, 0)
                        delta = max(0, acct.sent_total - prev_sent)
                        self._prev_sent_by_account[acct.account_id] = acct.sent_total
                        self._acct_writer.writerow(
                            [
                                elapsed,
                                self._current_phase_name,
                                acct.account_id,
                                acct.name,
                                acct.tier,
                                acct.guaranteed_channels,
                                acct.in_flight,
                                acct.queued_tx,
                                acct.queued_bulk,
                                acct.sent_total,
                                delta,
                            ]
                        )
                    self._acct_file.flush()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("Telemetry sampler error: %s", exc)

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=self._sample_interval)

    def _close_writers(self) -> None:
        for handle in (self._ts_file, self._acct_file, self._msg_gz):
            if handle is not None:
                handle.flush()
                handle.close()
        self._ts_file = None
        self._acct_file = None
        self._msg_gz = None

    async def finalize(self) -> RunSummary:
        """Flush files, compute exact RunSummary KPIs from disk + broker, and write summary.json."""
        self._close_writers()

        self.metadata.finished_at = datetime.now(UTC)
        (self.run_dir / "metadata.json").write_text(
            self.metadata.model_dump_json(indent=2),
            encoding="utf-8",
        )

        status_counts = await self._repo.get_status_counts()
        final_health = await self._repo.get_health_stats()
        elapsed = max(0.1, self.elapsed_sec)

        # 1. Exact latencies from message_latencies.csv.gz
        tx_waits: list[float] = []
        bulk_waits: list[float] = []
        vip_waits: list[float] = []
        tx_e2e: list[float] = []
        phase_tx_waits: dict[str, list[float]] = {}
        phase_vip_waits: dict[str, list[float]] = {}
        phase_bulk_waits: dict[str, list[float]] = {}
        phase_sent: dict[str, int] = {}

        msg_path = self.run_dir / "message_latencies.csv.gz"
        if msg_path.exists():
            with gzip.open(msg_path, mode="rt", encoding="utf-8") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    if row["status"] != "sent":
                        continue
                    wait_ms = float(row["queue_wait_ms"])
                    e2e_ms = float(row["e2e_latency_ms"])
                    lane = int(row["lane"])
                    tier = row["tier"]
                    phase = row["phase"]

                    phase_sent[phase] = phase_sent.get(phase, 0) + 1
                    if lane == int(Lane.TRANSACTIONAL):
                        tx_waits.append(wait_ms)
                        tx_e2e.append(e2e_ms)
                        phase_tx_waits.setdefault(phase, []).append(wait_ms)
                    elif tier == "vip":
                        vip_waits.append(wait_ms)
                        phase_vip_waits.setdefault(phase, []).append(wait_ms)
                    else:
                        bulk_waits.append(wait_ms)
                        phase_bulk_waits.setdefault(phase, []).append(wait_ms)

        # 2. Utilization, peak broker RAM/depth & per-phase stats from timeseries.csv
        busy_utils: list[float] = []
        phase_utils: dict[str, list[float]] = {}
        phase_rps: dict[str, list[float]] = {}
        max_ready = final_health.messages_ready
        max_unacked = final_health.messages_unacked
        max_mem_mb = final_health.memory_mb
        max_queues = final_health.queues_count

        ts_path = self.run_dir / "timeseries.csv"
        if ts_path.exists():
            with ts_path.open("r", encoding="utf-8") as fh:
                for row in csv.DictReader(fh):
                    total_ch = max(1, int(row["total_channels"]))
                    active_ch = int(row["active_channels"])
                    util = (active_ch / total_ch) * 100.0
                    phase = row["phase"]
                    q_total = int(row["tx_queue_depth"]) + int(row["bulk_queue_depth"])
                    if q_total > 0 or active_ch > 0:
                        busy_utils.append(util)
                    phase_utils.setdefault(phase, []).append(util)
                    phase_rps.setdefault(phase, []).append(float(row["sent_rps"]))
                    max_ready = max(max_ready, int(row.get("rmq_messages_ready", 0)))
                    max_unacked = max(max_unacked, int(row.get("rmq_messages_unacked", 0)))
                    max_mem_mb = max(max_mem_mb, float(row.get("rmq_memory_mb", 0.0)))
                    max_queues = max(max_queues, int(row.get("rmq_queues_count", 0)))

        # 3. VIP guaranteed SLA & Jain's Fairness Index from per_account_timeseries.csv
        vip_sla_samples: list[float] = []
        fairness_samples: list[float] = []
        acct_path = self.run_dir / "per_account_timeseries.csv"
        if acct_path.exists():
            by_tick: dict[str, list[dict[str, str]]] = {}
            with acct_path.open("r", encoding="utf-8") as fh:
                for row in csv.DictReader(fh):
                    by_tick.setdefault(row["elapsed_sec"], []).append(row)

            for rows in by_tick.values():
                std_contending_deltas: list[float] = []
                for row in rows:
                    tier = row["tier"]
                    guaranteed = int(row["guaranteed_channels"])
                    in_flight = int(row["in_flight"])
                    q_bulk = int(row["queued_bulk"])
                    q_tx = int(row["queued_tx"])
                    q_tot = q_bulk + q_tx

                    if tier == "vip" and guaranteed > 0 and (q_tot + in_flight) >= guaranteed:
                        vip_sla_samples.append(min(1.0, in_flight / guaranteed) * 100.0)

                    if (
                        tier == "standard"
                        and row["account_name"].startswith("std_bulk_")
                        and q_bulk > 0
                    ):
                        std_contending_deltas.append(float(row["sent_delta"]))

                if len(std_contending_deltas) >= 2 and sum(std_contending_deltas) > 0:
                    fairness_samples.append(compute_jains_fairness(std_contending_deltas))

        total_sent = max(self.sent_count, status_counts.get("sent", 0))
        total_failed = max(self.failed_count, status_counts.get("failed", 0))
        total_dead = max(self.dead_count, status_counts.get("dead", 0))
        total_canceled = max(self.canceled_count, status_counts.get("canceled", 0))
        total_remaining = (
            status_counts.get("queued", 0)
            + status_counts.get("scheduled", 0)
            + status_counts.get("processing", 0)
        )
        total_enqueued = max(
            self.enqueued_count,
            self._repo.state.enqueued_total,
            total_sent + total_failed + total_dead + total_canceled + total_remaining,
        )

        phase_summaries: list[PhaseSummary] = []
        for pm in self.metadata.phases:
            tx_st = compute_latency_stats(phase_tx_waits.get(pm.name, []))
            vip_st = compute_latency_stats(phase_vip_waits.get(pm.name, []))
            bulk_st = compute_latency_stats(phase_bulk_waits.get(pm.name, []))
            u_list = phase_utils.get(pm.name, [])
            r_list = phase_rps.get(pm.name, [])
            phase_summaries.append(
                PhaseSummary(
                    name=pm.name,
                    sent_count=phase_sent.get(pm.name, 0),
                    avg_rps=round(sum(r_list) / len(r_list), 2) if r_list else 0.0,
                    avg_utilization_pct=round(sum(u_list) / len(u_list), 1) if u_list else 0.0,
                    tx_wait_p50_ms=tx_st.p50_ms,
                    tx_wait_p95_ms=tx_st.p95_ms,
                    tx_wait_p99_ms=tx_st.p99_ms,
                    vip_wait_p95_ms=vip_st.p95_ms,
                    bulk_wait_p95_ms=bulk_st.p95_ms,
                )
            )

        summary = RunSummary(
            total_enqueued=total_enqueued,
            total_sent=total_sent,
            total_retried=max(self.retried_count, self._repo.state.retried_total),
            total_failed=total_failed,
            total_dead=total_dead,
            total_canceled=total_canceled,
            total_remaining=total_remaining,
            reclaimed_leases=max(self.reclaimed_leases, self._repo.state.reclaimed_leases),
            simulated_crashes=max(self.simulated_crashes, self._repo.state.simulated_crashes),
            elapsed_sec=round(elapsed, 2),
            avg_throughput_sms_per_sec=round(total_sent / elapsed, 2),
            channel_utilization_pct=(
                round(sum(busy_utils) / len(busy_utils), 1) if busy_utils else 0.0
            ),
            vip_guaranteed_sla_pct=(
                round(sum(vip_sla_samples) / len(vip_sla_samples), 1) if vip_sla_samples else 100.0
            ),
            bulk_jains_fairness_index=(
                round(sum(fairness_samples) / len(fairness_samples), 4) if fairness_samples else 1.0
            ),
            tx_queue_wait=compute_latency_stats(tx_waits),
            bulk_queue_wait=compute_latency_stats(bulk_waits),
            vip_queue_wait=compute_latency_stats(vip_waits),
            e2e_tx_latency=compute_latency_stats(tx_e2e),
            claim_query_latency=compute_latency_stats(self._all_claim_ms),
            phase_summaries=phase_summaries,
            backend_health={
                "topology": self.metadata.topology or self._repo.settings.topology,
                "final_messages_ready": final_health.messages_ready,
                "max_messages_ready": max_ready,
                "final_messages_unacked": final_health.messages_unacked,
                "max_messages_unacked": max_unacked,
                "final_memory_mb": final_health.memory_mb,
                "max_memory_mb": max_mem_mb,
                "queues_count": final_health.queues_count,
                "max_queues_count": max_queues,
                "connections_count": final_health.connections_count,
                "channels_count": final_health.channels_count,
            },
        )

        (self.run_dir / "summary.json").write_text(
            summary.model_dump_json(indent=2),
            encoding="utf-8",
        )
        return summary
