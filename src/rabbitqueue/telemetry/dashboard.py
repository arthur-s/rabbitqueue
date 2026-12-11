"""Live Rich console dashboard displaying channels, throughput, latency, and RabbitMQ health."""

from __future__ import annotations

import asyncio
import contextlib

from rich.console import Group
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from rabbitqueue.models import Lane
from rabbitqueue.telemetry.collector import TelemetryCollector


def _fmt_duration(seconds: float) -> str:
    total = int(max(0, seconds))
    mins, secs = divmod(total, 60)
    hours, mins = divmod(mins, 60)
    if hours > 0:
        return f"{hours:02d}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


class LiveDashboard:
    """Renders real-time terminal tables (channels, phase progress, RPS, OTP latency, RabbitMQ)."""

    def __init__(self, collector: TelemetryCollector) -> None:
        self._collector = collector

    def _render(self) -> Layout:
        c = self._collector
        meta = c.metadata
        snap = c.latest_snapshot
        health = c.latest_health
        tx_stats = c.recent_tx_wait_stats
        claim_stats = c.recent_claim_stats
        topology = meta.topology or meta.backend

        # Header panel
        elapsed = c.elapsed_sec
        pct = min(100.0, (elapsed / max(1, meta.duration_sec)) * 100.0)
        header_text = Text()
        header_text.append("rabbitqueue ", style="bold orange1")
        header_text.append(f"[{topology}] ", style="bold cyan")
        header_text.append(f"[{meta.profile}]  ", style="bold white")
        header_text.append(f"Phase: {c.current_phase_name}  ", style="bold yellow")
        header_text.append(
            f"Time: {_fmt_duration(elapsed)} / {_fmt_duration(meta.duration_sec)} ({pct:4.1f}%)  ",
            style="green",
        )
        header_text.append(
            f"Channels: {snap.active_channels if snap else 0}/{meta.channels_count}  "
            f"Delay: {meta.gateway_mean_latency_ms:.0f}ms  "
            f"RPS: {c.current_rps:.2f}",
            style="bold magenta",
        )
        header = Panel(
            header_text,
            title=f"RabbitMQ Multi-Tenant SMS Queue ({topology})",
            border_style="orange1",
        )

        # Left: Channels table
        ch_table = Table(title="Sending Channels (Token Pool)", expand=True, box=None)
        ch_table.add_column("CH", justify="right", style="cyan", width=4)
        ch_table.add_column("Account", style="white")
        ch_table.add_column("Tier", width=6)
        ch_table.add_column("Lane", width=5)
        ch_table.add_column("Worker", style="dim", no_wrap=True)
        ch_table.add_column("Msg", justify="right", width=9)

        if snap is not None:
            for ch in snap.channels:
                if ch.message_id is None:
                    ch_table.add_row(str(ch.channel_id), "[dim]idle[/dim]", "-", "-", "-", "-")
                else:
                    tier_style = "bold gold1" if ch.account_tier == "vip" else "white"
                    lane_label = (
                        "[bold green]TX[/bold green]"
                        if ch.lane == Lane.TRANSACTIONAL
                        else "[blue]BULK[/blue]"
                    )
                    worker_label = (ch.worker_id or "-")[:16]
                    ch_table.add_row(
                        str(ch.channel_id),
                        f"[{tier_style}]{ch.account_name or ch.account_id}[/{tier_style}]",
                        f"[{tier_style}]{ch.account_tier or '-'}[/{tier_style}]",
                        lane_label,
                        worker_label,
                        str(ch.message_id)[-8:],
                    )
        else:
            ch_table.add_row("-", "Waiting for first snapshot...", "-", "-", "-", "-")

        # Right top: Live KPIs & RabbitMQ Health
        kpi_table = Table(title="Live Metrics & RabbitMQ Health", expand=True, box=None)
        kpi_table.add_column("Metric", style="bold white")
        kpi_table.add_column("Value", justify="right", style="cyan")
        kpi_table.add_row("Topology", f"[bold orange1]{topology}[/bold orange1]")
        kpi_table.add_row("Enqueued / Sent", f"{c.enqueued_count:,} / {c.sent_count:,}")
        kpi_table.add_row(
            "Retried / Failed / Dead / Canceled",
            f"{c.retried_count} / {c.failed_count} / {c.dead_count} / {c.canceled_count}",
        )
        kpi_table.add_row(
            "Reclaimed / Crashes", f"{c.reclaimed_leases} / {c.simulated_crashes}"
        )
        kpi_table.add_row(
            "Queue Depth (TX / BULK / Retry)",
            (
                f"{snap.tx_queue_depth:,} / {snap.bulk_queue_depth:,} / {snap.scheduled_count:,}"
                if snap
                else "-"
            ),
        )
        kpi_table.add_row(
            "OTP Queue Wait (p50 / p95 / p99)",
            f"{tx_stats.p50_ms:.0f} / {tx_stats.p95_ms:.0f} / {tx_stats.p99_ms:.0f} ms",
        )
        kpi_table.add_row(
            "Claim Latency (p50 / p95)",
            f"{claim_stats.p50_ms:.2f} / {claim_stats.p95_ms:.2f} ms",
        )
        kpi_table.add_row(
            "RMQ Ready / Unacked",
            f"{health.messages_ready:,} / {health.messages_unacked:,}",
        )
        kpi_table.add_row(
            "RMQ RAM / Queues / Conns",
            f"{health.memory_mb:.1f} MB / {health.queues_count} / {health.connections_count}",
        )

        # Right bottom: Active Accounts breakdown
        acct_table = Table(title="Active Accounts", expand=True, box=None)
        acct_table.add_column("Account", style="white")
        acct_table.add_column("Tier", width=6)
        acct_table.add_column("InF", justify="right", width=4)
        acct_table.add_column("Guar", justify="right", width=4)
        acct_table.add_column("Q-TX", justify="right", width=6)
        acct_table.add_column("Q-Bulk", justify="right", width=7)
        acct_table.add_column("Sent", justify="right", width=7)

        if snap is not None:
            interesting = [
                a
                for a in snap.accounts
                if a.in_flight > 0 or a.queued_tx > 0 or a.queued_bulk > 0 or a.tier == "vip"
            ]
            for a in interesting[:12]:
                style = "bold gold1" if a.tier == "vip" else "white"
                acct_table.add_row(
                    f"[{style}]{a.name}[/{style}]",
                    a.tier,
                    str(a.in_flight),
                    str(a.guaranteed_channels),
                    str(a.queued_tx),
                    str(a.queued_bulk),
                    str(a.sent_total),
                )

        layout = Layout()
        layout.split_column(
            Layout(header, size=3),
            Layout(name="body"),
        )
        layout["body"].split_row(
            Layout(Panel(ch_table, border_style="blue"), ratio=2),
            Layout(Panel(Group(kpi_table, acct_table), border_style="green"), ratio=3),
        )
        return layout

    async def run(self, stop_event: asyncio.Event, refresh_hz: float = 2.0) -> None:
        """Start rich.live rendering loop until stop_event is set."""
        interval = 1.0 / max(0.5, refresh_hz)
        with Live(self._render(), refresh_per_second=refresh_hz, screen=False) as live:
            while not stop_event.is_set():
                live.update(self._render())
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=interval)
            live.update(self._render())
