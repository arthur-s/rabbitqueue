"""Command-line interface for rabbitqueue."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import platform
import random
import signal
import socket
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import typer
from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

from rabbitqueue.broker.repository import RabbitQueueBackend
from rabbitqueue.config import Settings
from rabbitqueue.loadgen.generator import LoadGenerator
from rabbitqueue.loadgen.profiles import get_profile
from rabbitqueue.models import ClaimedSms, Lane, NewSmsMessage
from rabbitqueue.telemetry.collector import TelemetryCollector
from rabbitqueue.telemetry.dashboard import LiveDashboard
from rabbitqueue.telemetry.reporter import build_comparison_report, build_single_run_report
from rabbitqueue.telemetry.schema import PhaseMeta, RunMetadata
from rabbitqueue.worker.gateway import MockSmsGateway, SendResult
from rabbitqueue.worker.maintenance import run_reaper_loop, run_retry_router_loop
from rabbitqueue.worker.runner import WorkerPool

app = typer.Typer(
    name="rabbitqueue",
    help="Multi-tenant SMS queue on RabbitMQ (tiered vs per-tenant) with load testing & reporting.",
    no_args_is_help=True,
)
broker_app = typer.Typer(help="RabbitMQ exchange, queue, DLX, and channel token commands.")
app.add_typer(broker_app, name="broker")

console = Console()


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)


def _build_settings(
    *,
    topology: str | None = None,
    channels: str | None = None,
    latency_ms: float | None = None,
    load_scale: float | None = None,
) -> Settings:
    overrides: dict[str, object] = {}
    if topology is not None:
        overrides["topology"] = topology
    if channels is not None:
        overrides["channels"] = channels
    if latency_ms is not None:
        overrides["gateway_mean_latency_ms"] = latency_ms
    if load_scale is not None:
        overrides["load_scale"] = load_scale
    return Settings(**overrides)  # type: ignore[arg-type]


@app.command("config")
def show_config(
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
) -> None:
    """Display effective resolved configuration (including topology and 'auto' CPU channels)."""
    s = _build_settings(topology=topology)
    table = Table(title="Effective rabbitqueue Configuration")
    table.add_column("Setting", style="bold cyan")
    table.add_column("Configured", style="white")
    table.add_column("Effective Value", style="bold green")

    table.add_row("topology", s.topology, f"{s.topology} (backend={s.backend_id})")
    table.add_row("amqp_url", s.amqp_url, s.amqp_url)
    table.add_row("management_url", s.management_url, s.management_url)
    table.add_row("prefetch_count", str(s.prefetch_count), str(s.prefetch_count))
    table.add_row(
        "channels",
        str(s.channels),
        f"{s.effective_channels} (host CPUs={os.cpu_count()})",
    )
    table.add_row(
        "worker_concurrency",
        str(s.worker_concurrency),
        str(s.effective_worker_concurrency),
    )
    table.add_row(
        "tx_reserved_channels",
        str(s.tx_reserved_channels),
        str(s.effective_tx_reserved_channels),
    )
    table.add_row(
        "vip1_guaranteed_channels",
        str(s.vip1_guaranteed_channels),
        str(s.effective_vip1_guaranteed_channels),
    )
    table.add_row(
        "vip2_guaranteed_channels",
        str(s.vip2_guaranteed_channels),
        str(s.effective_vip2_guaranteed_channels),
    )
    table.add_row(
        "standard_max_channels",
        str(s.standard_max_channels),
        str(s.effective_standard_max_channels),
    )
    table.add_row("burst_allowed", str(s.burst_allowed), str(s.burst_allowed))
    table.add_row(
        "gateway_mean_latency_ms",
        f"{s.gateway_mean_latency_ms:.0f} ms",
        f"{s.gateway_mean_latency_ms:.0f} ms (±{s.gateway_latency_jitter_pct * 100:.0f}%)",
    )
    table.add_row(
        "theoretical_capacity",
        "channels / mean_latency",
        (
            f"{s.theoretical_capacity_rps:.2f} SMS/sec "
            f"(~{s.theoretical_capacity_rps * 3600:,.0f} SMS/hr)"
        ),
    )
    table.add_row(
        "retry_base_backoff_seconds",
        str(s.retry_base_backoff_seconds),
        f"{s.retry_base_backoff_seconds}s -> {s.retry_base_backoff_seconds * 2}s -> "
        f"{s.retry_base_backoff_seconds * 4}s",
    )
    table.add_row("lease_seconds", str(s.lease_seconds), f"{s.lease_seconds}s")
    table.add_row("load_scale", str(s.load_scale), str(s.load_scale))
    table.add_row("results_dir", str(s.results_dir), str(s.results_dir))
    console.print(table)


@broker_app.command("init")
def broker_init(
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
    channels: str | None = typer.Option(
        None, help="Override RABBITQUEUE_CHANNELS (int or 'auto')."
    ),
) -> None:
    """Declare RabbitMQ exchanges, queues, retry/DLX bindings, and seed N channel tokens."""
    settings = _build_settings(topology=topology, channels=channels)

    async def _run() -> list[str]:
        backend = RabbitQueueBackend(settings)
        try:
            return await backend.init_broker(reseed_tokens=True)
        finally:
            await backend.close()

    declared = asyncio.run(_run())
    console.print(
        f"[green]Initialized RabbitMQ[/green] (topology={settings.topology}, "
        f"queues={len(declared)}, channels={settings.effective_channels}, "
        f"tx_reserved={settings.effective_tx_reserved_channels}, "
        f"vip1_guaranteed={settings.effective_vip1_guaranteed_channels}, "
        f"vip2_guaranteed={settings.effective_vip2_guaranteed_channels})."
    )


@broker_app.command("reset")
def broker_reset(
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
    channels: str | None = typer.Option(
        None, help="Override RABBITQUEUE_CHANNELS (int or 'auto')."
    ),
) -> None:
    """Delete all sms.* queues & exchanges and re-declare the selected topology cleanly."""
    settings = _build_settings(topology=topology, channels=channels)

    async def _run() -> list[str]:
        backend = RabbitQueueBackend(settings)
        try:
            return await backend.reset_broker()
        finally:
            await backend.close()

    declared = asyncio.run(_run())
    console.print(
        f"[green]Reset RabbitMQ[/green] (topology={settings.topology}, "
        f"queues={len(declared)}, channels={settings.effective_channels})."
    )


@app.command("worker")
def run_worker(
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
    worker_id: str | None = typer.Option(
        None,
        help="Worker prefix identifier (default: container/host hostname).",
    ),
    concurrency: int | None = typer.Option(
        None, help="Async worker count (default: auto/config)."
    ),
    latency_ms: float | None = typer.Option(None, help="Override mock SMS send delay (ms)."),
    with_maintenance: bool = typer.Option(
        True,
        help="Also run local Reaper and per-tenant RetryRouter loops in this process.",
    ),
) -> None:
    """Run standalone worker pool (supports multiple processes or scaled Docker containers)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger("rabbitqueue.worker")
    settings = _build_settings(topology=topology, latency_ms=latency_ms)
    eff_worker_id = worker_id or socket.gethostname()
    eff_concurrency = concurrency or settings.effective_worker_concurrency

    def _log_delivery(
        sms: ClaimedSms,
        result: SendResult,
        final_status: str,
        _finished_at: datetime,
    ) -> None:
        lane_name = "TX" if sms.lane == Lane.TRANSACTIONAL else "BULK"
        logger.info(
            "[%s] topo=%s ch=%d acct=%d lane=%s msg=%d status=%s latency=%.0fms",
            eff_worker_id,
            settings.topology,
            sms.channel_id,
            sms.account_id,
            lane_name,
            sms.message_id,
            final_status,
            result.latency_ms,
        )

    async def _run() -> None:
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)

        backend = RabbitQueueBackend(settings)
        await backend.init_broker(reseed_tokens=False)
        await backend.sync_active_queues_from_broker(force=True)
        try:
            gateway = MockSmsGateway(
                mean_latency_ms=settings.gateway_mean_latency_ms,
                latency_jitter_pct=settings.gateway_latency_jitter_pct,
                min_latency_ms=settings.gateway_min_latency_ms,
                max_latency_ms=settings.gateway_max_latency_ms,
                transient_error_rate=settings.gateway_transient_error_rate,
                permanent_error_rate=settings.gateway_permanent_error_rate,
                seed=hash(eff_worker_id),
            )
            workers = WorkerPool(
                backend,
                gateway,
                worker_prefix=eff_worker_id,
                concurrency=eff_concurrency,
                lease_duration=timedelta(seconds=settings.lease_seconds),
                tx_reserved_channels=settings.effective_tx_reserved_channels,
                retry_base_backoff_seconds=settings.retry_base_backoff_seconds,
                poll_fallback_seconds=settings.poll_fallback_seconds,
                contention_jitter_ms=settings.claim_contention_jitter_ms,
                accounts=backend.accounts,
                on_delivery=_log_delivery,
            )
            logger.info(
                "Starting worker '%s' (topology=%s, concurrency=%d, global_channels=%d, "
                "prefetch=%d, gateway_delay=%.0fms, maintenance=%s)",
                eff_worker_id,
                settings.topology,
                eff_concurrency,
                settings.effective_channels,
                settings.prefetch_count,
                settings.gateway_mean_latency_ms,
                with_maintenance,
            )
            tasks = [
                asyncio.create_task(backend.run_event_listener(stop_event)),
                asyncio.create_task(workers.run(stop_event)),
                asyncio.create_task(
                    run_reaper_loop(
                        backend,
                        stop_event,
                        interval_seconds=settings.reaper_interval_seconds,
                        retry_backoff=timedelta(seconds=settings.retry_base_backoff_seconds),
                    )
                ),
            ]
            if with_maintenance:
                tasks.append(asyncio.create_task(run_retry_router_loop(backend, stop_event)))
            await asyncio.gather(*tasks)
        finally:
            await backend.close()

    asyncio.run(_run())


@app.command("maintenance")
def run_maintenance(
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
) -> None:
    """Run dedicated background RetryRouter (per-tenant DLX promoter) & control listener."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logger = logging.getLogger("rabbitqueue.maintenance")
    settings = _build_settings(topology=topology)

    async def _run() -> None:
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)

        backend = RabbitQueueBackend(settings)
        await backend.init_broker(reseed_tokens=False)
        try:
            logger.info(
                "Starting maintenance service (topology=%s, retry_base=%.1fs)",
                settings.topology,
                settings.retry_base_backoff_seconds,
            )
            await asyncio.gather(
                backend.run_event_listener(stop_event),
                run_retry_router_loop(backend, stop_event),
            )
        finally:
            await backend.close()

    asyncio.run(_run())


@app.command("enqueue")
def enqueue_messages(
    account_id: int = typer.Option(
        3, "--account", "-a", help="Account ID (1-2 VIP, 3-7 bulk, 8-17 OTP)."
    ),
    count: int = typer.Option(10, "--count", "-c", min=1, help="Number of SMS to enqueue."),
    lane: str = typer.Option("bulk", "--lane", "-l", help="Traffic lane: 'tx' or 'bulk'."),
    campaign_id: int | None = typer.Option(None, help="Optional campaign ID for bulk tracking."),
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
) -> None:
    """Enqueue a batch of SMS into RabbitMQ (handy with distributed worker containers)."""
    lane_clean = lane.strip().lower()
    if lane_clean in ("tx", "transactional", "1"):
        lane_enum = Lane.TRANSACTIONAL
    elif lane_clean in ("bulk", "2"):
        lane_enum = Lane.BULK
    else:
        console.print(f"[red]Invalid lane '{lane}'. Use 'tx' or 'bulk'.[/red]")
        raise typer.Exit(code=1)

    settings = _build_settings(topology=topology)
    rng = random.Random()
    batch = [
        NewSmsMessage(
            account_id=account_id,
            campaign_id=campaign_id,
            lane=lane_enum,
            phone=f"+79{rng.randint(100000000, 999999999)}",
            body=f"[{'OTP' if lane_enum == Lane.TRANSACTIONAL else 'BULK'}] Manual msg #{i + 1}",
            max_attempts=settings.max_attempts,
        )
        for i in range(count)
    ]

    async def _run() -> int:
        backend = RabbitQueueBackend(settings)
        await backend.connect()
        try:
            return await backend.enqueue_batch(batch)
        finally:
            await backend.close()

    inserted = asyncio.run(_run())
    console.print(
        f"[green]Enqueued {inserted:,} SMS[/green] "
        f"(topology={settings.topology}, account={account_id}, "
        f"lane={lane_enum.name}, campaign_id={campaign_id})."
    )


@app.command("watch")
def watch_queue(
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
    refresh_hz: float = typer.Option(2.0, help="Dashboard refresh rate (Hz)."),
) -> None:
    """Live terminal monitor for channels, worker containers, queues, and RabbitMQ health."""
    settings = _build_settings(topology=topology)

    async def _run() -> None:
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)

        backend = RabbitQueueBackend(settings)
        await backend.connect()
        listener_task = asyncio.create_task(backend.run_event_listener(stop_event))
        interval = 1.0 / max(0.5, refresh_hz)

        def _build_view(snap, health, counts):
            ch_table = Table(
                title=f"Sending Channels (Token Pool — {settings.topology})",
                expand=True,
            )
            ch_table.add_column("CH", justify="right", style="cyan", width=4)
            ch_table.add_column("Account", style="white")
            ch_table.add_column("Tier", width=8)
            ch_table.add_column("Lane", width=6)
            ch_table.add_column("Worker / Container", style="yellow")
            ch_table.add_column("Msg ID", justify="right", width=10)

            for ch in snap.channels:
                if ch.message_id is None:
                    ch_table.add_row(str(ch.channel_id), "[dim]idle[/dim]", "-", "-", "-", "-")
                else:
                    t_style = "bold gold1" if ch.account_tier == "vip" else "white"
                    l_label = (
                        "[bold green]TX[/bold green]"
                        if ch.lane == Lane.TRANSACTIONAL
                        else "[blue]BULK[/blue]"
                    )
                    ch_table.add_row(
                        str(ch.channel_id),
                        f"[{t_style}]{ch.account_name or ch.account_id}[/{t_style}]",
                        f"[{t_style}]{ch.account_tier or '-'}[/{t_style}]",
                        l_label,
                        ch.worker_id or "-",
                        str(ch.message_id)[-8:],
                    )

            summary_line = (
                f"Active: [bold cyan]{snap.active_channels}/{snap.total_channels}[/bold cyan]"
                f" | Queued TX/Bulk/Retry: [bold]{snap.tx_queue_depth}/{snap.bulk_queue_depth}/"
                f"{snap.scheduled_count}[/bold] | "
                f"Sent: [bold green]{counts.get('sent', 0):,}[/bold green] | "
                f"Failed/Dead: {counts.get('failed', 0)}/{counts.get('dead', 0)} | "
                f"RMQ RAM: {health.memory_mb:.1f}MB (Q={health.queues_count}, "
                f"Unack={health.messages_unacked})"
            )
            return Panel(
                ch_table,
                title=f"rabbitqueue watch [{settings.topology}]",
                subtitle=summary_line,
                border_style="orange1",
            )

        try:
            snap = await backend.get_snapshot()
            health = await backend.get_health_stats()
            counts = await backend.get_status_counts()
            with Live(_build_view(snap, health, counts), refresh_per_second=refresh_hz) as live:
                while not stop_event.is_set():
                    snap = await backend.get_snapshot()
                    health = await backend.get_health_stats()
                    counts = await backend.get_status_counts()
                    live.update(_build_view(snap, health, counts))
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop_event.wait(), timeout=interval)
        finally:
            stop_event.set()
            await asyncio.gather(listener_task, return_exceptions=True)
            await backend.close()

    asyncio.run(_run())


@app.command("run")
def run_benchmark(
    profile: str = typer.Option(
        "smoke-2m",
        help="Load profile: smoke-2m, demo-10m, or soak-1h.",
    ),
    topology: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_TOPOLOGY ('tiered' or 'per-tenant').",
    ),
    channels: str | None = typer.Option(
        None,
        help="Override RABBITQUEUE_CHANNELS (integer or 'auto' for CPU count).",
    ),
    latency_ms: float | None = typer.Option(
        None,
        help="Override mean SMS gateway delay in ms (default from config: 2000ms).",
    ),
    load_scale: float | None = typer.Option(
        None,
        help="Override load multiplier relative to channel capacity (default: 1.0).",
    ),
    seed: int = typer.Option(42, help="Deterministic RNG seed for reproducible runs."),
    no_tui: bool = typer.Option(False, help="Disable live Rich dashboard (structured logs mode)."),
    skip_report: bool = typer.Option(False, help="Skip automatic report generation at end."),
    no_reset: bool = typer.Option(False, help="Do not purge/reset RabbitMQ queues before run."),
    external_workers: bool = typer.Option(
        False,
        help="Use external/Docker worker containers instead of spawning in-process workers.",
    ),
) -> None:
    """Run full local load test (workers + maintenance + load generator + telemetry + report)."""
    settings = _build_settings(
        topology=topology,
        channels=channels,
        latency_ms=latency_ms,
        load_scale=load_scale,
    )
    load_profile = get_profile(profile)

    if no_tui:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    else:
        logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")

    async def _run() -> None:
        stop_event = asyncio.Event()
        loadgen_stop = asyncio.Event()
        _install_signal_handlers(loadgen_stop)

        started_at = datetime.now(UTC)
        run_id = f"{started_at.strftime('%Y%m%d_%H%M%S')}_{settings.backend_id}_{load_profile.name}"
        run_dir = settings.results_dir / run_id

        collector_ref: list[TelemetryCollector] = []

        def _on_lazy_canceled(cnt: int) -> None:
            if collector_ref:
                collector_ref[0].record_canceled(cnt)

        def _on_ext_delivery(ev: dict[str, object]) -> None:
            if external_workers and collector_ref:
                collector_ref[0].record_external_delivery(ev)

        def _on_ext_crash(ev: dict[str, object]) -> None:
            if external_workers and collector_ref:
                collector_ref[0].record_external_crash(ev)

        backend = RabbitQueueBackend(
            settings,
            on_canceled=_on_lazy_canceled,
            on_external_delivery=_on_ext_delivery,
            on_external_crash=_on_ext_crash,
        )

        try:
            if no_reset:
                await backend.init_broker(reseed_tokens=not external_workers)
            else:
                await backend.reset_broker()

            broker_version = await backend.management_client.get_broker_version()
            accounts = await backend.get_accounts()

            metadata = RunMetadata(
                run_id=run_id,
                backend=settings.backend_id,
                topology=settings.topology,
                profile=load_profile.name,
                seed=seed,
                channels_count=settings.effective_channels,
                worker_concurrency=settings.effective_worker_concurrency,
                tx_reserved_channels=settings.effective_tx_reserved_channels,
                gateway_mean_latency_ms=settings.gateway_mean_latency_ms,
                load_scale=settings.load_scale,
                duration_sec=load_profile.duration_sec,
                started_at=started_at,
                backend_version=broker_version,
                python_version=sys.version.split()[0],
                host_info=f"{platform.system()} {platform.machine()} ({os.cpu_count()} CPUs)",
                phases=[
                    PhaseMeta(
                        index=p.index,
                        name=p.name,
                        start_sec=p.start_sec,
                        end_sec=p.end_sec,
                        description=p.description,
                    )
                    for p in load_profile.phases
                ],
            )

            collector = TelemetryCollector(
                run_dir,
                metadata,
                backend,
                accounts,
                sample_interval_sec=settings.metrics_sample_interval_seconds,
                per_account_interval_sec=settings.per_account_sample_interval_seconds,
            )
            collector_ref.append(collector)
            await collector.start()

            gateway = MockSmsGateway(
                mean_latency_ms=settings.gateway_mean_latency_ms,
                latency_jitter_pct=settings.gateway_latency_jitter_pct,
                min_latency_ms=settings.gateway_min_latency_ms,
                max_latency_ms=settings.gateway_max_latency_ms,
                transient_error_rate=settings.gateway_transient_error_rate,
                permanent_error_rate=settings.gateway_permanent_error_rate,
                seed=seed,
            )
            workers = WorkerPool(
                backend,
                gateway,
                worker_prefix="bench-w",
                concurrency=settings.effective_worker_concurrency,
                lease_duration=timedelta(seconds=settings.lease_seconds),
                tx_reserved_channels=settings.effective_tx_reserved_channels,
                retry_base_backoff_seconds=settings.retry_base_backoff_seconds,
                poll_fallback_seconds=settings.poll_fallback_seconds,
                contention_jitter_ms=settings.claim_contention_jitter_ms,
                accounts=accounts,
                on_claim_latency=collector.record_claim_latency,
                on_delivery=collector.record_delivery,
                on_simulated_crash=collector.record_simulated_crash,
            )
            generator = LoadGenerator(
                backend,
                gateway,
                load_profile,
                settings,
                seed=seed,
                on_phase_change=collector.set_phase,
                on_enqueued=collector.record_enqueued,
                on_canceled=collector.record_canceled,
            )

            bg_tasks: list[asyncio.Task[None]] = [
                asyncio.create_task(backend.run_event_listener(stop_event), name="events"),
                asyncio.create_task(collector.run_sampler(stop_event), name="sampler"),
            ]
            if not external_workers:
                bg_tasks.extend(
                    [
                        asyncio.create_task(workers.run(stop_event), name="workers"),
                        asyncio.create_task(
                            run_reaper_loop(
                                backend,
                                stop_event,
                                interval_seconds=settings.reaper_interval_seconds,
                                retry_backoff=timedelta(
                                    seconds=settings.retry_base_backoff_seconds
                                ),
                                on_reclaim=collector.record_reclaimed,
                            ),
                            name="reaper",
                        ),
                        asyncio.create_task(
                            run_retry_router_loop(backend, stop_event),
                            name="retry-router",
                        ),
                    ]
                )
            if not no_tui:
                dashboard = LiveDashboard(collector)
                bg_tasks.append(asyncio.create_task(dashboard.run(stop_event), name="dashboard"))

            try:
                await generator.run(loadgen_stop)

                # Wait for remaining queued/retry/processing messages to drain cleanly
                if not loadgen_stop.is_set():
                    drain_deadline = (
                        asyncio.get_running_loop().time() + settings.drain_timeout_seconds
                    )
                    while asyncio.get_running_loop().time() < drain_deadline:
                        counts = await backend.get_status_counts()
                        pending = (
                            counts.get("queued", 0)
                            + counts.get("scheduled", 0)
                            + counts.get("processing", 0)
                        )
                        if pending == 0:
                            break
                        try:
                            await asyncio.wait_for(loadgen_stop.wait(), timeout=1.0)
                            break
                        except TimeoutError:
                            pass
            finally:
                stop_event.set()
                await asyncio.gather(*bg_tasks, return_exceptions=True)

            summary = await collector.finalize()
        finally:
            await backend.close()

        console.print(
            f"\n[bold green]Benchmark finished![/bold green] "
            f"Topology: [bold orange1]{settings.topology}[/bold orange1]  |  "
            f"Artifacts saved to: [cyan]{run_dir}[/cyan]"
        )
        console.print(
            f"Sent: [bold]{summary.total_sent:,}[/bold] / {summary.total_enqueued:,}  |  "
            f"OTP Wait p50/p95/p99: [bold]{summary.tx_queue_wait.p50_ms:.0f} / "
            f"{summary.tx_queue_wait.p95_ms:.0f} / "
            f"{summary.tx_queue_wait.p99_ms:.0f} ms[/bold]  |  "
            f"VIP SLA: [bold]{summary.vip_guaranteed_sla_pct:.1f}%[/bold]  |  "
            f"Fairness: [bold]{summary.bulk_jains_fairness_index:.4f}[/bold]"
        )

        if not skip_report:
            report_path = build_single_run_report(run_dir)
            console.print(f"Visual report generated: [bold cyan]{report_path}[/bold cyan]")

    asyncio.run(_run())


@app.command("report")
def generate_report(
    run_dir: Path = typer.Argument(..., help="Path to a benchmark run directory."),
) -> None:
    """Generate standalone HTML report, PNG charts, and Markdown summary."""
    if not (run_dir / "metadata.json").exists():
        console.print(f"[red]Error:[/red] '{run_dir}' does not contain metadata.json")
        raise typer.Exit(code=1)
    report_html = build_single_run_report(run_dir)
    console.print(f"[green]Report generated:[/green] {report_html}")
    console.print(f"[green]Markdown summary:[/green] {run_dir / 'report.md'}")


@app.command("compare")
def compare_runs(
    run_a: Path = typer.Argument(..., help="First benchmark run directory (e.g. pgqueue)."),
    run_b: Path = typer.Argument(
        ..., help="Second benchmark run directory (e.g. rabbitqueue tiered)."
    ),
    run_c: Path | None = typer.Option(
        None,
        "--run-c",
        help="Optional third benchmark run directory (e.g. rabbitqueue per-tenant) for 3-way compare.",
    ),
    output_dir: Path = typer.Option(
        Path("results/comparison"),
        help="Output directory for side-by-side HTML/Markdown comparison report.",
    ),
) -> None:
    """Compare 2 or 3 benchmark runs (PostgreSQL vs RabbitMQ tiered vs RabbitMQ per-tenant)."""
    html_path = build_comparison_report(run_a, run_b, output_dir, run_c=run_c)
    console.print(f"[green]Comparison report generated:[/green] {html_path}")
    console.print(f"[green]Markdown summary:[/green] {output_dir / 'comparison.md'}")
