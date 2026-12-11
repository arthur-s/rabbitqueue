"""Unit tests for config ('auto' CPU channels, 2s delay, topology), metrics, and reporting."""

from __future__ import annotations

import csv
import gzip
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from rabbitqueue.config import Settings
from rabbitqueue.telemetry.collector import compute_jains_fairness, compute_latency_stats
from rabbitqueue.telemetry.reporter import build_comparison_report, build_single_run_report
from rabbitqueue.telemetry.schema import (
    LatencyStats,
    PhaseMeta,
    PhaseSummary,
    RunMetadata,
    RunSummary,
)


def test_settings_auto_channels_default_2s_and_topology(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "RABBITQUEUE_CHANNELS",
        "RABBITQUEUE_GATEWAY_MEAN_LATENCY_MS",
        "RABBITQUEUE_TOPOLOGY",
    ):
        monkeypatch.delenv(var, raising=False)
    s = Settings(_env_file=None)  # type: ignore[call-arg]

    expected_cpus = max(1, os.cpu_count() or 4)
    assert s.topology == "tiered"
    assert s.backend_id == "rabbitmq-tiered"
    assert s.channels == "auto"
    assert s.effective_channels == expected_cpus
    assert s.effective_worker_concurrency == expected_cpus
    assert s.gateway_mean_latency_ms == 2000.0
    assert s.theoretical_capacity_rps == pytest.approx(expected_cpus / 2.0)


def test_settings_topology_override_and_validation() -> None:
    s = Settings(
        _env_file=None,  # type: ignore[call-arg]
        topology="per_tenant",  # type: ignore[arg-type]
        channels=6,
        tx_reserved_channels=1,
        gateway_mean_latency_ms=3000.0,
    )
    assert s.topology == "per-tenant"
    assert s.backend_id == "rabbitmq-per-tenant"
    assert s.effective_channels == 6
    assert s.effective_tx_reserved_channels == 1
    assert s.theoretical_capacity_rps == pytest.approx(2.0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, topology="invalid-mode")  # type: ignore[call-arg, arg-type]


def test_latency_and_fairness_math() -> None:
    stats = compute_latency_stats([10.0, 20.0, 30.0, 40.0, 100.0])
    assert stats.count == 5
    assert stats.p50_ms == 30.0
    assert stats.p95_ms == 100.0
    assert stats.max_ms == 100.0
    assert stats.mean_ms == 40.0

    assert compute_jains_fairness([10.0, 10.0, 10.0]) == 1.0
    assert compute_jains_fairness([10.0, 0.0]) == pytest.approx(0.5)


def _create_synthetic_run(
    run_dir: Path,
    backend: str,
    *,
    topology: str | None = None,
    otp_p95: float = 450.0,
    fairness: float = 0.985,
    vip_sla: float = 97.2,
) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    started = datetime.now(UTC) - timedelta(seconds=120)
    is_rmq = backend.startswith("rabbitmq")

    meta = RunMetadata(
        run_id=f"20261211_000000_{backend}_smoke-2m",
        backend=backend,
        topology=topology,
        profile="smoke-2m",
        seed=42,
        channels_count=10,
        worker_concurrency=10,
        tx_reserved_channels=2,
        gateway_mean_latency_ms=2000.0,
        duration_sec=120,
        started_at=started,
        finished_at=started + timedelta(seconds=120),
        backend_version=f"{backend} test",
        phases=[
            PhaseMeta(index=1, name="baseline", start_sec=0, end_sec=60, description="p1"),
            PhaseMeta(
                index=2, name="noisy_neighbor_storm", start_sec=60, end_sec=120, description="p2"
            ),
        ],
    )
    (run_dir / "metadata.json").write_text(meta.model_dump_json(indent=2), encoding="utf-8")

    health: dict[str, float | int | str] = (
        {
            "topology": topology or "tiered",
            "final_messages_ready": 0,
            "max_messages_ready": 420,
            "final_messages_unacked": 0,
            "max_messages_unacked": 10,
            "final_memory_mb": 115.2,
            "max_memory_mb": 134.8,
            "queues_count": 15 if topology == "tiered" else 41,
            "connections_count": 3,
            "channels_count": 14,
        }
        if is_rmq
        else {"final_dead_tuples": 42, "final_table_size_mb": 0.45}
    )

    summary = RunSummary(
        total_enqueued=500,
        total_sent=485,
        total_retried=12,
        total_failed=5,
        total_dead=0,
        total_canceled=10,
        reclaimed_leases=1,
        elapsed_sec=120.0,
        avg_throughput_sms_per_sec=4.04,
        channel_utilization_pct=88.5,
        vip_guaranteed_sla_pct=vip_sla,
        bulk_jains_fairness_index=fairness,
        tx_queue_wait=LatencyStats(
            count=80,
            mean_ms=220,
            p50_ms=180,
            p95_ms=otp_p95,
            p99_ms=otp_p95 * 1.4,
            max_ms=otp_p95 * 2,
        ),
        vip_queue_wait=LatencyStats(
            count=150, mean_ms=1200, p50_ms=900, p95_ms=2400, p99_ms=3200, max_ms=4100
        ),
        bulk_queue_wait=LatencyStats(
            count=255, mean_ms=4500, p50_ms=3800, p95_ms=9200, p99_ms=11000, max_ms=12500
        ),
        claim_query_latency=LatencyStats(
            count=600, mean_ms=1.4, p50_ms=1.1, p95_ms=2.8, p99_ms=4.1, max_ms=8.0
        ),
        phase_summaries=[
            PhaseSummary(
                name="baseline",
                sent_count=180,
                avg_rps=3.0,
                avg_utilization_pct=60.0,
                tx_wait_p50_ms=120,
                tx_wait_p95_ms=300,
                tx_wait_p99_ms=450,
            ),
            PhaseSummary(
                name="noisy_neighbor_storm",
                sent_count=305,
                avg_rps=5.0,
                avg_utilization_pct=99.0,
                tx_wait_p50_ms=210,
                tx_wait_p95_ms=otp_p95,
                tx_wait_p99_ms=otp_p95 * 1.3,
            ),
        ],
        backend_health=health,
    )
    (run_dir / "summary.json").write_text(summary.model_dump_json(indent=2), encoding="utf-8")

    with (run_dir / "timeseries.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        common_cols = [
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
        ]
        if is_rmq:
            w.writerow(
                common_cols
                + [
                    "rmq_messages_ready",
                    "rmq_messages_unacked",
                    "rmq_memory_mb",
                    "rmq_queues_count",
                    "rmq_connections_count",
                    "rmq_channels_count",
                ]
            )
        else:
            w.writerow(
                common_cols
                + [
                    "pg_live_tuples",
                    "pg_dead_tuples",
                    "pg_table_size_mb",
                    "pg_index_size_mb",
                    "pg_active_connections",
                    "pg_autovacuum_count",
                ]
            )
        for sec in range(0, 121, 10):
            phase = "baseline" if sec < 60 else "noisy_neighbor_storm"
            base = [
                sec,
                phase,
                9,
                10,
                2,
                3,
                4,
                1,
                200 if sec >= 60 else 10,
                9,
                0,
                4.5,
                500,
                sec * 4,
                2.3,
            ]
            if is_rmq:
                w.writerow(base + [201 if sec >= 60 else 11, 9, 120.5, 15, 3, 14])
            else:
                w.writerow(base + [500, 30, 0.4, 0.1, 8, 1])

    with (run_dir / "per_account_timeseries.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(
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
        for sec in range(0, 121, 10):
            w.writerow([sec, "baseline", 1, "vip_gold_1", "vip", 3, 3, 0, 50, sec * 2, 20])
            w.writerow([sec, "baseline", 3, "std_bulk_a", "standard", 0, 2, 0, 100, sec, 10])
            w.writerow([sec, "baseline", 4, "std_bulk_b", "standard", 0, 2, 0, 100, sec, 10])

    start_ms = int(started.timestamp() * 1000)
    with gzip.open(run_dir / "message_latencies.csv.gz", "wt", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(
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
        for idx in range(1, 31):
            t_ms = start_ms + idx * 3500
            w.writerow(
                [
                    idx,
                    8,
                    "otp_service_1",
                    "standard",
                    1,
                    "noisy_neighbor_storm",
                    t_ms,
                    t_ms + 250,
                    t_ms + 2250,
                    250.0,
                    2000.0,
                    2250.0,
                    "sent",
                    1,
                    1,
                ]
            )


def test_single_and_2way_and_3way_comparison_reports(tmp_path: Path) -> None:
    run_pg = tmp_path / "run_pg"
    run_tiered = tmp_path / "run_rmq_tiered"
    run_pt = tmp_path / "run_rmq_per_tenant"

    _create_synthetic_run(run_pg, "postgres", otp_p95=420.0, fairness=0.985, vip_sla=98.1)
    _create_synthetic_run(
        run_tiered,
        "rabbitmq-tiered",
        topology="tiered",
        otp_p95=460.0,
        fairness=0.452,
        vip_sla=76.5,
    )
    _create_synthetic_run(
        run_pt,
        "rabbitmq-per-tenant",
        topology="per-tenant",
        otp_p95=440.0,
        fairness=0.981,
        vip_sla=97.8,
    )

    # Single run reports for both PostgreSQL and RabbitMQ runs (Russian presentation layer)
    for run_dir in (run_pg, run_tiered, run_pt):
        html_path = build_single_run_report(run_dir)
        assert html_path.exists()
        md_path = run_dir / "report.md"
        assert md_path.exists()
        assert len(list((run_dir / "charts").glob("*.png"))) == 5

        html_text = html_path.read_text(encoding="utf-8")
        md_text = md_path.read_text(encoding="utf-8")
        assert '<html lang="ru">' in html_text
        assert "guide-box" in html_text
        assert "kpi-hint" in html_text
        assert "chart-note" in html_text
        assert "minmax(340px, 1fr)" in html_text
        assert "P1: Базовая нагрузка (baseline)" in html_text
        assert "P2: Шторм шумного соседа (bulk vs OTP)" in html_text
        assert "Что означает" in html_text
        assert "Ключевые показатели (KPI)" in md_text
        assert "P1: Базовая нагрузка (baseline)" in md_text

    rmq_html = (run_tiered / "report.html").read_text(encoding="utf-8")
    assert "Топология очередей RabbitMQ" in rmq_html
    assert "Память брокера RabbitMQ в конце теста (МБ)" in rmq_html

    pg_html = (run_pg / "report.html").read_text(encoding="utf-8")
    assert "Мёртвых кортежей в конце теста (dead tuples)" in pg_html

    # 2-way comparison: PostgreSQL vs RabbitMQ tiered
    comp2 = tmp_path / "compare_2way"
    comp2_html = build_comparison_report(run_pg, run_tiered, comp2)
    assert comp2_html.exists()
    assert '<html lang="ru">' in comp2_html.read_text(encoding="utf-8")
    assert (comp2 / "comparison.md").exists()
    assert (comp2 / "charts" / "compare_latency.png").exists()
    assert (comp2 / "charts" / "compare_fairness_sla.png").exists()

    # 3-way comparison: PostgreSQL vs RabbitMQ tiered vs RabbitMQ per-tenant
    comp3 = tmp_path / "compare_3way"
    comp3_html = build_comparison_report(run_pg, run_tiered, comp3, run_c=run_pt)
    assert comp3_html.exists()
    md3 = (comp3 / "comparison.md").read_text(encoding="utf-8")
    assert "Сравнение бэкендов" in md3
    assert "Индекс справедливости Bulk (Jain)" in md3
    assert "postgres" in md3
    assert "rabbitmq-tiered" in md3
    assert "rabbitmq-per-tenant" in md3


def test_cli_commands_registered() -> None:
    from typer.testing import CliRunner

    from rabbitqueue.cli import app

    runner = CliRunner()
    for args in (
        ["--help"],
        ["config", "--help"],
        ["broker", "--help"],
        ["broker", "init", "--help"],
        ["broker", "reset", "--help"],
        ["worker", "--help"],
        ["maintenance", "--help"],
        ["enqueue", "--help"],
        ["watch", "--help"],
        ["run", "--help"],
        ["report", "--help"],
        ["compare", "--help"],
    ):
        result = runner.invoke(app, args)
        assert result.exit_code == 0, f"CLI failed for {args}: {result.output}"
