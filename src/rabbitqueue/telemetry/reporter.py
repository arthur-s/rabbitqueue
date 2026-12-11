"""Visual report generator producing standalone HTML, PNG charts, and Markdown summaries.

Works uniformly on any run directory adhering to the unified telemetry schema
(PostgreSQL `pgqueue`, RabbitMQ `rabbitmq-tiered`, and RabbitMQ `rabbitmq-per-tenant`).
"""

from __future__ import annotations

import csv
import gzip
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import plotly.graph_objects as go
from jinja2 import Template
from plotly.subplots import make_subplots

from rabbitqueue.telemetry.schema import PhaseMeta, RunMetadata, RunSummary

# Consistent clean color palette
COLORS = {
    "tx": "#10b981",  # Emerald
    "vip": "#f59e0b",  # Amber / Gold
    "std": "#3b82f6",  # Blue
    "idle": "#e5e7eb",  # Light gray
    "danger": "#ef4444",  # Red
    "purple": "#8b5cf6",  # Violet
    "slate": "#64748b",  # Slate
    "teal": "#14b8a6",  # Teal
}

COMPARE_PALETTE = [
    "#3b82f6",  # Run A (e.g. postgres)
    "#f59e0b",  # Run B (e.g. rabbitmq-tiered)
    "#10b981",  # Run C (e.g. rabbitmq-per-tenant)
]

ACCOUNT_PALETTE = [
    "#f59e0b",  # vip_gold_1
    "#d97706",  # vip_silver_2
    "#3b82f6",  # std_bulk_a
    "#6366f1",  # std_bulk_b
    "#06b6d4",  # std_bulk_c
    "#ec4899",  # std_bulk_d
    "#8b5cf6",  # std_bulk_e
]


def _load_run(
    run_dir: Path,
) -> tuple[
    RunMetadata, RunSummary, list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]
]:
    """Load metadata, summary, timeseries, per-account timeseries, and message latencies."""
    meta = RunMetadata.model_validate_json((run_dir / "metadata.json").read_text(encoding="utf-8"))
    summary = RunSummary.model_validate_json((run_dir / "summary.json").read_text(encoding="utf-8"))

    ts_rows: list[dict[str, Any]] = []
    ts_path = run_dir / "timeseries.csv"
    if ts_path.exists():
        with ts_path.open("r", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                ts_rows.append(
                    {
                        "elapsed_sec": float(r["elapsed_sec"]),
                        "phase": r["phase"],
                        "active_channels": int(r["active_channels"]),
                        "total_channels": int(r["total_channels"]),
                        "tx_channels_used": int(r["tx_channels_used"]),
                        "vip_channels_used": int(r["vip_channels_used"]),
                        "standard_channels_used": int(r["standard_channels_used"]),
                        "tx_queue_depth": int(r["tx_queue_depth"]),
                        "bulk_queue_depth": int(r["bulk_queue_depth"]),
                        "processing_count": int(r["processing_count"]),
                        "scheduled_count": int(r["scheduled_count"]),
                        "sent_rps": float(r["sent_rps"]),
                        "claim_p95_ms": float(r["claim_p95_ms"]),
                        # PostgreSQL health fields (default 0 on RabbitMQ runs)
                        "pg_dead_tuples": int(r.get("pg_dead_tuples", 0) or 0),
                        "pg_table_size_mb": float(r.get("pg_table_size_mb", 0.0) or 0.0),
                        "pg_index_size_mb": float(r.get("pg_index_size_mb", 0.0) or 0.0),
                        # RabbitMQ health fields (default 0 on Postgres runs)
                        "rmq_messages_ready": int(r.get("rmq_messages_ready", 0) or 0),
                        "rmq_messages_unacked": int(r.get("rmq_messages_unacked", 0) or 0),
                        "rmq_memory_mb": float(r.get("rmq_memory_mb", 0.0) or 0.0),
                        "rmq_queues_count": int(r.get("rmq_queues_count", 0) or 0),
                        "rmq_connections_count": int(r.get("rmq_connections_count", 0) or 0),
                        "rmq_channels_count": int(r.get("rmq_channels_count", 0) or 0),
                    }
                )

    acct_rows: list[dict[str, Any]] = []
    acct_path = run_dir / "per_account_timeseries.csv"
    if acct_path.exists():
        with acct_path.open("r", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                acct_rows.append(
                    {
                        "elapsed_sec": float(r["elapsed_sec"]),
                        "phase": r["phase"],
                        "account_id": int(r["account_id"]),
                        "account_name": r["account_name"],
                        "tier": r["tier"],
                        "in_flight": int(r["in_flight"]),
                        "queued_bulk": int(r["queued_bulk"]),
                        "sent_delta": int(r["sent_delta"]),
                    }
                )

    msg_rows: list[dict[str, Any]] = []
    msg_path = run_dir / "message_latencies.csv.gz"
    if msg_path.exists():
        start_ms = int(meta.started_at.timestamp() * 1000)
        with gzip.open(msg_path, mode="rt", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                if r["status"] != "sent":
                    continue
                msg_rows.append(
                    {
                        "elapsed_sec": max(0.0, (int(r["finished_ms"]) - start_ms) / 1000.0),
                        "lane": int(r["lane"]),
                        "tier": r["tier"],
                        "queue_wait_ms": float(r["queue_wait_ms"]),
                        "e2e_latency_ms": float(r["e2e_latency_ms"]),
                    }
                )

    return meta, summary, ts_rows, acct_rows, msg_rows


def _bin_otp_latencies(
    msg_rows: list[dict[str, Any]],
    duration_sec: int,
) -> tuple[list[float], list[float], list[float]]:
    """Aggregate OTP queue_wait_ms into ~60 time bins for crisp p50/p95 curves."""
    bin_size = max(5.0, duration_sec / 60.0)
    buckets: dict[int, list[float]] = {}
    for m in msg_rows:
        if m["lane"] != 1:
            continue
        b = int(m["elapsed_sec"] // bin_size)
        buckets.setdefault(b, []).append(m["queue_wait_ms"])

    xs: list[float] = []
    p50s: list[float] = []
    p95s: list[float] = []
    for b in sorted(buckets):
        vals = sorted(buckets[b])
        n = len(vals)
        xs.append(round((b + 0.5) * bin_size / 60.0, 2))
        p50s.append(round(vals[min(n - 1, int(0.50 * n))], 1))
        p95s.append(round(vals[min(n - 1, int(0.95 * n))], 1))
    return xs, p50s, p95s


def _add_mpl_phases(ax: Any, phases: list[PhaseMeta]) -> None:
    """Draw subtle vertical dividers and phase labels on Matplotlib axes."""
    _, ymax = ax.get_ylim()
    for p in phases:
        x_min = p.start_sec / 60.0
        if p.start_sec > 0:
            ax.axvline(x_min, color="#94a3b8", linestyle="--", linewidth=0.9, alpha=0.7)
        mid = ((p.start_sec + p.end_sec) / 2.0) / 60.0
        ax.text(
            mid,
            ymax * 0.96,
            f"P{p.index}",
            ha="center",
            va="top",
            fontsize=8,
            color="#475569",
            bbox={
                "boxstyle": "round,pad=0.2",
                "facecolor": "#f1f5f9",
                "edgecolor": "none",
                "alpha": 0.85,
            },
        )


def _add_plotly_phases(fig: go.Figure, phases: list[PhaseMeta]) -> None:
    for p in phases:
        if p.start_sec > 0:
            fig.add_vline(
                x=round(p.start_sec / 60.0, 2),
                line_dash="dash",
                line_color="rgba(148,163,184,0.6)",
                annotation_text=f"P{p.index}: {p.name}",
                annotation_position="top right",
                annotation_font_size=10,
            )


def _save_png_charts(
    charts_dir: Path,
    meta: RunMetadata,
    summary: RunSummary,
    ts_rows: list[dict[str, Any]],
    acct_rows: list[dict[str, Any]],
    msg_rows: list[dict[str, Any]],
) -> list[str]:
    """Generate 5 high-DPI PNG charts for GitHub Markdown reports."""
    charts_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"figure.dpi": 140, "axes.grid": True, "grid.alpha": 0.25})
    saved: list[str] = []

    t_min = [r["elapsed_sec"] / 60.0 for r in ts_rows]
    is_rmq = meta.backend.lower().startswith("rabbitmq")

    # Chart 1: Channel Allocation Over Time
    fig, ax = plt.subplots(figsize=(11, 4.4))
    if ts_rows:
        tx_ch = [r["tx_channels_used"] for r in ts_rows]
        vip_only = [max(0, r["vip_channels_used"]) for r in ts_rows]
        std_bulk = [
            max(0, r["active_channels"] - r["tx_channels_used"] - r["vip_channels_used"])
            for r in ts_rows
        ]
        ax.stackplot(
            t_min,
            tx_ch,
            vip_only,
            std_bulk,
            labels=["Transactional (OTP)", "VIP Accounts", "Standard Bulk"],
            colors=[COLORS["tx"], COLORS["vip"], COLORS["std"]],
            alpha=0.85,
        )
        ax.axhline(
            meta.channels_count,
            color="#334155",
            linestyle=":",
            linewidth=1.2,
            label=f"Capacity ({meta.channels_count} ch)",
        )
        ax.set_ylim(0, meta.channels_count * 1.15)
        _add_mpl_phases(ax, meta.phases)
    ax.set_title(f"Channel Allocation Over Time ({meta.backend} / {meta.profile})")
    ax.set_xlabel("Elapsed Time (minutes)")
    ax.set_ylabel("Active Channels")
    ax.legend(loc="upper left", frameon=True)
    fig.tight_layout()
    p1 = charts_dir / "01_channel_allocation.png"
    fig.savefig(p1)
    plt.close(fig)
    saved.append(p1.name)

    # Chart 2: OTP Queue Wait Latency vs Bulk Queue Depth
    fig, ax1 = plt.subplots(figsize=(11, 4.4))
    if ts_rows:
        bulk_q = [r["bulk_queue_depth"] for r in ts_rows]
        ax1.fill_between(t_min, bulk_q, color=COLORS["std"], alpha=0.22, label="Bulk Queue Depth")
        ax1.set_ylabel("Bulk Queue Depth (SMS)", color=COLORS["std"])
        ax1.set_xlabel("Elapsed Time (minutes)")
        ax1.set_ylim(0, max(10, max(bulk_q) * 1.2))
        _add_mpl_phases(ax1, meta.phases)

        ax2 = ax1.twinx()
        ax2.grid(False)
        otp_x, otp_p50, otp_p95 = _bin_otp_latencies(msg_rows, meta.duration_sec)
        if otp_x:
            ax2.plot(otp_x, otp_p50, color=COLORS["tx"], linewidth=2.0, label="OTP Wait p50 (ms)")
            ax2.plot(
                otp_x,
                otp_p95,
                color=COLORS["danger"],
                linewidth=1.8,
                linestyle="-.",
                label="OTP Wait p95 (ms)",
            )
        ax2.set_ylabel("Transactional OTP Queue Wait (ms)", color=COLORS["danger"])
        lines1, labels1 = ax1.get_legend_handles_labels()
        lines2, labels2 = ax2.get_legend_handles_labels()
        ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", frameon=True)
    ax1.set_title("Noisy-Neighbor Isolation: OTP Queue Wait vs Bulk Queue Depth")
    fig.tight_layout()
    p2 = charts_dir / "02_otp_latency_vs_bulk_depth.png"
    fig.savefig(p2)
    plt.close(fig)
    saved.append(p2.name)

    # Chart 3: Per-Account Channel Share Over Time (VIP & Standard Bulk)
    fig, ax = plt.subplots(figsize=(11, 4.4))
    focus_accounts = [
        "vip_gold_1",
        "vip_silver_2",
        "std_bulk_a",
        "std_bulk_b",
        "std_bulk_c",
        "std_bulk_d",
        "std_bulk_e",
    ]
    by_acct: dict[str, tuple[list[float], list[int]]] = {}
    for r in acct_rows:
        name = r["account_name"]
        if name in focus_accounts:
            xs, ys = by_acct.setdefault(name, ([], []))
            xs.append(r["elapsed_sec"] / 60.0)
            ys.append(r["in_flight"])
    for idx, name in enumerate(focus_accounts):
        if name in by_acct:
            xs, ys = by_acct[name]
            lw = 2.4 if name.startswith("vip_") else 1.5
            ax.plot(
                xs,
                ys,
                label=name,
                color=ACCOUNT_PALETTE[idx % len(ACCOUNT_PALETTE)],
                linewidth=lw,
                alpha=0.9,
            )
    if by_acct:
        ax.set_ylim(0, max(meta.channels_count * 0.75, 4))
        _add_mpl_phases(ax, meta.phases)
    ax.set_title("Per-Account Active Channels (VIP Guarantees & Standard Fair Share)")
    ax.set_xlabel("Elapsed Time (minutes)")
    ax.set_ylabel("In-Flight Channels")
    ax.legend(loc="upper left", ncol=4, fontsize=8, frameon=True)
    fig.tight_layout()
    p3 = charts_dir / "03_per_account_fairness.png"
    fig.savefig(p3)
    plt.close(fig)
    saved.append(p3.name)

    # Chart 4: Queue Wait Latency Percentiles Comparison
    fig, ax = plt.subplots(figsize=(9, 4.2))
    categories = ["Transactional (OTP)", "VIP Bulk", "Standard Bulk"]
    p50_vals = [
        summary.tx_queue_wait.p50_ms,
        summary.vip_queue_wait.p50_ms,
        summary.bulk_queue_wait.p50_ms,
    ]
    p95_vals = [
        summary.tx_queue_wait.p95_ms,
        summary.vip_queue_wait.p95_ms,
        summary.bulk_queue_wait.p95_ms,
    ]
    p99_vals = [
        summary.tx_queue_wait.p99_ms,
        summary.vip_queue_wait.p99_ms,
        summary.bulk_queue_wait.p99_ms,
    ]
    x_pos = [0, 1, 2]
    width = 0.25
    ax.bar([x - width for x in x_pos], p50_vals, width=width, label="p50", color=COLORS["tx"])
    ax.bar(x_pos, p95_vals, width=width, label="p95", color=COLORS["vip"])
    ax.bar([x + width for x in x_pos], p99_vals, width=width, label="p99", color=COLORS["danger"])
    ax.set_xticks(x_pos)
    ax.set_xticklabels(categories)
    ax.set_ylabel("Queue Wait Time (ms)")
    ax.set_title("Queue Wait Latency Percentiles by Traffic Class")
    ax.legend()
    fig.tight_layout()
    p4 = charts_dir / "04_latency_distribution.png"
    fig.savefig(p4)
    plt.close(fig)
    saved.append(p4.name)

    # Chart 5: Backend Health (Adaptive: RabbitMQ RAM/Unacked OR PostgreSQL Dead Tuples)
    fig, ax1 = plt.subplots(figsize=(11, 4.4))
    if ts_rows:
        claim_p95 = [r["claim_p95_ms"] for r in ts_rows]
        ax1.plot(
            t_min, claim_p95, color=COLORS["purple"], linewidth=1.8, label="Claim Latency p95 (ms)"
        )
        ax1.set_xlabel("Elapsed Time (minutes)")
        ax1.set_ylabel("Claim Latency p95 (ms)", color=COLORS["purple"])
        ax1.set_ylim(0, max(5.0, max(claim_p95) * 1.25))
        _add_mpl_phases(ax1, meta.phases)

        ax2 = ax1.twinx()
        ax2.grid(False)
        if is_rmq:
            mem_mb = [r["rmq_memory_mb"] for r in ts_rows]
            ax2.fill_between(
                t_min, mem_mb, color=COLORS["teal"], alpha=0.22, label="RabbitMQ RAM (MB)"
            )
            ax2.set_ylabel("RabbitMQ Broker RAM (MB)", color=COLORS["teal"])
        else:
            dead_tup = [r["pg_dead_tuples"] for r in ts_rows]
            ax2.fill_between(
                t_min, dead_tup, color=COLORS["slate"], alpha=0.2, label="PG Dead Tuples"
            )
            ax2.set_ylabel("PostgreSQL Dead Tuples", color=COLORS["slate"])

        l1, lb1 = ax1.get_legend_handles_labels()
        l2, lb2 = ax2.get_legend_handles_labels()
        ax1.legend(l1 + l2, lb1 + lb2, loc="upper left", frameon=True)

    health_title = (
        f"RabbitMQ Health Over Time ({meta.backend}: Claim Latency & Broker RAM)"
        if is_rmq
        else "PostgreSQL Scheduler Health Over Time (Claim Latency & Dead Tuples)"
    )
    ax1.set_title(health_title)
    fig.tight_layout()
    p5 = charts_dir / "05_backend_health.png"
    fig.savefig(p5)
    plt.close(fig)
    saved.append(p5.name)

    return saved


def _build_plotly_divs(
    meta: RunMetadata,
    summary: RunSummary,
    ts_rows: list[dict[str, Any]],
    acct_rows: list[dict[str, Any]],
    msg_rows: list[dict[str, Any]],
) -> dict[str, str]:
    """Build interactive Plotly HTML chart fragments embedded in report.html."""
    t_min = [round(r["elapsed_sec"] / 60.0, 2) for r in ts_rows]
    is_rmq = meta.backend.lower().startswith("rabbitmq")
    divs: dict[str, str] = {}

    # 1. Channel allocation
    fig1 = go.Figure()
    if ts_rows:
        fig1.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["tx_channels_used"] for r in ts_rows],
                mode="lines",
                stackgroup="one",
                name="Transactional (OTP)",
                line={"color": COLORS["tx"]},
            )
        )
        fig1.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["vip_channels_used"] for r in ts_rows],
                mode="lines",
                stackgroup="one",
                name="VIP Accounts",
                line={"color": COLORS["vip"]},
            )
        )
        fig1.add_trace(
            go.Scatter(
                x=t_min,
                y=[
                    max(0, r["active_channels"] - r["tx_channels_used"] - r["vip_channels_used"])
                    for r in ts_rows
                ],
                mode="lines",
                stackgroup="one",
                name="Standard Bulk",
                line={"color": COLORS["std"]},
            )
        )
        _add_plotly_phases(fig1, meta.phases)
    fig1.update_layout(
        title="1. Active Channel Allocation Over Time",
        xaxis_title="Elapsed Time (min)",
        yaxis_title="Channels",
        template="plotly_white",
        height=380,
        margin={"t": 55, "b": 45, "l": 50, "r": 25},
    )
    divs["channels"] = fig1.to_html(full_html=False, include_plotlyjs=False)

    # 2. OTP latency vs Bulk Queue Depth
    fig2 = make_subplots(specs=[[{"secondary_y": True}]])
    if ts_rows:
        fig2.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["bulk_queue_depth"] for r in ts_rows],
                fill="tozeroy",
                name="Bulk Queue Depth",
                line={"color": COLORS["std"]},
            ),
            secondary_y=False,
        )
        otp_x, otp_p50, otp_p95 = _bin_otp_latencies(msg_rows, meta.duration_sec)
        fig2.add_trace(
            go.Scatter(
                x=otp_x,
                y=otp_p50,
                name="OTP Wait p50 (ms)",
                line={"color": COLORS["tx"], "width": 2.2},
            ),
            secondary_y=True,
        )
        fig2.add_trace(
            go.Scatter(
                x=otp_x,
                y=otp_p95,
                name="OTP Wait p95 (ms)",
                line={"color": COLORS["danger"], "width": 2.0, "dash": "dashdot"},
            ),
            secondary_y=True,
        )
        _add_plotly_phases(fig2, meta.phases)
    fig2.update_layout(
        title="2. Transactional OTP Wait Latency vs Bulk Queue Depth",
        xaxis_title="Elapsed Time (min)",
        template="plotly_white",
        height=380,
        margin={"t": 55, "b": 45, "l": 50, "r": 50},
    )
    fig2.update_yaxes(title_text="Bulk Queue Depth (SMS)", secondary_y=False)
    fig2.update_yaxes(title_text="OTP Queue Wait (ms)", secondary_y=True)
    divs["otp_isolation"] = fig2.to_html(full_html=False, include_plotlyjs=False)

    # 3. Per-account channels
    fig3 = go.Figure()
    focus = [
        "vip_gold_1",
        "vip_silver_2",
        "std_bulk_a",
        "std_bulk_b",
        "std_bulk_c",
        "std_bulk_d",
        "std_bulk_e",
    ]
    by_acct: dict[str, tuple[list[float], list[int]]] = {}
    for r in acct_rows:
        name = r["account_name"]
        if name in focus:
            xs, ys = by_acct.setdefault(name, ([], []))
            xs.append(round(r["elapsed_sec"] / 60.0, 2))
            ys.append(r["in_flight"])
    for idx, name in enumerate(focus):
        if name in by_acct:
            xs, ys = by_acct[name]
            fig3.add_trace(
                go.Scatter(
                    x=xs,
                    y=ys,
                    mode="lines",
                    name=name,
                    line={
                        "color": ACCOUNT_PALETTE[idx % len(ACCOUNT_PALETTE)],
                        "width": 2.6 if name.startswith("vip_") else 1.6,
                    },
                )
            )
    if by_acct:
        _add_plotly_phases(fig3, meta.phases)
    fig3.update_layout(
        title="3. Per-Account Active Channels (VIP Guarantees & Fair Share)",
        xaxis_title="Elapsed Time (min)",
        yaxis_title="In-Flight Channels",
        template="plotly_white",
        height=380,
        margin={"t": 55, "b": 45, "l": 50, "r": 25},
    )
    divs["fairness"] = fig3.to_html(full_html=False, include_plotlyjs=False)

    # 4. Queue wait percentile bars
    fig4 = go.Figure()
    cats = ["Transactional (OTP)", "VIP Bulk", "Standard Bulk"]
    fig4.add_trace(
        go.Bar(
            name="p50",
            x=cats,
            y=[
                summary.tx_queue_wait.p50_ms,
                summary.vip_queue_wait.p50_ms,
                summary.bulk_queue_wait.p50_ms,
            ],
            marker_color=COLORS["tx"],
        )
    )
    fig4.add_trace(
        go.Bar(
            name="p95",
            x=cats,
            y=[
                summary.tx_queue_wait.p95_ms,
                summary.vip_queue_wait.p95_ms,
                summary.bulk_queue_wait.p95_ms,
            ],
            marker_color=COLORS["vip"],
        )
    )
    fig4.add_trace(
        go.Bar(
            name="p99",
            x=cats,
            y=[
                summary.tx_queue_wait.p99_ms,
                summary.vip_queue_wait.p99_ms,
                summary.bulk_queue_wait.p99_ms,
            ],
            marker_color=COLORS["danger"],
        )
    )
    fig4.update_layout(
        barmode="group",
        title="4. Queue Wait Percentiles by Traffic Class",
        yaxis_title="Wait Latency (ms)",
        template="plotly_white",
        height=360,
        margin={"t": 55, "b": 45, "l": 50, "r": 25},
    )
    divs["latency_bars"] = fig4.to_html(full_html=False, include_plotlyjs=False)

    # 5. Adaptive Backend Health
    fig5 = make_subplots(specs=[[{"secondary_y": True}]])
    if ts_rows:
        fig5.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["claim_p95_ms"] for r in ts_rows],
                name="Claim Latency p95 (ms)",
                line={"color": COLORS["purple"], "width": 2.0},
            ),
            secondary_y=False,
        )
        if is_rmq:
            fig5.add_trace(
                go.Scatter(
                    x=t_min,
                    y=[r["rmq_memory_mb"] for r in ts_rows],
                    fill="tozeroy",
                    name="RabbitMQ RAM (MB)",
                    line={"color": COLORS["teal"]},
                ),
                secondary_y=True,
            )
            fig5.add_trace(
                go.Scatter(
                    x=t_min,
                    y=[r["rmq_messages_unacked"] for r in ts_rows],
                    name="RMQ Unacked SMS",
                    line={"color": COLORS["vip"], "dash": "dot"},
                ),
                secondary_y=False,
            )
        else:
            fig5.add_trace(
                go.Scatter(
                    x=t_min,
                    y=[r["pg_dead_tuples"] for r in ts_rows],
                    fill="tozeroy",
                    name="PG Dead Tuples",
                    line={"color": COLORS["slate"]},
                ),
                secondary_y=True,
            )
        _add_plotly_phases(fig5, meta.phases)
    fig5.update_layout(
        title=(
            "5. RabbitMQ Claim Latency, Unacked & Broker RAM Over Time"
            if is_rmq
            else "5. PostgreSQL Scheduler Latency & Dead Tuples Over Time"
        ),
        xaxis_title="Elapsed Time (min)",
        template="plotly_white",
        height=360,
        margin={"t": 55, "b": 45, "l": 50, "r": 50},
    )
    fig5.update_yaxes(title_text="Claim p95 (ms) / Unacked", secondary_y=False)
    fig5.update_yaxes(
        title_text="RabbitMQ RAM (MB)" if is_rmq else "Dead Tuples",
        secondary_y=True,
    )
    divs["health"] = fig5.to_html(full_html=False, include_plotlyjs=False)

    return divs


SINGLE_HTML_TEMPLATE = Template("""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>SMS Queue Benchmark Report — {{ meta.run_id }}</title>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
  <style>
    :root { --bg:#f8fafc; --card:#ffffff; --text:#0f172a; --muted:#64748b; --border:#e2e8f0; --accent:#2563eb; }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); line-height: 1.5; }
    .container { max-width: 1240px; margin: 0 auto; padding: 28px 20px 60px; }
    header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; border-bottom: 2px solid var(--border); padding-bottom: 16px; margin-bottom: 24px; }
    h1 { margin: 0; font-size: 1.75rem; }
    .badge { display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 0.8rem; font-weight: 600; background: #dbeafe; color: #1d4ed8; margin-left: 8px; }
    .meta-line { color: var(--muted); font-size: 0.9rem; margin-top: 6px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 14px; margin-bottom: 24px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px; box-shadow: 0 1px 2px rgba(15,23,42,0.04); }
    .kpi-label { font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); }
    .kpi-value { font-size: 1.55rem; font-weight: 700; margin-top: 4px; color: var(--text); }
    .kpi-sub { font-size: 0.82rem; color: var(--muted); margin-top: 2px; }
    .chart-card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px; margin-bottom: 20px; box-shadow: 0 1px 2px rgba(15,23,42,0.04); }
    table { width: 100%; border-collapse: collapse; font-size: 0.9rem; }
    th, td { padding: 10px 12px; border-bottom: 1px solid var(--border); text-align: right; }
    th:first-child, td:first-child { text-align: left; }
    th { background: #f1f5f9; font-weight: 600; color: #334155; }
    h2 { font-size: 1.2rem; margin: 28px 0 12px; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>SMS Queue Load Test Report <span class="badge">{{ meta.backend | upper }}</span><span class="badge">{{ meta.profile }}</span></h1>
        <div class="meta-line">
          Run ID: <code>{{ meta.run_id }}</code> &middot;
          Channels: <strong>{{ meta.channels_count }}</strong> (TX reserved: {{ meta.tx_reserved_channels }}) &middot;
          Gateway Delay: <strong>{{ meta.gateway_mean_latency_ms | round(0) | int }} ms</strong> &middot;
          Duration: <strong>{{ summary.elapsed_sec | round(1) }}s</strong> &middot;
          Engine: {{ meta.backend_version or "n/a" }}
        </div>
      </div>
    </header>

    <div class="grid">
      <div class="card">
        <div class="kpi-label">Total Sent / Enqueued</div>
        <div class="kpi-value">{{ "{:,}".format(summary.total_sent) }}</div>
        <div class="kpi-sub">of {{ "{:,}".format(summary.total_enqueued) }} enqueued (canceled: {{ summary.total_canceled }}, failed: {{ summary.total_failed }}, dead: {{ summary.total_dead }})</div>
      </div>
      <div class="card">
        <div class="kpi-label">OTP Queue Wait (p50 / p95)</div>
        <div class="kpi-value">{{ summary.tx_queue_wait.p50_ms | round(0) | int }} / {{ summary.tx_queue_wait.p95_ms | round(0) | int }} ms</div>
        <div class="kpi-sub">p99: {{ summary.tx_queue_wait.p99_ms | round(0) | int }} ms &middot; count: {{ summary.tx_queue_wait.count }}</div>
      </div>
      <div class="card">
        <div class="kpi-label">VIP Guaranteed SLA</div>
        <div class="kpi-value">{{ summary.vip_guaranteed_sla_pct }}%</div>
        <div class="kpi-sub">VIP wait p95: {{ summary.vip_queue_wait.p95_ms | round(0) | int }} ms</div>
      </div>
      <div class="card">
        <div class="kpi-label">Jain's Fairness Index</div>
        <div class="kpi-value">{{ summary.bulk_jains_fairness_index }}</div>
        <div class="kpi-sub">1.000 = perfect fair share across bulk tenants</div>
      </div>
      <div class="card">
        <div class="kpi-label">Throughput &amp; Utilization</div>
        <div class="kpi-value">{{ summary.avg_throughput_sms_per_sec }} SMS/s</div>
        <div class="kpi-sub">Busy utilization: {{ summary.channel_utilization_pct }}% &middot; Claim p95: {{ summary.claim_query_latency.p95_ms }} ms</div>
      </div>
      <div class="card">
        <div class="kpi-label">Reliability &amp; Recovery</div>
        <div class="kpi-value">{{ summary.reclaimed_leases }} recovered</div>
        <div class="kpi-sub">Retried: {{ summary.total_retried }} &middot; Crashes: {{ summary.simulated_crashes }} &middot; Remaining: {{ summary.total_remaining }}</div>
      </div>
    </div>

    <div class="chart-card">{{ divs.channels | safe }}</div>
    <div class="chart-card">{{ divs.otp_isolation | safe }}</div>
    <div class="chart-card">{{ divs.fairness | safe }}</div>
    <div class="chart-card">{{ divs.latency_bars | safe }}</div>
    <div class="chart-card">{{ divs.health | safe }}</div>

    <h2>Phase Breakdown</h2>
    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Phase</th>
            <th>Sent SMS</th>
            <th>Avg RPS</th>
            <th>Utilization %</th>
            <th>OTP Wait p50 (ms)</th>
            <th>OTP Wait p95 (ms)</th>
            <th>OTP Wait p99 (ms)</th>
            <th>VIP Wait p95 (ms)</th>
            <th>Bulk Wait p95 (ms)</th>
          </tr>
        </thead>
        <tbody>
          {% for p in summary.phase_summaries %}
          <tr>
            <td><strong>{{ p.name }}</strong></td>
            <td>{{ "{:,}".format(p.sent_count) }}</td>
            <td>{{ p.avg_rps }}</td>
            <td>{{ p.avg_utilization_pct }}%</td>
            <td>{{ p.tx_wait_p50_ms | round(1) }}</td>
            <td>{{ p.tx_wait_p95_ms | round(1) }}</td>
            <td>{{ p.tx_wait_p99_ms | round(1) }}</td>
            <td>{{ p.vip_wait_p95_ms | round(1) }}</td>
            <td>{{ p.bulk_wait_p95_ms | round(1) }}</td>
          </tr>
          {% endfor %}
        </tbody>
      </table>
    </div>

    <h2>Backend Health Snapshot</h2>
    <div class="card">
      <table>
        <thead><tr><th>Metric</th><th>Value</th></tr></thead>
        <tbody>
          {% for k, v in summary.backend_health.items() %}
          <tr><td><code>{{ k }}</code></td><td>{{ v }}</td></tr>
          {% endfor %}
        </tbody>
      </table>
    </div>
  </div>
</body>
</html>
""")


def _write_markdown_report(
    run_dir: Path,
    meta: RunMetadata,
    summary: RunSummary,
) -> Path:
    lines = [
        f"# Load Test Report — `{meta.run_id}`",
        "",
        f"- **Backend:** `{meta.backend}` ({meta.backend_version or 'n/a'})",
        f"- **Profile:** `{meta.profile}` (seed={meta.seed}, load_scale={meta.load_scale})",
        f"- **Channels:** `{meta.channels_count}` (workers={meta.worker_concurrency}, tx_reserved={meta.tx_reserved_channels})",
        f"- **Gateway mean latency:** `{meta.gateway_mean_latency_ms:.0f} ms`",
        f"- **Elapsed:** `{summary.elapsed_sec:.1f} s`",
        "",
        "## Summary KPIs",
        "",
        "| Metric | Value |",
        "| :--- | ---: |",
        f"| Total Enqueued | {summary.total_enqueued:,} |",
        f"| Total Sent | {summary.total_sent:,} |",
        f"| Retried / Failed / Dead / Canceled | {summary.total_retried} / {summary.total_failed} / {summary.total_dead} / {summary.total_canceled} |",
        f"| Reclaimed / Redelivered (Crash Recovery) | {summary.reclaimed_leases} |",
        f"| Avg Throughput | {summary.avg_throughput_sms_per_sec:.2f} SMS/s |",
        f"| Busy Channel Utilization | {summary.channel_utilization_pct:.1f}% |",
        f"| OTP Queue Wait (p50 / p95 / p99) | {summary.tx_queue_wait.p50_ms:.0f} / {summary.tx_queue_wait.p95_ms:.0f} / {summary.tx_queue_wait.p99_ms:.0f} ms |",
        f"| VIP Queue Wait (p50 / p95 / p99) | {summary.vip_queue_wait.p50_ms:.0f} / {summary.vip_queue_wait.p95_ms:.0f} / {summary.vip_queue_wait.p99_ms:.0f} ms |",
        f"| Standard Bulk Queue Wait (p50 / p95) | {summary.bulk_queue_wait.p50_ms:.0f} / {summary.bulk_queue_wait.p95_ms:.0f} ms |",
        f"| VIP Guaranteed Channel SLA | {summary.vip_guaranteed_sla_pct:.1f}% |",
        f"| Bulk Jain's Fairness Index | {summary.bulk_jains_fairness_index:.4f} |",
        f"| Claim Latency (p50 / p95 / p99) | {summary.claim_query_latency.p50_ms:.2f} / {summary.claim_query_latency.p95_ms:.2f} / {summary.claim_query_latency.p99_ms:.2f} ms |",
        "",
        "## Phase Breakdown",
        "",
        "| Phase | Sent | Avg RPS | Util % | OTP p50 (ms) | OTP p95 (ms) | OTP p99 (ms) | VIP p95 (ms) | Bulk p95 (ms) |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for p in summary.phase_summaries:
        lines.append(
            f"| `{p.name}` | {p.sent_count:,} | {p.avg_rps:.2f} | {p.avg_utilization_pct:.1f}% "
            f"| {p.tx_wait_p50_ms:.1f} | {p.tx_wait_p95_ms:.1f} | {p.tx_wait_p99_ms:.1f} "
            f"| {p.vip_wait_p95_ms:.1f} | {p.bulk_wait_p95_ms:.1f} |"
        )

    lines.extend(
        [
            "",
            "## Charts",
            "",
            "![Channel Allocation](charts/01_channel_allocation.png)",
            "![OTP Isolation vs Bulk Depth](charts/02_otp_latency_vs_bulk_depth.png)",
            "![Per-Account Fairness](charts/03_per_account_fairness.png)",
            "![Latency Percentiles](charts/04_latency_distribution.png)",
            "![Backend Health](charts/05_backend_health.png)",
            "",
        ]
    )
    md_path = run_dir / "report.md"
    md_path.write_text("\n".join(lines), encoding="utf-8")
    return md_path


def build_single_run_report(run_dir: Path) -> Path:
    """Generate report.html, charts/*.png, and report.md from a single benchmark run."""
    meta, summary, ts_rows, acct_rows, msg_rows = _load_run(run_dir)
    _save_png_charts(run_dir / "charts", meta, summary, ts_rows, acct_rows, msg_rows)
    divs = _build_plotly_divs(meta, summary, ts_rows, acct_rows, msg_rows)

    html = SINGLE_HTML_TEMPLATE.render(meta=meta, summary=summary, divs=divs)
    html_path = run_dir / "report.html"
    html_path.write_text(html, encoding="utf-8")
    _write_markdown_report(run_dir, meta, summary)
    return html_path


def build_comparison_report(
    run_a: Path,
    run_b: Path,
    output_dir: Path,
    *,
    run_c: Path | None = None,
) -> Path:
    """Generate side-by-side HTML, PNG, and Markdown comparison report (2-way or 3-way)."""
    output_dir.mkdir(parents=True, exist_ok=True)
    charts_dir = output_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)

    run_paths = [run_a, run_b] + ([run_c] if run_c is not None else [])
    loaded = [_load_run(p) for p in run_paths]
    labels = [f"{m.backend} ({m.run_id})" for m, _, _, _, _ in loaded]
    n_runs = len(loaded)

    # 1. PNG comparative KPI latency chart
    fig, ax = plt.subplots(figsize=(10.0, 4.5))
    metrics = ["OTP p50", "OTP p95", "OTP p99", "VIP p95", "Bulk p95"]
    xs = list(range(len(metrics)))
    bar_w = 0.72 / n_runs
    for idx, (_, summ, _, _, _) in enumerate(loaded):
        vals = [
            summ.tx_queue_wait.p50_ms,
            summ.tx_queue_wait.p95_ms,
            summ.tx_queue_wait.p99_ms,
            summ.vip_queue_wait.p95_ms,
            summ.bulk_queue_wait.p95_ms,
        ]
        offset = (idx - (n_runs - 1) / 2.0) * bar_w
        ax.bar(
            [x + offset for x in xs],
            vals,
            width=bar_w,
            label=labels[idx],
            color=COMPARE_PALETTE[idx % len(COMPARE_PALETTE)],
        )
    ax.set_xticks(xs)
    ax.set_xticklabels(metrics)
    ax.set_ylabel("Queue Wait Time (ms)")
    ax.set_title("Side-by-Side Queue Wait Latency Comparison")
    ax.legend()
    ax.grid(True, alpha=0.25)
    fig.tight_layout()
    fig.savefig(charts_dir / "compare_latency.png", dpi=140)
    plt.close(fig)

    # 2. PNG comparative Fairness, VIP SLA & Utilization chart
    fig, ax = plt.subplots(figsize=(9.5, 4.3))
    qos_metrics = ["Jain's Fairness (%)", "VIP Guaranteed SLA (%)", "Busy Utilization (%)"]
    qxs = list(range(len(qos_metrics)))
    for idx, (_, summ, _, _, _) in enumerate(loaded):
        vals = [
            round(summ.bulk_jains_fairness_index * 100.0, 2),
            summ.vip_guaranteed_sla_pct,
            summ.channel_utilization_pct,
        ]
        offset = (idx - (n_runs - 1) / 2.0) * bar_w
        ax.bar(
            [x + offset for x in qxs],
            vals,
            width=bar_w,
            label=labels[idx],
            color=COMPARE_PALETTE[idx % len(COMPARE_PALETTE)],
        )
    ax.set_xticks(qxs)
    ax.set_xticklabels(qos_metrics)
    ax.set_ylim(0, 112)
    ax.set_ylabel("Score (%)")
    ax.set_title("Fairness, VIP SLA & Channel Utilization Comparison")
    ax.legend()
    ax.grid(True, alpha=0.25)
    fig.tight_layout()
    fig.savefig(charts_dir / "compare_fairness_sla.png", dpi=140)
    plt.close(fig)

    # Interactive Plotly comparisons
    pfig = go.Figure()
    for idx, (_, summ, _, _, _) in enumerate(loaded):
        vals = [
            summ.tx_queue_wait.p50_ms,
            summ.tx_queue_wait.p95_ms,
            summ.tx_queue_wait.p99_ms,
            summ.vip_queue_wait.p95_ms,
            summ.bulk_queue_wait.p95_ms,
        ]
        pfig.add_trace(
            go.Bar(
                name=labels[idx],
                x=metrics,
                y=vals,
                marker_color=COMPARE_PALETTE[idx % len(COMPARE_PALETTE)],
            )
        )
    pfig.update_layout(
        barmode="group",
        title="Queue Wait Latency Comparison (ms)",
        yaxis_title="Milliseconds",
        template="plotly_white",
        height=380,
    )
    lat_div = pfig.to_html(full_html=False, include_plotlyjs=False)

    qfig = go.Figure()
    for idx, (_, summ, _, _, _) in enumerate(loaded):
        qfig.add_trace(
            go.Bar(
                name=labels[idx],
                x=qos_metrics,
                y=[
                    round(summ.bulk_jains_fairness_index * 100.0, 2),
                    summ.vip_guaranteed_sla_pct,
                    summ.channel_utilization_pct,
                ],
                marker_color=COMPARE_PALETTE[idx % len(COMPARE_PALETTE)],
            )
        )
    qfig.update_layout(
        barmode="group",
        title="Fairness, VIP SLA & Channel Utilization (%)",
        yaxis_title="Percent (%)",
        yaxis={"range": [0, 110]},
        template="plotly_white",
        height=360,
    )
    qos_div = qfig.to_html(full_html=False, include_plotlyjs=False)

    tfig = go.Figure()
    for idx, (_, _, ts_rows, _, _) in enumerate(loaded):
        if ts_rows:
            tfig.add_trace(
                go.Scatter(
                    x=[r["elapsed_sec"] / 60.0 for r in ts_rows],
                    y=[r["sent_rps"] for r in ts_rows],
                    name=f"RPS — {labels[idx]}",
                    line={"color": COMPARE_PALETTE[idx % len(COMPARE_PALETTE)]},
                )
            )
    tfig.update_layout(
        title="Throughput Over Time (SMS/sec)",
        xaxis_title="Elapsed Time (min)",
        yaxis_title="SMS/sec",
        template="plotly_white",
        height=360,
    )
    rps_div = tfig.to_html(full_html=False, include_plotlyjs=False)

    rows: list[tuple[str, list[str]]] = [
        ("Backend", [m.backend for m, _, _, _, _ in loaded]),
        ("Profile", [m.profile for m, _, _, _, _ in loaded]),
        (
            "Channels / Gateway Delay",
            [f"{m.channels_count} / {m.gateway_mean_latency_ms:.0f}ms" for m, _, _, _, _ in loaded],
        ),
        ("Total Sent", [f"{s.total_sent:,}" for _, s, _, _, _ in loaded]),
        ("Total Canceled", [f"{s.total_canceled:,}" for _, s, _, _, _ in loaded]),
        (
            "Avg Throughput (SMS/s)",
            [f"{s.avg_throughput_sms_per_sec:.2f}" for _, s, _, _, _ in loaded],
        ),
        (
            "Busy Utilization (%)",
            [f"{s.channel_utilization_pct:.1f}%" for _, s, _, _, _ in loaded],
        ),
        ("OTP Wait p50 (ms)", [f"{s.tx_queue_wait.p50_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("OTP Wait p95 (ms)", [f"{s.tx_queue_wait.p95_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("OTP Wait p99 (ms)", [f"{s.tx_queue_wait.p99_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("VIP Wait p95 (ms)", [f"{s.vip_queue_wait.p95_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("Bulk Wait p95 (ms)", [f"{s.bulk_queue_wait.p95_ms:.1f}" for _, s, _, _, _ in loaded]),
        (
            "VIP Guaranteed SLA (%)",
            [f"{s.vip_guaranteed_sla_pct:.1f}%" for _, s, _, _, _ in loaded],
        ),
        (
            "Bulk Jain's Fairness",
            [f"{s.bulk_jains_fairness_index:.4f}" for _, s, _, _, _ in loaded],
        ),
        (
            "Claim Latency p95 (ms)",
            [f"{s.claim_query_latency.p95_ms:.2f}" for _, s, _, _, _ in loaded],
        ),
        ("Recovered Leases / Crashes", [str(s.reclaimed_leases) for _, s, _, _, _ in loaded]),
    ]

    title_backends = " vs ".join(f"`{m.backend}`" for m, _, _, _, _ in loaded)
    header_cols = " | ".join(labels)
    sep_cols = " | ".join(["---:"] * n_runs)
    md_lines = [
        f"# Backend Comparison: {title_backends}",
        "",
        f"| Metric | {header_cols} |",
        f"| :--- | {sep_cols} |",
    ]
    for metric, vals in rows:
        md_lines.append(f"| {metric} | {' | '.join(vals)} |")
    md_lines.extend(
        [
            "",
            "![Latency Comparison](charts/compare_latency.png)",
            "![Fairness & SLA Comparison](charts/compare_fairness_sla.png)",
            "",
        ]
    )
    (output_dir / "comparison.md").write_text("\n".join(md_lines), encoding="utf-8")

    html_tpl = Template("""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8"><title>Backend Comparison Report</title>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background:#f8fafc; color:#0f172a; margin:0; padding:28px; }
    .container { max-width:1180px; margin:0 auto; }
    .card { background:#fff; border:1px solid #e2e8f0; border-radius:10px; padding:18px; margin-bottom:20px; }
    table { width:100%; border-collapse:collapse; }
    th, td { padding:10px 12px; border-bottom:1px solid #e2e8f0; text-align:right; }
    th:first-child, td:first-child { text-align:left; }
    th { background:#f1f5f9; }
  </style>
</head>
<body>
  <div class="container">
    <h1>Queue Benchmark Comparison</h1>
    <div class="card">
      <table>
        <thead><tr><th>Metric</th>{% for lbl in labels %}<th>{{ lbl }}</th>{% endfor %}</tr></thead>
        <tbody>
          {% for metric, vals in rows %}
          <tr><td><strong>{{ metric }}</strong></td>{% for v in vals %}<td>{{ v }}</td>{% endfor %}</tr>
          {% endfor %}
        </tbody>
      </table>
    </div>
    <div class="card">{{ lat_div | safe }}</div>
    <div class="card">{{ qos_div | safe }}</div>
    <div class="card">{{ rps_div | safe }}</div>
  </div>
</body>
</html>
""")
    html_path = output_dir / "comparison.html"
    html_path.write_text(
        html_tpl.render(
            labels=labels,
            rows=rows,
            lat_div=lat_div,
            qos_div=qos_div,
            rps_div=rps_div,
        ),
        encoding="utf-8",
    )
    return html_path
