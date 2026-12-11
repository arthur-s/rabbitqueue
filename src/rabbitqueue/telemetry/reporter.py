"""Visual report generator producing standalone Russian HTML, PNG charts, and Markdown summaries.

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

# Consistent clean color palette (identical to pgqueue)
COLORS = {
    "tx": "#10b981",       # Emerald
    "vip": "#f59e0b",      # Amber / Gold
    "std": "#3b82f6",      # Blue
    "idle": "#e5e7eb",     # Light gray
    "danger": "#ef4444",   # Red
    "purple": "#8b5cf6",   # Violet
    "slate": "#64748b",    # Slate
    "teal": "#14b8a6",     # Teal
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

PHASE_LABELS_RU: dict[str, str] = {
    "baseline": "P1: Базовая нагрузка (baseline)",
    "noisy_neighbor_storm": "P2: Шторм шумного соседа (bulk vs OTP)",
    "vip_reservation": "P3: VIP-резервы и эластичность",
    "chaos_and_failures": "P4: Сбои, ретраи и отмена кампании",
    "soak_and_drain": "P5: Смешанная нагрузка и дожим очереди",
}

HEALTH_LABELS_RU: dict[str, tuple[str, str]] = {
    # RabbitMQ Management API health metrics
    "topology": (
        "Топология очередей RabbitMQ",
        "Режим маршрутизации: tiered (3 приоритетные очереди) или per-tenant (очереди на аккаунт + WFQ).",
    ),
    "final_messages_ready": (
        "Сообщений в очередях в конце теста (ready)",
        "Количество готовых к выдаче SMS в рабочих очередях RabbitMQ после дожима (норма: 0).",
    ),
    "max_messages_ready": (
        "Пик глубины очередей в брокере (max ready)",
        "Максимальное число сообщений, одновременно ожидавших в очередях RabbitMQ под нагрузкой.",
    ),
    "final_messages_unacked": (
        "Неподтверждённых сообщений в конце теста (unacked)",
        "Число SMS в статусе in-flight на момент завершения прогона (норма: 0).",
    ),
    "max_messages_unacked": (
        "Пик неподтверждённых сообщений (max unacked)",
        "Максимум одновременно обрабатываемых SMS в брокере; не должен превышать лимит каналов N.",
    ),
    "final_memory_mb": (
        "Память брокера RabbitMQ в конце теста (МБ)",
        "Фактический объём RAM (mem_used), занимаемый узлом RabbitMQ на момент завершения теста.",
    ),
    "max_memory_mb": (
        "Пиковая память брокера RabbitMQ (МБ)",
        "Максимум потребления RAM узлом RabbitMQ за весь прогон (контроль буферов и утечек).",
    ),
    "queues_count": (
        "Число очередей в vhost (в конце)",
        "Количество объявленных очередей sms.* (~15 в tiered против ~41 в per-tenant на 17 аккаунтов).",
    ),
    "max_queues_count": (
        "Пиковое число очередей в vhost",
        "Максимальное число одновременно объявленных очередей в RabbitMQ за тест.",
    ),
    "connections_count": (
        "Активных AMQP-соединений (в конце)",
        "Количество открытых TCP/AMQP-подключений клиентов к брокеру на момент завершения прогона.",
    ),
    "channels_count": (
        "Активных AMQP-каналов (в конце)",
        "Количество мультиплексированных AMQP-каналов (воркеры, публикаторы, слушатели событий).",
    ),
    # PostgreSQL health metrics (для совместимости при открытии прогонов pgqueue)
    "final_live_tuples": (
        "Живых строк в таблице sms_messages (в конце)",
        "Общее число актуальных записей в таблице на момент завершения теста.",
    ),
    "final_dead_tuples": (
        "Мёртвых кортежей в конце теста (dead tuples)",
        "Остаток устаревших версий строк после UPDATE. Должен регулярно очищаться autovacuum.",
    ),
    "max_dead_tuples": (
        "Пик мёртвых кортежей за тест",
        "Максимум dead tuples до срабатывания autovacuum. Не должен расти бесконечно.",
    ),
    "final_table_size_mb": (
        "Размер таблицы sms_messages (МБ)",
        "Фактический объём таблицы на диске в конце теста.",
    ),
    "max_table_size_mb": (
        "Максимальный размер таблицы (МБ)",
        "Пиковый объём таблицы за весь прогон (контроль bloat).",
    ),
    "final_index_size_mb": (
        "Размер индексов sms_messages (МБ)",
        "Суммарный размер индексов; частичный индекс queued остаётся минимальным.",
    ),
    "max_index_size_mb": (
        "Максимальный размер индексов (МБ)",
        "Пиковый размер индексов за тест.",
    ),
    "autovacuum_runs": (
        "Число запусков autovacuum",
        "Сколько раз PostgreSQL автоматически очищал мёртвые кортежи во время теста.",
    ),
    "active_connections": (
        "Подключений к БД (в конце)",
        "Количество соединений к БД в пуле на момент завершения прогона.",
    ),
}


def _phase_label(name: str) -> str:
    return PHASE_LABELS_RU.get(name, name)


def _health_rows(
    health: dict[str, float | int | str],
) -> list[tuple[str, str, float | int | str, str]]:
    """Convert raw backend_health dict into (key, russian_label, value, hint) rows."""
    result: list[tuple[str, str, float | int | str, str]] = []
    for k, v in health.items():
        label, hint = HEALTH_LABELS_RU.get(k, (k, "Техническая метрика движка очереди."))
        result.append((k, label, v, hint))
    return result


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
    _ymin, ymax = ax.get_ylim()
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
            fontsize=8.5,
            fontweight="bold",
            color="#334155",
            bbox={
                "boxstyle": "round,pad=0.22",
                "facecolor": "#f1f5f9",
                "edgecolor": "#cbd5e1",
                "alpha": 0.92,
            },
        )


def _add_plotly_phases(fig: go.Figure, phases: list[PhaseMeta]) -> None:
    short_names = {
        "baseline": "База",
        "noisy_neighbor_storm": "Шторм",
        "vip_reservation": "VIP",
        "chaos_and_failures": "Хаос",
        "soak_and_drain": "Дожим",
    }
    for p in phases:
        if p.start_sec > 0:
            fig.add_vline(
                x=round(p.start_sec / 60.0, 2),
                line_dash="dash",
                line_color="rgba(148,163,184,0.65)",
                annotation_text=f"P{p.index}: {short_names.get(p.name, p.name)}",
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
    """Generate 5 high-DPI Russian PNG charts for GitHub Markdown reports."""
    charts_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"figure.dpi": 140, "axes.grid": True, "grid.alpha": 0.25})
    saved: list[str] = []

    t_min = [r["elapsed_sec"] / 60.0 for r in ts_rows]
    is_rmq = meta.backend.lower().startswith("rabbitmq")

    # График 1: Распределение каналов во времени
    fig, ax = plt.subplots(figsize=(11, 4.6))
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
            labels=["Транзакционные (OTP)", "VIP-клиенты", "Обычные рассылки (Bulk)"],
            colors=[COLORS["tx"], COLORS["vip"], COLORS["std"]],
            alpha=0.86,
        )
        ax.axhline(
            meta.channels_count,
            color="#334155",
            linestyle=":",
            linewidth=1.3,
            label=f"Лимит пула ({meta.channels_count} кан.)",
        )
        ax.set_ylim(0, meta.channels_count * 1.18)
        _add_mpl_phases(ax, meta.phases)
    ax.set_title(
        f"1. Распределение активных каналов во времени ({meta.backend} / {meta.profile})",
        pad=26,
    )
    ax.set_xlabel("Время с начала теста (минуты)")
    ax.set_ylabel("Занятые каналы")
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=4, frameon=False, fontsize=8.5)
    fig.tight_layout()
    p1 = charts_dir / "01_channel_allocation.png"
    fig.savefig(p1)
    plt.close(fig)
    saved.append(p1.name)

    # График 2: Изоляция OTP от bulk-шторма
    fig, ax1 = plt.subplots(figsize=(11, 4.6))
    if ts_rows:
        bulk_q = [r["bulk_queue_depth"] for r in ts_rows]
        ax1.fill_between(t_min, bulk_q, color=COLORS["std"], alpha=0.22, label="Очередь Bulk (SMS)")
        ax1.set_ylabel("Глубина очереди Bulk (SMS)", color=COLORS["std"])
        ax1.set_xlabel("Время с начала теста (минуты)")
        ax1.set_ylim(0, max(10, max(bulk_q) * 1.22))
        _add_mpl_phases(ax1, meta.phases)

        ax2 = ax1.twinx()
        ax2.grid(False)
        otp_x, otp_p50, otp_p95 = _bin_otp_latencies(msg_rows, meta.duration_sec)
        if otp_x:
            ax2.plot(
                otp_x, otp_p50, color=COLORS["tx"], linewidth=2.1, label="Ожидание OTP p50 (мс)"
            )
            ax2.plot(
                otp_x,
                otp_p95,
                color=COLORS["danger"],
                linewidth=1.8,
                linestyle="-.",
                label="Ожидание OTP p95 (мс)",
            )
        ax2.set_ylabel("Ожидание OTP в очереди (мс)", color=COLORS["danger"])
        lines1, labels1 = ax1.get_legend_handles_labels()
        lines2, labels2 = ax2.get_legend_handles_labels()
        ax1.legend(
            lines1 + lines2,
            labels1 + labels2,
            loc="lower center",
            bbox_to_anchor=(0.5, 1.01),
            ncol=3,
            frameon=False,
            fontsize=8.5,
        )
    ax1.set_title("2. Изоляция «шумного соседа»: ожидание OTP против глубины очереди Bulk", pad=26)
    fig.tight_layout()
    p2 = charts_dir / "02_otp_latency_vs_bulk_depth.png"
    fig.savefig(p2)
    plt.close(fig)
    saved.append(p2.name)

    # График 3: Каналы по отдельным аккаунтам
    fig, ax = plt.subplots(figsize=(11, 4.7))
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
    max_in_flight = 4
    for r in acct_rows:
        name = r["account_name"]
        if name in focus_accounts:
            xs, ys = by_acct.setdefault(name, ([], []))
            xs.append(r["elapsed_sec"] / 60.0)
            ys.append(r["in_flight"])
            max_in_flight = max(max_in_flight, r["in_flight"])
    for idx, name in enumerate(focus_accounts):
        if name in by_acct:
            xs, ys = by_acct[name]
            lw = 2.5 if name.startswith("vip_") else 1.5
            ax.plot(
                xs,
                ys,
                label=name,
                color=ACCOUNT_PALETTE[idx % len(ACCOUNT_PALETTE)],
                linewidth=lw,
                alpha=0.92,
            )
    if by_acct:
        ax.set_ylim(0, max(meta.channels_count + 1.2, max_in_flight + 1.2))
        _add_mpl_phases(ax, meta.phases)
    ax.set_title(
        "3. Каналы по аккаунтам: гарантии VIP (3 и 2 кан.) и честный раздел обычных",
        pad=28,
    )
    ax.set_xlabel("Время с начала теста (минуты)")
    ax.set_ylabel("Активных каналов у аккаунта")
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=7, fontsize=7.8, frameon=False)
    fig.tight_layout()
    p3 = charts_dir / "03_per_account_fairness.png"
    fig.savefig(p3)
    plt.close(fig)
    saved.append(p3.name)

    # График 4: Сравнение перцентилей ожидания
    fig, ax = plt.subplots(figsize=(9, 4.3))
    categories = ["Транзакционные (OTP)", "VIP-рассылки", "Обычные рассылки (Bulk)"]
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
    ax.bar(
        [x - width for x in x_pos], p50_vals, width=width, label="p50 (медиана)", color=COLORS["tx"]
    )
    ax.bar(x_pos, p95_vals, width=width, label="p95", color=COLORS["vip"])
    ax.bar([x + width for x in x_pos], p99_vals, width=width, label="p99", color=COLORS["danger"])
    ax.set_xticks(x_pos)
    ax.set_xticklabels(categories)
    ax.set_ylabel("Время ожидания в очереди (мс)")
    ax.set_title("4. Перцентили ожидания в очереди по классам трафика", pad=26)
    ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=3, frameon=False, fontsize=8.5)
    fig.tight_layout()
    p4 = charts_dir / "04_latency_distribution.png"
    fig.savefig(p4)
    plt.close(fig)
    saved.append(p4.name)

    # График 5: Здоровье движка (RabbitMQ RAM/claim или PostgreSQL dead tuples/claim)
    fig, ax1 = plt.subplots(figsize=(11, 4.6))
    if ts_rows:
        claim_p95 = [r["claim_p95_ms"] for r in ts_rows]
        claim_label = "AMQP claim p95 (мс)" if is_rmq else "SQL claim_next_sms p95 (мс)"
        ax1.plot(t_min, claim_p95, color=COLORS["purple"], linewidth=2.0, label=claim_label)
        ax1.set_xlabel("Время с начала теста (минуты)")
        ax1.set_ylabel(
            "Задержка claim p95 (мс)" if is_rmq else "Задержка SQL claim p95 (мс)",
            color=COLORS["purple"],
        )
        ax1.set_ylim(0, max(5.0, max(claim_p95) * 1.25))
        _add_mpl_phases(ax1, meta.phases)

        ax2 = ax1.twinx()
        ax2.grid(False)
        if is_rmq:
            mem_mb = [r["rmq_memory_mb"] for r in ts_rows]
            ax2.fill_between(
                t_min, mem_mb, color=COLORS["teal"], alpha=0.22, label="Память RabbitMQ (МБ)"
            )
            ax2.set_ylabel("Память брокера RabbitMQ (МБ)", color=COLORS["teal"])
        else:
            dead_tup = [r["pg_dead_tuples"] for r in ts_rows]
            ax2.fill_between(
                t_min,
                dead_tup,
                color=COLORS["slate"],
                alpha=0.22,
                label="Мёртвые кортежи (dead tuples)",
            )
            ax2.set_ylabel("Мёртвые кортежи PostgreSQL", color=COLORS["slate"])

        l1, lb1 = ax1.get_legend_handles_labels()
        l2, lb2 = ax2.get_legend_handles_labels()
        ax1.legend(
            l1 + l2,
            lb1 + lb2,
            loc="lower center",
            bbox_to_anchor=(0.5, 1.01),
            ncol=2,
            frameon=False,
            fontsize=8.5,
        )
    ax1.set_title(
        f"5. Здоровье RabbitMQ во времени ({meta.backend}): скорость claim и память брокера"
        if is_rmq
        else "5. Здоровье PostgreSQL во времени: скорость планировщика и работа autovacuum",
        pad=26,
    )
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
    """Build interactive Russian Plotly HTML chart fragments embedded in report.html."""
    t_min = [round(r["elapsed_sec"] / 60.0, 2) for r in ts_rows]
    is_rmq = meta.backend.lower().startswith("rabbitmq")
    divs: dict[str, str] = {}

    # 1. Распределение каналов
    fig1 = go.Figure()
    if ts_rows:
        fig1.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["tx_channels_used"] for r in ts_rows],
                mode="lines",
                stackgroup="one",
                name="Транзакционные (OTP)",
                line={"color": COLORS["tx"]},
            )
        )
        fig1.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["vip_channels_used"] for r in ts_rows],
                mode="lines",
                stackgroup="one",
                name="VIP-клиенты",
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
                name="Обычные рассылки (Bulk)",
                line={"color": COLORS["std"]},
            )
        )
        _add_plotly_phases(fig1, meta.phases)
    fig1.update_layout(
        title="1. Распределение активных каналов во времени",
        xaxis_title="Время теста (мин)",
        yaxis_title="Каналы",
        template="plotly_white",
        height=380,
        margin={"t": 55, "b": 45, "l": 50, "r": 25},
        legend={"orientation": "h", "y": 1.12, "x": 0},
    )
    divs["channels"] = fig1.to_html(full_html=False, include_plotlyjs=False)

    # 2. Изоляция OTP
    fig2 = make_subplots(specs=[[{"secondary_y": True}]])
    if ts_rows:
        fig2.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["bulk_queue_depth"] for r in ts_rows],
                fill="tozeroy",
                name="Глубина очереди Bulk (SMS)",
                line={"color": COLORS["std"]},
            ),
            secondary_y=False,
        )
        otp_x, otp_p50, otp_p95 = _bin_otp_latencies(msg_rows, meta.duration_sec)
        fig2.add_trace(
            go.Scatter(
                x=otp_x,
                y=otp_p50,
                name="Ожидание OTP p50 (мс)",
                line={"color": COLORS["tx"], "width": 2.2},
            ),
            secondary_y=True,
        )
        fig2.add_trace(
            go.Scatter(
                x=otp_x,
                y=otp_p95,
                name="Ожидание OTP p95 (мс)",
                line={"color": COLORS["danger"], "width": 2.0, "dash": "dashdot"},
            ),
            secondary_y=True,
        )
        _add_plotly_phases(fig2, meta.phases)
    fig2.update_layout(
        title="2. Ожидание транзакционных OTP против глубины очереди Bulk",
        xaxis_title="Время теста (мин)",
        template="plotly_white",
        height=380,
        margin={"t": 55, "b": 45, "l": 55, "r": 55},
        legend={"orientation": "h", "y": 1.12, "x": 0},
    )
    fig2.update_yaxes(title_text="Очередь Bulk (SMS)", secondary_y=False)
    fig2.update_yaxes(title_text="Ожидание OTP (мс)", secondary_y=True)
    divs["otp_isolation"] = fig2.to_html(full_html=False, include_plotlyjs=False)

    # 3. Каналы по аккаунтам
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
        title="3. Активные каналы по аккаунтам (гарантии VIP и справедливость обычных)",
        xaxis_title="Время теста (мин)",
        yaxis_title="Каналы в работе",
        template="plotly_white",
        height=380,
        margin={"t": 55, "b": 45, "l": 50, "r": 25},
        legend={"orientation": "h", "y": 1.12, "x": 0},
    )
    divs["fairness"] = fig3.to_html(full_html=False, include_plotlyjs=False)

    # 4. Столбцы перцентилей ожидания
    fig4 = go.Figure()
    cats = ["Транзакционные (OTP)", "VIP-рассылки", "Обычные рассылки (Bulk)"]
    fig4.add_trace(
        go.Bar(
            name="p50 (медиана)",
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
        title="4. Перцентили ожидания в очереди по классам трафика",
        yaxis_title="Время ожидания (мс)",
        template="plotly_white",
        height=360,
        margin={"t": 55, "b": 45, "l": 50, "r": 25},
        legend={"orientation": "h", "y": 1.12, "x": 0},
    )
    divs["latency_bars"] = fig4.to_html(full_html=False, include_plotlyjs=False)

    # 5. Здоровье движка (RabbitMQ или PostgreSQL)
    fig5 = make_subplots(specs=[[{"secondary_y": True}]])
    if ts_rows:
        fig5.add_trace(
            go.Scatter(
                x=t_min,
                y=[r["claim_p95_ms"] for r in ts_rows],
                name="AMQP claim p95 (мс)" if is_rmq else "SQL claim_next_sms p95 (мс)",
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
                    name="Память RabbitMQ (МБ)",
                    line={"color": COLORS["teal"]},
                ),
                secondary_y=True,
            )
            fig5.add_trace(
                go.Scatter(
                    x=t_min,
                    y=[r["rmq_messages_unacked"] for r in ts_rows],
                    name="Unacked SMS",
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
                    name="Мёртвые кортежи (dead tuples)",
                    line={"color": COLORS["slate"]},
                ),
                secondary_y=True,
            )
        _add_plotly_phases(fig5, meta.phases)
    fig5.update_layout(
        title=(
            f"5. Здоровье RabbitMQ ({meta.backend}): задержка claim, unacked и память брокера"
            if is_rmq
            else "5. Здоровье PostgreSQL: задержка SQL-планировщика и мёртвые кортежи"
        ),
        xaxis_title="Время теста (мин)",
        template="plotly_white",
        height=360,
        margin={"t": 55, "b": 45, "l": 55, "r": 55},
        legend={"orientation": "h", "y": 1.12, "x": 0},
    )
    fig5.update_yaxes(
        title_text="Claim p95 (мс) / Unacked" if is_rmq else "Claim SQL p95 (мс)",
        secondary_y=False,
    )
    fig5.update_yaxes(
        title_text="Память RabbitMQ (МБ)" if is_rmq else "Dead Tuples",
        secondary_y=True,
    )
    divs["health"] = fig5.to_html(full_html=False, include_plotlyjs=False)

    return divs


SINGLE_HTML_TEMPLATE = Template("""<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Отчёт нагрузочного теста — {{ meta.run_id }}</title>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
  <style>
    :root { --bg:#f8fafc; --card:#ffffff; --text:#0f172a; --muted:#64748b; --border:#e2e8f0; --accent:#2563eb; --ok:#059669; }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); line-height: 1.5; }
    .container { max-width: 1240px; margin: 0 auto; padding: 28px 20px 60px; }
    header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; border-bottom: 2px solid var(--border); padding-bottom: 16px; margin-bottom: 24px; }
    h1 { margin: 0; font-size: 1.7rem; }
    .badge { display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 0.8rem; font-weight: 600; background: #dbeafe; color: #1d4ed8; margin-left: 8px; }
    .meta-line { color: var(--muted); font-size: 0.9rem; margin-top: 6px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 14px; margin-bottom: 24px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px; box-shadow: 0 1px 2px rgba(15,23,42,0.04); }
    .kpi-label { font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.03em; color: var(--muted); font-weight: 600; }
    .kpi-value { font-size: 1.5rem; font-weight: 700; margin-top: 4px; color: var(--text); }
    .kpi-sub { font-size: 0.82rem; color: var(--muted); margin-top: 4px; }
    .kpi-hint { font-size: 0.78rem; color: #0f766e; background: #f0fdfa; border-left: 3px solid #14b8a6; padding: 5px 8px; margin-top: 8px; border-radius: 4px; }
    .chart-card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; margin-bottom: 20px; box-shadow: 0 1px 2px rgba(15,23,42,0.04); }
    .chart-note { font-size: 0.86rem; color: #334155; background: #f8fafc; border-left: 3px solid #3b82f6; padding: 8px 12px; margin-top: 6px; border-radius: 4px; }
    table { width: 100%; border-collapse: collapse; font-size: 0.88rem; }
    th, td { padding: 10px 12px; border-bottom: 1px solid var(--border); text-align: right; }
    th:first-child, td:first-child { text-align: left; }
    th { background: #f1f5f9; font-weight: 600; color: #334155; }
    .hint-cell { text-align: left !important; color: var(--muted); font-size: 0.82rem; }
    h2 { font-size: 1.25rem; margin: 28px 0 12px; }
    .guide-box { background: #eff6ff; border: 1px solid #bfdbfe; border-radius: 10px; padding: 14px 18px; margin-bottom: 22px; font-size: 0.9rem; color: #1e3a8a; }
    .guide-box ul { margin: 8px 0 0 18px; padding: 0; }
    .guide-box li { margin-bottom: 4px; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>Отчёт нагрузочного тестирования очереди SMS <span class="badge">{{ meta.backend | upper }}</span><span class="badge">{{ meta.profile }}</span></h1>
        <div class="meta-line">
          ID прогона: <code>{{ meta.run_id }}</code> &middot;
          Каналов: <strong>{{ meta.channels_count }}</strong> (резерв OTP: {{ meta.tx_reserved_channels }}) &middot;
          Задержка SMS-шлюза: <strong>{{ meta.gateway_mean_latency_ms | round(0) | int }} мс</strong> &middot;
          Длительность: <strong>{{ summary.elapsed_sec | round(1) }} с</strong> &middot;
          Движок: {{ meta.backend_version or "n/a" }}
        </div>
      </div>
    </header>

    <div class="guide-box">
      <strong>На что смотреть в отчёте (4 главных критерия качества очереди):</strong>
      <ul>
        <li><strong>Изоляция OTP (p50 / p95):</strong> единичные SMS должны ждать доли секунды (~200–600 мс), даже когда в очереди лежат сотни/тысячи bulk SMS.</li>
        <li><strong>Гарантии VIP (VIP SLA %):</strong> должно быть близко к <strong>100%</strong> — VIP-клиенты получают свои 2–3 канала сразу под нагрузкой.</li>
        <li><strong>Справедливость (Jain's Fairness Index):</strong> от 0 до 1.0 (чем ближе к <strong>1.0</strong>, тем честнее обычные клиенты делят общие каналы без блокировок).</li>
        {% if is_rmq %}
        <li><strong>Баланс и здоровье брокера:</strong> <code>Отправлено + Ошибки + DLQ + Отменено == Поставлено</code> (0 потерь), <code>Claim p95 &lt; 10–15 мс</code>, стабильная память RabbitMQ (<code>RAM</code>) и 0 сообщений в <code>ready / unacked</code> после дожима.</li>
        {% else %}
        <li><strong>Баланс и здоровье БД:</strong> <code>Отправлено + Ошибки + DLQ + Отменено == Поставлено</code> (0 потерь), <code>Claim p95 &lt; 10–15 мс</code>, пила <code>dead tuples</code> регулярно сбрасывается <code>autovacuum</code>.</li>
        {% endif %}
      </ul>
    </div>

    <div class="grid">
      <div class="card">
        <div class="kpi-label">Доставлено / Поставлено в очередь</div>
        <div class="kpi-value">{{ "{:,}".format(summary.total_sent) }} / {{ "{:,}".format(summary.total_enqueued) }}</div>
        <div class="kpi-sub">отменено: {{ summary.total_canceled }}, ошибок: {{ summary.total_failed }}, DLQ: {{ summary.total_dead }}, остаток: {{ summary.total_remaining }}</div>
        <div class="kpi-hint">Норма: остаток = 0, сумма статусов равна числу поставленных SMS.</div>
      </div>
      <div class="card">
        <div class="kpi-label">Ожидание OTP в очереди (p50 / p95)</div>
        <div class="kpi-value">{{ summary.tx_queue_wait.p50_ms | round(0) | int }} / {{ summary.tx_queue_wait.p95_ms | round(0) | int }} мс</div>
        <div class="kpi-sub">p99: {{ summary.tx_queue_wait.p99_ms | round(0) | int }} мс &middot; всего OTP: {{ summary.tx_queue_wait.count }}</div>
        <div class="kpi-hint">Главный показатель: OTP не ждут массовые рассылки (p99 растёт только из-за ретраев 503).</div>
      </div>
      <div class="card">
        <div class="kpi-label">Выполнение VIP-гарантий (SLA)</div>
        <div class="kpi-value">{{ summary.vip_guaranteed_sla_pct }}%</div>
        <div class="kpi-sub">Ожидание VIP p95: {{ summary.vip_queue_wait.p95_ms | round(0) | int }} мс (против {{ summary.bulk_queue_wait.p95_ms | round(0) | int }} мс у Bulk)</div>
        <div class="kpi-hint">Цель: &gt;95%. Показывает долю времени, когда активный VIP держал все гарантированные каналы.</div>
      </div>
      <div class="card">
        <div class="kpi-label">Индекс справедливости (Jain)</div>
        <div class="kpi-value">{{ summary.bulk_jains_fairness_index }}</div>
        <div class="kpi-sub">Шкала: 1/N (монополия) … 1.000 (идеально честно)</div>
        <div class="kpi-hint">В обычной FIFO-очереди (tiered) падает до ~0.35–0.55; в честной очереди держится &gt;0.85–0.98.</div>
      </div>
      <div class="card">
        <div class="kpi-label">Скорость и утилизация каналов</div>
        <div class="kpi-value">{{ summary.avg_throughput_sms_per_sec }} SMS/с</div>
        <div class="kpi-sub">Загрузка каналов: {{ summary.channel_utilization_pct }}% &middot; {{ "AMQP" if is_rmq else "SQL" }} Claim p95: {{ summary.claim_query_latency.p95_ms }} мс</div>
        <div class="kpi-hint">Утилизация ~90–100% под нагрузкой доказывает отсутствие простоя (work-conserving).</div>
      </div>
      <div class="card">
        <div class="kpi-label">Надёжность и восстановление</div>
        <div class="kpi-value">{{ summary.reclaimed_leases }} возврат(ов)</div>
        <div class="kpi-sub">Ретраев: {{ summary.total_retried }} &middot; Имитаций падений: {{ summary.simulated_crashes }}</div>
        <div class="kpi-hint">{% if is_rmq %}Число возвратов (AMQP requeue / watchdog) должно совпадать с числом падений воркеров.{% else %}Число возвращённых lease должно совпадать с числом падений воркеров.{% endif %}</div>
      </div>
    </div>

    <div class="chart-card">
      {{ divs.channels | safe }}
      <div class="chart-note"><strong>Как читать:</strong> вся высота равна {{ meta.channels_count }} каналам. Зелёный (OTP) всегда пробивается поверх рассылок; жёлтый (VIP) мгновенно забирает гарантированные слоты в фазе P3 и отдаёт их обратно при простое.</div>
    </div>

    <div class="chart-card">
      {{ divs.otp_isolation | safe }}
      <div class="chart-note"><strong>Как читать:</strong> синяя область — накопленная очередь массовых рассылок; зелёная линия (OTP p50) должна оставаться почти плоской у самого низа. Резкие красные пики p95 в P4/P5 — это нормальный эффект 5-секундного backoff после искусственных ошибок 503.</div>
    </div>

    <div class="chart-card">
      {{ divs.fairness | safe }}
      <div class="chart-note"><strong>Как читать:</strong> {% if meta.topology == "tiered" %}в классическом режиме <code>tiered</code> клиенты внутри <code>sms.bulk</code> (и <code>sms.vip</code>) идут последовательно по FIFO — «шумный сосед» <code>std_bulk_a</code> занимает все bulk-каналы до конца своей волны, блокируя <code>std_bulk_b</code> и <code>std_bulk_c</code>.{% else %}в фазе P3 линии <code>vip_gold_1</code> (3 канала) и <code>vip_silver_2</code> (2 канала) выходят на ровные полки, а обычные клиенты <code>std_bulk_a..e</code> продолжают идти параллельно по 1 каналу (никто не заморожен).{% endif %}</div>
    </div>

    <div class="chart-card">
      {{ divs.latency_bars | safe }}
      <div class="chart-note"><strong>Как читать:</strong> сравните высоту столбцов слева направо: <strong>OTP &ll; VIP &lt; Обычный Bulk</strong>. Это прямое доказательство работы приоритетов и квот.</div>
    </div>

    <div class="chart-card">
      {{ divs.health | safe }}
      {% if is_rmq %}
      <div class="chart-note"><strong>Как читать:</strong> фиолетовая линия (задержка AMQP <code>claim</code> p95) должна оставаться стабильной без деградации; бирюзовая область показывает потребление RAM узлом RabbitMQ (без неконтролируемого роста), а пунктир <code>Unacked SMS</code> отражает число активных каналов (&le; {{ meta.channels_count }}).</div>
      {% else %}
      <div class="chart-note"><strong>Как читать:</strong> фиолетовая линия (время SQL-функции <code>claim_next_sms</code>) должна оставаться ровной без роста; серая «пила» мёртвых кортежей должна периодически падать почти к нулю (срабатывание <code>autovacuum</code>).</div>
      {% endif %}
    </div>

    <h2>Разбор по фазам сценария</h2>
    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Фаза сценария</th>
            <th>Отправлено SMS</th>
            <th>Средний RPS</th>
            <th>Загрузка каналов</th>
            <th>OTP p50 (мс)</th>
            <th>OTP p95 (мс)</th>
            <th>OTP p99 (мс)</th>
            <th>VIP p95 (мс)</th>
            <th>Bulk p95 (мс)</th>
          </tr>
        </thead>
        <tbody>
          {% for p in phase_rows %}
          <tr>
            <td><strong>{{ p.label }}</strong></td>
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
      <div class="chart-note"><strong>Главное сравнение в таблице:</strong> сопоставьте столбцы <code>OTP p50 / p95</code> и <code>Bulk p95</code> в фазах <strong>P2</strong> и <strong>P3</strong> (при загрузке 100%). В хорошей очереди OTP остаётся в сотнях миллисекунд, пока Bulk ждёт десятки секунд.</div>
    </div>

    <h2>Состояние движка (Backend Health)</h2>
    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Параметр</th>
            <th>Ключ</th>
            <th>Значение</th>
            <th class="hint-cell">Что означает</th>
          </tr>
        </thead>
        <tbody>
          {% for key, label, val, hint in health_rows %}
          <tr>
            <td><strong>{{ label }}</strong></td>
            <td><code>{{ key }}</code></td>
            <td><strong>{{ val }}</strong></td>
            <td class="hint-cell">{{ hint }}</td>
          </tr>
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
    is_rmq = meta.backend.lower().startswith("rabbitmq")
    claim_metric_label = (
        "Задержка AMQP `claim` (p50 / p95 / p99)"
        if is_rmq
        else "Задержка SQL `claim_next_sms` (p50 / p95 / p99)"
    )
    health_chart_alt = "Здоровье RabbitMQ" if is_rmq else "Здоровье PostgreSQL"

    lines = [
        f"# Отчёт нагрузочного теста — `{meta.run_id}`",
        "",
        f"- **Движок:** `{meta.backend}` ({meta.backend_version or 'n/a'})",
        f"- **Профиль:** `{meta.profile}` (seed={meta.seed}, load_scale={meta.load_scale})",
        f"- **Каналы:** `{meta.channels_count}` (воркеров={meta.worker_concurrency}, резерв OTP={meta.tx_reserved_channels})",
        f"- **Задержка SMS-шлюза:** `{meta.gateway_mean_latency_ms:.0f} мс`",
        f"- **Фактическая длительность:** `{summary.elapsed_sec:.1f} с`",
        "",
        "## Ключевые показатели (KPI)",
        "",
        "| Показатель | Значение |",
        "| :--- | ---: |",
        f"| Поставлено в очередь | {summary.total_enqueued:,} |",
        f"| Успешно отправлено | {summary.total_sent:,} |",
        f"| Ретраи / Ошибки / DLQ / Отменено | {summary.total_retried} / {summary.total_failed} / {summary.total_dead} / {summary.total_canceled} |",
        f"| Возвращено lease / redelivered (восстановление сбоев) | {summary.reclaimed_leases} |",
        f"| Средняя скорость | {summary.avg_throughput_sms_per_sec:.2f} SMS/с |",
        f"| Загрузка каналов под нагрузкой | {summary.channel_utilization_pct:.1f}% |",
        f"| Ожидание OTP в очереди (p50 / p95 / p99) | {summary.tx_queue_wait.p50_ms:.0f} / {summary.tx_queue_wait.p95_ms:.0f} / {summary.tx_queue_wait.p99_ms:.0f} мс |",
        f"| Ожидание VIP в очереди (p50 / p95 / p99) | {summary.vip_queue_wait.p50_ms:.0f} / {summary.vip_queue_wait.p95_ms:.0f} / {summary.vip_queue_wait.p99_ms:.0f} мс |",
        f"| Ожидание обычного Bulk (p50 / p95) | {summary.bulk_queue_wait.p50_ms:.0f} / {summary.bulk_queue_wait.p95_ms:.0f} мс |",
        f"| Выполнение VIP-гарантий (SLA) | {summary.vip_guaranteed_sla_pct:.1f}% |",
        f"| Индекс справедливости Bulk (Jain) | {summary.bulk_jains_fairness_index:.4f} |",
        f"| {claim_metric_label} | {summary.claim_query_latency.p50_ms:.2f} / {summary.claim_query_latency.p95_ms:.2f} / {summary.claim_query_latency.p99_ms:.2f} мс |",
        "",
        "## Разбор по фазам",
        "",
        "| Фаза | Отправлено | RPS | Загрузка | OTP p50 (мс) | OTP p95 (мс) | OTP p99 (мс) | VIP p95 (мс) | Bulk p95 (мс) |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for p in summary.phase_summaries:
        lines.append(
            f"| {_phase_label(p.name)} | {p.sent_count:,} | {p.avg_rps:.2f} | {p.avg_utilization_pct:.1f}% "
            f"| {p.tx_wait_p50_ms:.1f} | {p.tx_wait_p95_ms:.1f} | {p.tx_wait_p99_ms:.1f} "
            f"| {p.vip_wait_p95_ms:.1f} | {p.bulk_wait_p95_ms:.1f} |"
        )

    lines.extend(
        [
            "",
            "## Графики",
            "",
            "![Распределение каналов](charts/01_channel_allocation.png)",
            "![Изоляция OTP против Bulk](charts/02_otp_latency_vs_bulk_depth.png)",
            "![Справедливость и VIP-каналы](charts/03_per_account_fairness.png)",
            "![Перцентили ожидания](charts/04_latency_distribution.png)",
            f"![{health_chart_alt}](charts/05_backend_health.png)",
            "",
        ]
    )
    md_path = run_dir / "report.md"
    md_path.write_text("\n".join(lines), encoding="utf-8")
    return md_path


def build_single_run_report(run_dir: Path) -> Path:
    """Generate Russian report.html, charts/*.png, and report.md from a single benchmark run."""
    meta, summary, ts_rows, acct_rows, msg_rows = _load_run(run_dir)
    _save_png_charts(run_dir / "charts", meta, summary, ts_rows, acct_rows, msg_rows)
    divs = _build_plotly_divs(meta, summary, ts_rows, acct_rows, msg_rows)

    phase_rows = [
        {
            "label": _phase_label(p.name),
            "sent_count": p.sent_count,
            "avg_rps": p.avg_rps,
            "avg_utilization_pct": p.avg_utilization_pct,
            "tx_wait_p50_ms": p.tx_wait_p50_ms,
            "tx_wait_p95_ms": p.tx_wait_p95_ms,
            "tx_wait_p99_ms": p.tx_wait_p99_ms,
            "vip_wait_p95_ms": p.vip_wait_p95_ms,
            "bulk_wait_p95_ms": p.bulk_wait_p95_ms,
        }
        for p in summary.phase_summaries
    ]
    health_rows = _health_rows(summary.backend_health)
    is_rmq = meta.backend.lower().startswith("rabbitmq")

    html = SINGLE_HTML_TEMPLATE.render(
        meta=meta,
        summary=summary,
        divs=divs,
        phase_rows=phase_rows,
        health_rows=health_rows,
        is_rmq=is_rmq,
    )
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
    """Generate side-by-side Russian HTML, PNG, and Markdown comparison report (2-way or 3-way)."""
    output_dir.mkdir(parents=True, exist_ok=True)
    charts_dir = output_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)

    run_paths = [run_a, run_b] + ([run_c] if run_c is not None else [])
    loaded = [_load_run(p) for p in run_paths]
    labels = [f"{m.backend} ({m.run_id})" for m, _, _, _, _ in loaded]
    n_runs = len(loaded)

    # 1. PNG сравнение задержек ожидания в очереди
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
    ax.set_ylabel("Ожидание в очереди (мс)")
    ax.set_title("Сравнение времени ожидания в очереди", pad=26)
    ax.legend(
        loc="lower center",
        bbox_to_anchor=(0.5, 1.01),
        ncol=n_runs,
        frameon=False,
        fontsize=8.2,
    )
    ax.grid(True, alpha=0.25)
    fig.tight_layout()
    fig.savefig(charts_dir / "compare_latency.png", dpi=140)
    plt.close(fig)

    # 2. PNG сравнение справедливости (Jain), VIP SLA и утилизации каналов
    fig, ax = plt.subplots(figsize=(9.5, 4.3))
    qos_metrics = ["Справедливость Jain (%)", "VIP SLA (%)", "Утилизация каналов (%)"]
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
    ax.set_ylim(0, 114)
    ax.set_ylabel("Показатель (%)")
    ax.set_title("Сравнение справедливости, VIP-гарантий и утилизации", pad=26)
    ax.legend(
        loc="lower center",
        bbox_to_anchor=(0.5, 1.01),
        ncol=n_runs,
        frameon=False,
        fontsize=8.2,
    )
    ax.grid(True, alpha=0.25)
    fig.tight_layout()
    fig.savefig(charts_dir / "compare_fairness_sla.png", dpi=140)
    plt.close(fig)

    # Интерактивные графики Plotly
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
        title="Сравнение времени ожидания в очереди (мс)",
        yaxis_title="Миллисекунды",
        template="plotly_white",
        height=380,
        legend={"orientation": "h", "y": 1.12, "x": 0},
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
        title="Справедливость (Jain), VIP-гарантии и утилизация каналов (%)",
        yaxis_title="Проценты (%)",
        yaxis={"range": [0, 110]},
        template="plotly_white",
        height=360,
        legend={"orientation": "h", "y": 1.12, "x": 0},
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
        title="Пропускная способность во времени (SMS/с)",
        xaxis_title="Время теста (мин)",
        yaxis_title="SMS/с",
        template="plotly_white",
        height=360,
        legend={"orientation": "h", "y": 1.12, "x": 0},
    )
    rps_div = tfig.to_html(full_html=False, include_plotlyjs=False)

    rows: list[tuple[str, list[str]]] = [
        ("Движок очереди", [m.backend for m, _, _, _, _ in loaded]),
        ("Профиль нагрузки", [m.profile for m, _, _, _, _ in loaded]),
        (
            "Каналы / Задержка шлюза",
            [
                f"{m.channels_count} / {m.gateway_mean_latency_ms:.0f} мс"
                for m, _, _, _, _ in loaded
            ],
        ),
        ("Отправлено SMS", [f"{s.total_sent:,}" for _, s, _, _, _ in loaded]),
        ("Отменено SMS", [f"{s.total_canceled:,}" for _, s, _, _, _ in loaded]),
        (
            "Средняя скорость (SMS/с)",
            [f"{s.avg_throughput_sms_per_sec:.2f}" for _, s, _, _, _ in loaded],
        ),
        (
            "Утилизация каналов (%)",
            [f"{s.channel_utilization_pct:.1f}%" for _, s, _, _, _ in loaded],
        ),
        ("Ожидание OTP p50 (мс)", [f"{s.tx_queue_wait.p50_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("Ожидание OTP p95 (мс)", [f"{s.tx_queue_wait.p95_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("Ожидание OTP p99 (мс)", [f"{s.tx_queue_wait.p99_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("Ожидание VIP p95 (мс)", [f"{s.vip_queue_wait.p95_ms:.1f}" for _, s, _, _, _ in loaded]),
        ("Ожидание Bulk p95 (мс)", [f"{s.bulk_queue_wait.p95_ms:.1f}" for _, s, _, _, _ in loaded]),
        (
            "Выполнение VIP-гарантий (%)",
            [f"{s.vip_guaranteed_sla_pct:.1f}%" for _, s, _, _, _ in loaded],
        ),
        (
            "Индекс справедливости Bulk (Jain)",
            [f"{s.bulk_jains_fairness_index:.4f}" for _, s, _, _, _ in loaded],
        ),
        (
            "Задержка claim p95 (мс)",
            [f"{s.claim_query_latency.p95_ms:.2f}" for _, s, _, _, _ in loaded],
        ),
        ("Возвращённые lease / сбои", [str(s.reclaimed_leases) for _, s, _, _, _ in loaded]),
    ]

    title_backends = " против ".join(f"`{m.backend}`" for m, _, _, _, _ in loaded)
    header_cols = " | ".join(labels)
    sep_cols = " | ".join(["---:"] * n_runs)
    md_lines = [
        f"# Сравнение бэкендов: {title_backends}",
        "",
        f"| Показатель | {header_cols} |",
        f"| :--- | {sep_cols} |",
    ]
    for metric, vals in rows:
        md_lines.append(f"| {metric} | {' | '.join(vals)} |")
    md_lines.extend(
        [
            "",
            "![Сравнение задержек](charts/compare_latency.png)",
            "![Сравнение справедливости и VIP SLA](charts/compare_fairness_sla.png)",
            "",
        ]
    )
    (output_dir / "comparison.md").write_text("\n".join(md_lines), encoding="utf-8")

    html_tpl = Template("""<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8"><title>Сравнение отчётов очередей</title>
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
    <h1>Сравнение нагрузочных тестов очередей</h1>
    <div class="card">
      <table>
        <thead><tr><th>Показатель</th>{% for lbl in labels %}<th>{{ lbl }}</th>{% endfor %}</tr></thead>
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
