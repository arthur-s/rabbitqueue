"""Application configuration loaded from environment variables / .env file."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

AutoOrInt = int | Literal["auto"]
TopologyMode = Literal["tiered", "per-tenant"]


def _parse_auto_or_positive_int(value: object, *, allow_zero: bool = False) -> AutoOrInt:
    """Parse an integer or the string 'auto' (case-insensitive) from env vars."""
    if value is None:
        return "auto"
    if isinstance(value, str):
        cleaned = value.strip().lower()
        if cleaned in ("", "auto"):
            return "auto"
        parsed = int(cleaned)
    elif isinstance(value, int) and not isinstance(value, bool):
        parsed = value
    else:
        raise ValueError(f"Expected integer or 'auto', got {value!r}")

    min_allowed = 0 if allow_zero else 1
    if parsed < min_allowed:
        raise ValueError(f"Value must be >= {min_allowed}, got {parsed}")
    return parsed


class Settings(BaseSettings):
    """Runtime settings for rabbitqueue broker, workers, gateway, and telemetry."""

    model_config = SettingsConfigDict(
        env_prefix="RABBITQUEUE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # RabbitMQ AMQP & Management HTTP API
    amqp_url: str = "amqp://rabbitqueue:rabbitqueue@localhost:5673/"
    management_url: str = "http://localhost:15673/api"
    management_user: str = "rabbitqueue"
    management_password: str = "rabbitqueue"
    vhost: str = "/"

    # Topology mode & AMQP prefetch
    topology: TopologyMode = "tiered"
    prefetch_count: int = Field(default=1, ge=1)

    # Parallel channels & QoS (1-to-1 auto scaling with pgqueue)
    channels: AutoOrInt = "auto"
    worker_concurrency: AutoOrInt = "auto"
    tx_reserved_channels: AutoOrInt = "auto"
    vip1_guaranteed_channels: AutoOrInt = "auto"
    vip2_guaranteed_channels: AutoOrInt = "auto"
    standard_max_channels: AutoOrInt = "auto"
    burst_allowed: bool = True

    # Lease, Retries (TTL + DLX) & Maintenance
    lease_seconds: int = Field(default=30, ge=2)
    max_attempts: int = Field(default=3, ge=1)
    retry_base_backoff_seconds: float = Field(default=5.0, ge=0.05)
    reaper_interval_seconds: float = Field(default=5.0, ge=0.2)
    poll_fallback_seconds: float = Field(default=1.0, ge=0.05)
    claim_contention_jitter_ms: int = Field(default=15, ge=1)

    # Mock SMS Gateway (default: 2000 ms = 2 seconds per SMS, identical to pgqueue)
    gateway_mean_latency_ms: float = Field(default=2000.0, ge=1.0)
    gateway_latency_jitter_pct: float = Field(default=0.25, ge=0.0, le=1.0)
    gateway_min_latency_ms: float = Field(default=200.0, ge=1.0)
    gateway_max_latency_ms: float = Field(default=15000.0, ge=10.0)
    gateway_transient_error_rate: float = Field(default=0.02, ge=0.0, le=1.0)
    gateway_permanent_error_rate: float = Field(default=0.005, ge=0.0, le=1.0)
    gateway_chaos_transient_error_rate: float = Field(default=0.15, ge=0.0, le=1.0)
    gateway_chaos_crash_rate: float = Field(default=0.015, ge=0.0, le=1.0)

    # Load Generator & Telemetry
    load_scale: float = Field(default=1.0, gt=0.0)
    drain_timeout_seconds: int = Field(default=180, ge=5)
    metrics_sample_interval_seconds: float = Field(default=1.0, ge=0.2)
    per_account_sample_interval_seconds: float = Field(default=5.0, ge=0.5)
    results_dir: Path = Path("results/runs")

    @field_validator("topology", mode="before")
    @classmethod
    def _normalize_topology(cls, value: object) -> str:
        if not isinstance(value, str):
            raise ValueError(f"Expected topology string ('tiered' or 'per-tenant'), got {value!r}")
        cleaned = value.strip().lower().replace("_", "-")
        if cleaned not in ("tiered", "per-tenant"):
            raise ValueError(
                f"Invalid topology {value!r}. Expected 'tiered' or 'per-tenant'."
            )
        return cleaned

    @field_validator("channels", "worker_concurrency", mode="before")
    @classmethod
    def _validate_positive_auto(cls, value: object) -> AutoOrInt:
        return _parse_auto_or_positive_int(value, allow_zero=False)

    @field_validator(
        "tx_reserved_channels",
        "vip1_guaranteed_channels",
        "vip2_guaranteed_channels",
        "standard_max_channels",
        mode="before",
    )
    @classmethod
    def _validate_non_negative_auto(cls, value: object) -> AutoOrInt:
        return _parse_auto_or_positive_int(value, allow_zero=True)

    @property
    def backend_id(self) -> str:
        """Canonical backend identifier stored in metadata.json for 3-way compare."""
        return f"rabbitmq-{self.topology}"

    @property
    def effective_channels(self) -> int:
        """Resolved global channel count ('auto' -> host CPU core count)."""
        if self.channels == "auto":
            return max(1, os.cpu_count() or 4)
        return self.channels

    @property
    def effective_worker_concurrency(self) -> int:
        """Resolved async worker count ('auto' -> effective_channels)."""
        if self.worker_concurrency == "auto":
            return self.effective_channels
        return self.worker_concurrency

    @property
    def effective_tx_reserved_channels(self) -> int:
        """Resolved Tier 0 transactional fast-lane channels."""
        n = self.effective_channels
        if self.tx_reserved_channels == "auto":
            if n <= 1:
                return 0
            if n <= 4:
                return 1
            return max(1, round(n * 0.2))
        return min(self.tx_reserved_channels, n)

    @property
    def effective_vip1_guaranteed_channels(self) -> int:
        """Resolved guaranteed channel count for VIP-1."""
        n = self.effective_channels
        if self.vip1_guaranteed_channels == "auto":
            if n <= 2:
                return 1
            return max(1, round(n * 0.3))
        return min(self.vip1_guaranteed_channels, n)

    @property
    def effective_vip2_guaranteed_channels(self) -> int:
        """Resolved guaranteed channel count for VIP-2."""
        n = self.effective_channels
        if self.vip2_guaranteed_channels == "auto":
            if n <= 3:
                return 1
            return max(1, round(n * 0.2))
        return min(self.vip2_guaranteed_channels, n)

    @property
    def effective_standard_max_channels(self) -> int:
        """Resolved soft concurrency cap for standard accounts."""
        n = self.effective_channels
        if self.standard_max_channels == "auto":
            return min(n, max(2, round(n * 0.3)))
        return min(max(1, self.standard_max_channels), n)

    @property
    def theoretical_capacity_rps(self) -> float:
        """Approximate sustained SMS/sec capacity given channels and mean gateway latency."""
        return self.effective_channels / (self.gateway_mean_latency_ms / 1000.0)
