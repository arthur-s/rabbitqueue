"""Deterministic multi-phase load test profiles (smoke-2m, demo-10m, soak-1h).

Kept 1-to-1 identical to pgqueue.loadgen.profiles for apples-to-apples comparison.
"""

from __future__ import annotations

from dataclasses import dataclass

# Canonical benchmark account IDs matching pgqueue sql/003_seed.sql
VIP_1_ID = 1
VIP_2_ID = 2
STD_BULK_IDS = (3, 4, 5, 6, 7)
OTP_ACCOUNT_IDS = tuple(range(8, 18))


@dataclass(frozen=True, slots=True)
class LoadPhase:
    """Single phase within a scripted benchmark timeline."""

    index: int
    name: str
    start_sec: int
    end_sec: int
    description: str
    otp_capacity_ratio: float
    chaos_enabled: bool = False
    stop_generation_at_ratio: float = 1.0  # < 1.0 leaves tail time for final drain

    @property
    def duration_sec(self) -> int:
        return self.end_sec - self.start_sec


@dataclass(frozen=True, slots=True)
class LoadProfile:
    """Complete benchmark scenario definition (reusable for pgqueue and rabbitqueue)."""

    name: str
    duration_sec: int
    phases: tuple[LoadPhase, ...]


def _build_five_phase_profile(name: str, total_sec: int) -> LoadProfile:
    """Construct the canonical 5-phase workload proportionally to total_sec."""
    # Proportions matching soak-1h (10 / 15 / 15 / 10 / 10 min)
    p1_end = round(total_sec * (10 / 60))
    p2_end = round(total_sec * (25 / 60))
    p3_end = round(total_sec * (40 / 60))
    p4_end = round(total_sec * (50 / 60))
    p5_end = total_sec

    phases = (
        LoadPhase(
            index=1,
            name="baseline",
            start_sec=0,
            end_sec=p1_end,
            description="Steady OTP traffic + light sporadic bulk batches (baseline latency).",
            otp_capacity_ratio=0.15,
        ),
        LoadPhase(
            index=2,
            name="noisy_neighbor_storm",
            start_sec=p1_end,
            end_sec=p2_end,
            description="Heavy bulk flood from A & B vs concurrent OTP and small C batches.",
            otp_capacity_ratio=0.18,
        ),
        LoadPhase(
            index=3,
            name="vip_reservation",
            start_sec=p2_end,
            end_sec=p3_end,
            description="5 standard bulk senders + VIP-1/VIP-2 waves (VIP-2 goes idle mid-phase).",
            otp_capacity_ratio=0.15,
        ),
        LoadPhase(
            index=4,
            name="chaos_and_failures",
            start_sec=p3_end,
            end_sec=p4_end,
            description=(
                "Elevated transient errors, simulated crash/lease recovery & campaign cancel."
            ),
            otp_capacity_ratio=0.15,
            chaos_enabled=True,
        ),
        LoadPhase(
            index=5,
            name="soak_and_drain",
            start_sec=p4_end,
            end_sec=p5_end,
            description="Sustained mixed soak followed by queue drain to zero.",
            otp_capacity_ratio=0.15,
            stop_generation_at_ratio=0.40,
        ),
    )
    return LoadProfile(name=name, duration_sec=total_sec, phases=phases)


PROFILES: dict[str, LoadProfile] = {
    "smoke-2m": _build_five_phase_profile("smoke-2m", 120),
    "demo-10m": _build_five_phase_profile("demo-10m", 600),
    "soak-1h": _build_five_phase_profile("soak-1h", 3600),
}


def get_profile(name: str) -> LoadProfile:
    """Return a named benchmark profile: 'smoke-2m', 'demo-10m', or 'soak-1h'."""
    key = name.strip().lower()
    if key not in PROFILES:
        valid = ", ".join(sorted(PROFILES))
        raise ValueError(f"Unknown load profile '{name}'. Available profiles: {valid}")
    return PROFILES[key]
