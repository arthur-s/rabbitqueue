"""Canonical 17 benchmark accounts matching pgqueue's sql/003_seed.sql and runtime scaling."""

from __future__ import annotations

from rabbitqueue.config import Settings
from rabbitqueue.models import AccountConfig, AccountTier


def build_default_accounts(settings: Settings) -> dict[int, AccountConfig]:
    """Build the 17 benchmark accounts with QoS quotas scaled to effective_channels."""
    channels = settings.effective_channels
    vip1_g = settings.effective_vip1_guaranteed_channels
    vip2_g = settings.effective_vip2_guaranteed_channels
    std_max = settings.effective_standard_max_channels
    vip1_max = min(channels, max(vip1_g + 2, round(channels * 0.6)))
    vip2_max = min(channels, max(vip2_g + 2, round(channels * 0.5)))

    accounts: list[AccountConfig] = [
        AccountConfig(
            id=1,
            name="vip_gold_1",
            tier=AccountTier.VIP,
            guaranteed_channels=vip1_g,
            max_channels=vip1_max,
            burst_allowed=settings.burst_allowed,
            weight=3.0,
        ),
        AccountConfig(
            id=2,
            name="vip_silver_2",
            tier=AccountTier.VIP,
            guaranteed_channels=vip2_g,
            max_channels=vip2_max,
            burst_allowed=settings.burst_allowed,
            weight=2.0,
        ),
    ]

    for idx, suffix in enumerate(("a", "b", "c", "d", "e"), start=3):
        accounts.append(
            AccountConfig(
                id=idx,
                name=f"std_bulk_{suffix}",
                tier=AccountTier.STANDARD,
                guaranteed_channels=0,
                max_channels=std_max,
                burst_allowed=settings.burst_allowed,
                weight=1.0,
            )
        )

    for offset in range(10):
        acct_id = 8 + offset
        accounts.append(
            AccountConfig(
                id=acct_id,
                name=f"otp_service_{offset + 1}",
                tier=AccountTier.STANDARD,
                guaranteed_channels=0,
                max_channels=std_max,
                burst_allowed=settings.burst_allowed,
                weight=1.0,
            )
        )

    return {a.id: a for a in accounts}
