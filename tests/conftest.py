"""Shared pytest fixtures for fast RabbitMQ integration tests (tiered & per-tenant)."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest

from rabbitqueue.broker.repository import RabbitQueueBackend
from rabbitqueue.config import Settings, TopologyMode


def _test_settings(topology: TopologyMode) -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        amqp_url=os.getenv(
            "RABBITQUEUE_AMQP_URL",
            "amqp://rabbitqueue:rabbitqueue@localhost:5673/",
        ),
        management_url=os.getenv(
            "RABBITQUEUE_MANAGEMENT_URL",
            "http://localhost:15673/api",
        ),
        management_user=os.getenv("RABBITQUEUE_MANAGEMENT_USER", "rabbitqueue"),
        management_password=os.getenv("RABBITQUEUE_MANAGEMENT_PASSWORD", "rabbitqueue"),
        topology=topology,
        channels=10,
        tx_reserved_channels=2,
        vip1_guaranteed_channels=3,
        vip2_guaranteed_channels=2,
        standard_max_channels=3,
        burst_allowed=True,
        # Short 100ms retry TTL so real RabbitMQ TTL+DLX integration tests finish in <0.5s
        retry_base_backoff_seconds=0.1,
    )


@pytest.fixture
async def tiered_backend() -> AsyncIterator[RabbitQueueBackend]:
    backend = RabbitQueueBackend(_test_settings("tiered"))
    await backend.reset_broker()
    try:
        yield backend
    finally:
        await backend.close()


@pytest.fixture
async def per_tenant_backend() -> AsyncIterator[RabbitQueueBackend]:
    backend = RabbitQueueBackend(_test_settings("per-tenant"))
    await backend.reset_broker()
    try:
        yield backend
    finally:
        await backend.close()


@pytest.fixture(params=["tiered", "per-tenant"])
async def any_backend(request: pytest.FixtureRequest) -> AsyncIterator[RabbitQueueBackend]:
    topology: TopologyMode = request.param
    backend = RabbitQueueBackend(_test_settings(topology))
    await backend.reset_broker()
    try:
        yield backend
    finally:
        await backend.close()


@pytest.fixture
async def dedicated_per_tenant_backend() -> AsyncIterator[RabbitQueueBackend]:
    backend = RabbitQueueBackend(
        _test_settings("per-tenant"),
        dedicated_channels={1: 1},
    )
    await backend.reset_broker()
    try:
        yield backend
    finally:
        await backend.close()
