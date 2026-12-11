"""Async RabbitMQ connection and per-worker AMQP channel manager using aio-pika."""

from __future__ import annotations

import asyncio
import contextlib
import logging

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractRobustConnection

logger = logging.getLogger(__name__)


class BrokerConnectionManager:
    """Manages an aio-pika robust connection and dedicated AMQP channels per worker."""

    def __init__(self, amqp_url: str, *, prefetch_count: int = 1) -> None:
        self._amqp_url = amqp_url
        self._prefetch_count = prefetch_count
        self._connection: AbstractRobustConnection | None = None
        self._publish_channel: AbstractChannel | None = None
        self._stats_channel: AbstractChannel | None = None
        self._worker_channels: dict[str, AbstractChannel] = {}
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        """Open the robust AMQP connection and shared publisher/stats channels."""
        async with self._lock:
            if self._connection is not None and not self._connection.is_closed:
                return
            self._connection = await aio_pika.connect_robust(
                self._amqp_url,
                heartbeat=30,
                timeout=10,
            )
            self._publish_channel = await self._connection.channel(publisher_confirms=True)
            self._stats_channel = await self._connection.channel(publisher_confirms=False)

    async def close(self) -> None:
        """Close all worker channels and the underlying AMQP connection."""
        async with self._lock:
            for ch in list(self._worker_channels.values()):
                if not ch.is_closed:
                    with contextlib.suppress(Exception):
                        await ch.close()
            self._worker_channels.clear()

            for ch in (self._publish_channel, self._stats_channel):
                if ch is not None and not ch.is_closed:
                    with contextlib.suppress(Exception):
                        await ch.close()
            self._publish_channel = None
            self._stats_channel = None

            if self._connection is not None and not self._connection.is_closed:
                with contextlib.suppress(Exception):
                    await self._connection.close()
            self._connection = None

    @property
    def connection(self) -> AbstractRobustConnection:
        if self._connection is None or self._connection.is_closed:
            raise RuntimeError("BrokerConnectionManager is not connected. Call connect() first.")
        return self._connection

    async def get_publish_channel(self) -> AbstractChannel:
        """Return a healthy channel with publisher confirms enabled."""
        if self._publish_channel is None or self._publish_channel.is_closed:
            async with self._lock:
                if self._publish_channel is None or self._publish_channel.is_closed:
                    self._publish_channel = await self.connection.channel(publisher_confirms=True)
        return self._publish_channel

    async def get_stats_channel(self) -> AbstractChannel:
        """Return a healthy channel for lightweight passive queue inspection."""
        if self._stats_channel is None or self._stats_channel.is_closed:
            async with self._lock:
                if self._stats_channel is None or self._stats_channel.is_closed:
                    self._stats_channel = await self.connection.channel(publisher_confirms=False)
        return self._stats_channel

    async def open_channel(self, *, publisher_confirms: bool = False) -> AbstractChannel:
        """Open a fresh standalone AMQP channel (e.g. for consumers or maintenance)."""
        return await self.connection.channel(publisher_confirms=publisher_confirms)

    async def get_worker_channel(self, worker_id: str) -> AbstractChannel:
        """Return or create the dedicated AMQP channel (with prefetch QoS) for a worker."""
        ch = self._worker_channels.get(worker_id)
        if ch is not None and not ch.is_closed:
            return ch

        async with self._lock:
            ch = self._worker_channels.get(worker_id)
            if ch is None or ch.is_closed:
                ch = await self.connection.channel(publisher_confirms=True)
                await ch.set_qos(prefetch_count=self._prefetch_count)
                self._worker_channels[worker_id] = ch
            return ch

    async def drop_worker_channel(self, worker_id: str) -> bool:
        """Force-close a worker's AMQP channel so RabbitMQ requeues all unacked messages."""
        async with self._lock:
            ch = self._worker_channels.pop(worker_id, None)
        if ch is None or ch.is_closed:
            return False
        with contextlib.suppress(Exception):
            await ch.close()
        return True
