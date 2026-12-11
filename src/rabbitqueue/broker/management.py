"""Async client for RabbitMQ Management HTTP API (health, RAM, queues, unacked stats)."""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from urllib.parse import quote

import httpx

from rabbitqueue.models import RabbitHealthStats

logger = logging.getLogger(__name__)


class RabbitManagementClient:
    """Queries RabbitMQ Management HTTP API (/api/overview, /api/nodes, /api/queues)."""

    def __init__(
        self,
        base_url: str,
        *,
        username: str = "rabbitqueue",
        password: str = "rabbitqueue",
        vhost: str = "/",
        timeout_seconds: float = 5.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._vhost_encoded = quote(vhost, safe="")
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            auth=httpx.BasicAuth(username, password),
            timeout=timeout_seconds,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def _get_json(self, path: str) -> Any:
        resp = await self._client.get(path)
        resp.raise_for_status()
        return resp.json()

    async def get_overview(self) -> dict[str, Any]:
        data = await self._get_json("/overview")
        return data if isinstance(data, dict) else {}

    async def get_nodes(self) -> list[dict[str, Any]]:
        data = await self._get_json("/nodes")
        return data if isinstance(data, list) else []

    async def get_queues(self) -> list[dict[str, Any]]:
        data = await self._get_json(f"/queues/{self._vhost_encoded}")
        return data if isinstance(data, list) else []

    async def get_broker_version(self) -> str:
        """Return human-readable RabbitMQ / Erlang version string."""
        try:
            overview = await self.get_overview()
            rmq_ver = overview.get("rabbitmq_version", "unknown")
            erl_ver = overview.get("erlang_version")
            if erl_ver:
                return f"RabbitMQ {rmq_ver} (Erlang {erl_ver})"
            return f"RabbitMQ {rmq_ver}"
        except Exception as exc:  # noqa: BLE001
            logger.debug("Failed to query RabbitMQ version: %s", exc)
            return "RabbitMQ (unknown)"

    async def get_health_stats(self) -> RabbitHealthStats:
        """Fetch live queue depths, unacked messages, RAM usage, connections, and channels."""
        try:
            overview, nodes, queues = await asyncio.gather(
                self.get_overview(),
                self.get_nodes(),
                self.get_queues(),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("RabbitMQ Management API error: %s", exc)
            return RabbitHealthStats()

        mem_bytes = sum(int(node.get("mem_used", 0) or 0) for node in nodes)
        memory_mb = round(mem_bytes / (1024.0 * 1024.0), 2)

        # Count ready/unacked specifically across SMS workload queues (exclude channel tokens)
        sms_ready = 0
        sms_unacked = 0
        sms_queue_names = 0
        for q in queues:
            name = str(q.get("name", ""))
            if name.startswith("sms."):
                sms_queue_names += 1
            if name == "sms.channels.tokens" or not name.startswith("sms."):
                continue
            if name in ("sms.dlq", "sms.failed"):
                continue
            sms_ready += int(q.get("messages_ready", 0) or 0)
            sms_unacked += int(q.get("messages_unacknowledged", 0) or 0)

        totals = overview.get("object_totals") or {}
        rmq_ver = overview.get("rabbitmq_version", "unknown")
        erl_ver = overview.get("erlang_version")
        version_str = f"RabbitMQ {rmq_ver} (Erlang {erl_ver})" if erl_ver else f"RabbitMQ {rmq_ver}"

        return RabbitHealthStats(
            messages_ready=sms_ready,
            messages_unacked=sms_unacked,
            memory_mb=memory_mb,
            queues_count=sms_queue_names or int(totals.get("queues", 0) or 0),
            connections_count=int(totals.get("connections", 0) or 0),
            channels_count=int(totals.get("channels", 0) or 0),
            broker_version=version_str,
        )
