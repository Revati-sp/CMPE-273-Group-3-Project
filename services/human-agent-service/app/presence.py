"""Human-agent presence in Redis: who is online, and since when.

The agent's dashboard calls the service every few seconds; each call refreshes a heartbeat key
with a TTL. While the key exists the agent is online; when the browser closes it expires and the
agent is reported offline and is no longer offered conversations. The key's value is the time
the agent came online, which decides who is first in the assignment order.

Keys are ``eh:human-agent:{<tenant>}:<agent_id>``: the hash tag keeps one tenant's agents in one
Redis Cluster slot, so they can be read with a single MGET.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

log = logging.getLogger(__name__)


class PresenceUnavailable(Exception):
    """Redis could not be read; callers fall back to the database's last_active_at."""


class Presence:
    def __init__(self, redis, ttl_seconds: int) -> None:
        self.redis = redis
        self.ttl = ttl_seconds

    @staticmethod
    def key(tenant_id: str, agent_id: str) -> str:
        return f"eh:human-agent:{{{tenant_id}}}:{agent_id}"

    async def beat(self, tenant_id: str, agent_id: str) -> tuple[datetime, bool]:
        """Refresh the heartbeat. Returns (online since, whether the agent just came online)."""
        key = self.key(tenant_id, agent_id)
        now = datetime.now(UTC)
        created = await self.redis.set(key, now.isoformat(), nx=True, ex=self.ttl)
        if not created:
            await self.redis.expire(key, self.ttl)
        value = await self.redis.get(key)
        return (datetime.fromisoformat(value) if value else now), bool(created)

    async def leave(self, tenant_id: str, agent_id: str) -> None:
        await self.redis.delete(self.key(tenant_id, agent_id))

    async def online(self, tenant_id: str, agent_ids: list[str]) -> dict[str, datetime]:
        """Online agents and the time each came online."""
        if not agent_ids:
            return {}
        try:
            values = await self.redis.mget([self.key(tenant_id, a) for a in agent_ids])
        except Exception as exc:
            raise PresenceUnavailable(str(exc)) from exc
        return {a: datetime.fromisoformat(v) for a, v in zip(agent_ids, values, strict=True) if v}
