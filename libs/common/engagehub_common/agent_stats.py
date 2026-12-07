"""Per-tenant activity of each virtual agent, kept in Redis for the supervisor console.

The virtual-agent workers write it (every replica of an agent type adds to the same keys) and
the agent orchestrator reads it. Prometheus has the same counters per replica; this is the
tenant-scoped, replica-merged view one supervisor needs.

Keys (all expire after ``TTL_SECONDS`` without activity):

- ``eh:va-stats:{tenant}:{agent}``: hash of counters (completed, failed, escalations,
  response_ms_total, responses) and ``last_activity`` (epoch seconds).
- ``eh:va-active:{tenant}:{agent}``: sorted set of conversation IDs scored by the last reply.
- ``eh:va-inflight:{agent}``: tasks being processed right now (all tenants share workers).
"""

from __future__ import annotations

import logging
import time

log = logging.getLogger(__name__)

TTL_SECONDS = 7 * 24 * 3600
ACTIVE_WINDOW_SECONDS = 15 * 60  # a conversation the agent answered within this window counts as active
COUNTERS = ("completed", "failed", "escalations", "responses", "response_ms_total")


def _stats_key(tenant_id: str, agent: str) -> str:
    return f"eh:va-stats:{tenant_id}:{agent}"


def _active_key(tenant_id: str, agent: str) -> str:
    return f"eh:va-active:{tenant_id}:{agent}"


def _inflight_key(agent: str) -> str:
    return f"eh:va-inflight:{agent}"


class AgentStats:
    """Best effort: a Redis error is logged and never fails the task being processed."""

    def __init__(self, redis, clock=time.time) -> None:
        self.redis = redis
        self.clock = clock

    async def task_started(self, agent: str) -> None:
        await self._safe(self._incr_inflight(agent, 1))

    async def task_finished(
        self, tenant_id: str, agent: str, conversation_id: str, *, ok: bool, response_ms: float, escalated: bool = False
    ) -> None:
        async def record() -> None:
            await self._incr_inflight(agent, -1)
            key = _stats_key(tenant_id, agent)
            now = self.clock()
            if ok:
                await self.redis.hincrby(key, "completed", 1)
                await self.redis.hincrby(key, "responses", 1)
                await self.redis.hincrby(key, "response_ms_total", int(response_ms))
                await self.redis.zadd(_active_key(tenant_id, agent), {conversation_id: now})
                await self.redis.expire(_active_key(tenant_id, agent), TTL_SECONDS)
            else:
                await self.redis.hincrby(key, "failed", 1)
            if escalated:
                await self.redis.hincrby(key, "escalations", 1)
            await self.redis.hset(key, "last_activity", str(now))
            await self.redis.expire(key, TTL_SECONDS)

        await self._safe(record())

    async def escalated(self, tenant_id: str, agent: str, conversation_id: str) -> None:
        """A conversation this agent was handling went to a human: it is no longer active here."""

        async def record() -> None:
            key = _stats_key(tenant_id, agent)
            await self.redis.hincrby(key, "escalations", 1)
            await self.redis.hset(key, "last_activity", str(self.clock()))
            await self.redis.expire(key, TTL_SECONDS)
            await self.redis.zrem(_active_key(tenant_id, agent), conversation_id)

        await self._safe(record())

    async def snapshot(self, tenant_id: str, agents: list[str]) -> dict[str, dict]:
        """Counters per agent for one tenant. Missing data reads as zero."""
        now = self.clock()
        out: dict[str, dict] = {}
        for agent in agents:
            raw = await self.redis.hgetall(_stats_key(tenant_id, agent)) or {}
            values = {name: int(float(raw.get(name, 0) or 0)) for name in COUNTERS}
            active_key = _active_key(tenant_id, agent)
            await self.redis.zremrangebyscore(active_key, "-inf", now - ACTIVE_WINDOW_SECONDS)
            active = await self.redis.zcard(active_key)
            inflight = int(await self.redis.get(_inflight_key(agent)) or 0)
            responses = values["responses"]
            out[agent] = {
                "completed": values["completed"],
                "failed": values["failed"],
                "escalations": values["escalations"],
                "active_conversations": active,
                "in_flight": max(0, inflight),
                "average_response_ms": round(values["response_ms_total"] / responses) if responses else None,
                "last_activity": float(raw["last_activity"]) if raw.get("last_activity") else None,
            }
        return out

    async def _incr_inflight(self, agent: str, delta: int) -> None:
        key = _inflight_key(agent)
        value = await self.redis.incrby(key, delta)
        if value < 0:  # a crash between start and finish must not leave it negative forever
            await self.redis.set(key, 0)
        await self.redis.expire(key, 3600)

    async def _safe(self, operation) -> None:
        if self.redis is None:
            operation.close()
            return
        try:
            await operation
        except Exception:
            log.warning("virtual-agent statistics not recorded", exc_info=True)
