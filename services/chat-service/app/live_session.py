"""Redis-backed distributed session state for live conversations.

The live-chat endpoints (/ws/customer/{tenant_id}/{conversation_id} and
/ws/agent/{tenant_id}/{conversation_id}) keep one session per conversation in
Redis, so any Chat Service replica can see who owns it, what was delivered and
acknowledged, and what still has to be sent.

Keys (docs/redis-session-state.md has the full model):

    eh:{<tenant_id>:<conversation_id>}:live           hash        session fields
    eh:{<tenant_id>:<conversation_id>}:live:unacked   sorted set  delivered, unacknowledged IDs (score = sequence)
    eh:{<tenant_id>:<conversation_id>}:live:pending   list        "<sequence>|<frame JSON>" whose send failed

All three share the hash tag {tenant:conversation}: they sit in one Redis Cluster
slot, so each Lua script below reads and writes them atomically. The tenant is part
of every key and every lookup takes it, so one tenant cannot read another's session
even with a known conversation ID. Every write refreshes the TTL of all three keys.

Ownership: a customer connection claims the session, which increments
owner_generation. Writes that depend on ownership (delivery and acknowledgement)
carry the generation and are refused if a newer connection has claimed it since.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field

from engagehub_common.events import utcnow
from redis.exceptions import RedisError

log = logging.getLogger(__name__)

UNAVAILABLE = (RedisError, OSError, TimeoutError)

STATE_ACTIVE = "active"
STATE_RECONNECTING = "reconnecting"
STATE_HANDING_OVER = "handing_over"
STATE_CLOSED = "closed"
STATES = (STATE_ACTIVE, STATE_RECONNECTING, STATE_HANDING_OVER, STATE_CLOSED)

ROLE_CUSTOMER = "customer"
ROLE_AGENT = "agent"

# KEYS[1] = live hash, KEYS[2] = unacked sorted set, KEYS[3] = pending list (same slot)
_EXPIRE_ALL = """
local function expire_all(ttl)
  for i = 1, 3 do redis.call('EXPIRE', KEYS[i], ttl) end
end
"""

_CLAIM = (
    _EXPIRE_ALL
    + """
-- ARGV: role, pod, connection_id, now, now_iso, ttl, tenant, conversation, participant
local existed = redis.call('EXISTS', KEYS[1])
if existed == 0 then
  redis.call('HSET', KEYS[1], 'tenant_id', ARGV[7], 'conversation_id', ARGV[8], 'created_at', ARGV[5],
    'owner_pod', '', 'owner_generation', 0, 'state', 'active', 'last_acknowledged_sequence', 0,
    'last_delivered_sequence', 0, 'customer_state', 'disconnected', 'agent_state', 'disconnected')
end
local state = redis.call('HGET', KEYS[1], 'state')
local previous_owner = redis.call('HGET', KEYS[1], 'owner_pod') or ''
local generation = tonumber(redis.call('HGET', KEYS[1], 'owner_generation') or '0')
local new_state = state
if ARGV[1] == 'customer' then
  generation = generation + 1
  if state ~= 'closed' then
    if previous_owner ~= '' and previous_owner ~= ARGV[2] then new_state = 'handing_over'
    elseif state == 'reconnecting' then new_state = 'reconnecting'
    else new_state = 'active' end
  end
  redis.call('HSET', KEYS[1], 'owner_pod', ARGV[2], 'owner_generation', generation,
    'previous_owner_pod', previous_owner, 'customer_state', 'connected', 'customer_connection_id', ARGV[3],
    'customer_pod', ARGV[2], 'customer_id', ARGV[9], 'state', new_state)
else
  redis.call('HSET', KEYS[1], 'agent_state', 'connected', 'agent_connection_id', ARGV[3],
    'agent_pod', ARGV[2], 'agent_id', ARGV[9])
end
redis.call('HSET', KEYS[1], 'last_heartbeat', ARGV[4], 'last_heartbeat_at', ARGV[5], 'updated_at', ARGV[5])
expire_all(ARGV[6])
return {tostring(generation), state, previous_owner, tostring(existed), new_state}
"""
)

_ACTIVATE = (
    _EXPIRE_ALL
    + """
-- ARGV: generation, ttl
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
local state = redis.call('HGET', KEYS[1], 'state')
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[1] then return 'stale' end
if state == 'handing_over' or state == 'reconnecting' then
  redis.call('HSET', KEYS[1], 'state', 'active')
  state = 'active'
end
expire_all(ARGV[2])
return state
"""
)

_DELIVERED = (
    _EXPIRE_ALL
    + """
-- ARGV: generation, sequence, message_id, ttl, unacked_cap, now_iso
if redis.call('EXISTS', KEYS[1]) == 0 then return {'missing', '0'} end
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[1] then return {'stale', '0'} end
local seq = tonumber(ARGV[2])
local acked = tonumber(redis.call('HGET', KEYS[1], 'last_acknowledged_sequence') or '0')
if seq > acked then
  redis.call('ZADD', KEYS[2], seq, ARGV[3])
  redis.call('ZREMRANGEBYRANK', KEYS[2], 0, -(tonumber(ARGV[5]) + 1))
end
local delivered = tonumber(redis.call('HGET', KEYS[1], 'last_delivered_sequence') or '0')
if seq > delivered then
  redis.call('HSET', KEYS[1], 'last_delivered_sequence', seq)
  delivered = seq
end
redis.call('HSET', KEYS[1], 'updated_at', ARGV[6])
expire_all(ARGV[4])
return {'ok', tostring(delivered)}
"""
)

_ACK = (
    _EXPIRE_ALL
    + """
-- ARGV: generation, sequence, message_id, ttl, now_iso
if redis.call('EXISTS', KEYS[1]) == 0 then return {'missing', '0', '0'} end
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[1] then return {'stale', '0', '0'} end
local seq = tonumber(ARGV[2])
local acked = tonumber(redis.call('HGET', KEYS[1], 'last_acknowledged_sequence') or '0')
if seq <= acked then return {'duplicate', tostring(acked), tostring(redis.call('ZCARD', KEYS[2]))} end
local delivered = tonumber(redis.call('HGET', KEYS[1], 'last_delivered_sequence') or '0')
if seq > delivered then return {'beyond', tostring(delivered), tostring(redis.call('ZCARD', KEYS[2]))} end
redis.call('HSET', KEYS[1], 'last_acknowledged_sequence', seq, 'last_acknowledged_message_id', ARGV[3],
  'updated_at', ARGV[5])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', seq)
-- Buffered frames up to the ack are no longer needed; the list is in sequence order.
while true do
  local head = redis.call('LINDEX', KEYS[3], 0)
  if not head then break end
  local head_seq = tonumber(string.match(head, '^(%d+)|'))
  if head_seq == nil or head_seq > seq then break end
  redis.call('LPOP', KEYS[3])
end
expire_all(ARGV[4])
return {'ok', tostring(seq), tostring(redis.call('ZCARD', KEYS[2]))}
"""
)

_BUFFER = (
    _EXPIRE_ALL
    + """
-- ARGV: sequence, frame_json, cap, ttl
if redis.call('EXISTS', KEYS[1]) == 0 then return -1 end
local acked = tonumber(redis.call('HGET', KEYS[1], 'last_acknowledged_sequence') or '0')
if tonumber(ARGV[1]) <= acked then return -2 end
redis.call('RPUSH', KEYS[3], ARGV[1] .. '|' .. ARGV[2])
redis.call('LTRIM', KEYS[3], -tonumber(ARGV[3]), -1)
expire_all(ARGV[4])
return redis.call('LLEN', KEYS[3])
"""
)

_DRAIN = """
local items = redis.call('LRANGE', KEYS[3], 0, -1)
redis.call('DEL', KEYS[3])
return items
"""

_HEARTBEAT = (
    _EXPIRE_ALL
    + """
-- ARGV: role, connection_id, now, now_iso, ttl
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], ARGV[1] .. '_connection_id') ~= ARGV[2] then return 'stale' end
redis.call('HSET', KEYS[1], 'last_heartbeat', ARGV[3], 'last_heartbeat_at', ARGV[4])
expire_all(ARGV[5])
return redis.call('HGET', KEYS[1], 'state')
"""
)

_DISCONNECT = (
    _EXPIRE_ALL
    + """
-- ARGV: role, connection_id, clean, now_iso, ttl
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], ARGV[1] .. '_connection_id') ~= ARGV[2] then return 'stale' end
redis.call('HSET', KEYS[1], ARGV[1] .. '_state', 'disconnected', 'updated_at', ARGV[4])
local state = redis.call('HGET', KEYS[1], 'state')
if ARGV[1] == 'customer' and ARGV[3] == '0' and state ~= 'closed' then
  redis.call('HSET', KEYS[1], 'state', 'reconnecting')
  state = 'reconnecting'
end
expire_all(ARGV[5])
return state
"""
)

_CLOSE = (
    _EXPIRE_ALL
    + """
-- ARGV: ttl, now_iso
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
redis.call('HSET', KEYS[1], 'state', 'closed', 'updated_at', ARGV[2])
expire_all(ARGV[1])
return 1
"""
)


class LiveSessionUnavailable(Exception):
    """Redis could not be reached."""


@dataclass(frozen=True)
class Claim:
    generation: int
    previous_state: str
    previous_owner_pod: str
    existed: bool
    state: str

    @property
    def handover(self) -> bool:
        return self.state == STATE_HANDING_OVER


@dataclass(frozen=True)
class AckResult:
    status: str  # ok, duplicate, beyond, stale, missing
    last_acknowledged_sequence: int
    unacknowledged: int


@dataclass(frozen=True)
class LiveSessionState:
    tenant_id: str
    conversation_id: str
    state: str
    owner_pod: str
    owner_generation: int
    previous_owner_pod: str
    customer_state: str
    customer_id: str
    agent_state: str
    agent_id: str
    last_acknowledged_sequence: int
    last_acknowledged_message_id: str
    last_delivered_sequence: int
    last_heartbeat: float
    unacknowledged_message_ids: list[str] = field(default_factory=list)
    pending_count: int = 0
    created_at: str = ""
    updated_at: str = ""


def _now() -> tuple[str, str]:
    return str(time.time()), utcnow().isoformat().replace("+00:00", "Z")


class LiveSessionStore:
    def __init__(
        self,
        redis,
        *,
        ttl_seconds: int = 3600,
        closed_ttl_seconds: int = 300,
        pending_max: int = 200,
        unacked_max: int = 1000,
    ) -> None:
        self.redis = redis
        self.ttl = ttl_seconds
        self.closed_ttl = closed_ttl_seconds
        self.pending_max = pending_max
        self.unacked_max = unacked_max

    @staticmethod
    def keys(tenant_id: str, conversation_id: str) -> list[str]:
        tag = f"eh:{{{tenant_id}:{conversation_id}}}:live"
        return [tag, f"{tag}:unacked", f"{tag}:pending"]

    async def _eval(self, script: str, tenant_id: str, conversation_id: str, *args):
        try:
            return await self.redis.eval(script, 3, *self.keys(tenant_id, conversation_id), *args)
        except UNAVAILABLE as exc:
            raise LiveSessionUnavailable(str(exc)) from exc

    async def claim(
        self, tenant_id: str, conversation_id: str, *, role: str, pod: str, connection_id: str, participant_id: str
    ) -> Claim:
        """Register a connection. A customer connection takes ownership (generation + 1)."""
        now, now_iso = _now()
        result = await self._eval(
            _CLAIM, tenant_id, conversation_id,
            role, pod, connection_id, now, now_iso, self.ttl, tenant_id, conversation_id, participant_id,
        )  # fmt: skip
        return Claim(int(result[0]), result[1], result[2], result[3] == "1", result[4])

    async def activate(self, tenant_id: str, conversation_id: str, generation: int) -> str:
        """After replay: handing_over or reconnecting becomes active (owner only)."""
        return await self._eval(_ACTIVATE, tenant_id, conversation_id, generation, self.ttl)

    async def record_delivered(
        self, tenant_id: str, conversation_id: str, generation: int, sequence: int, message_id: str
    ) -> str:
        """A message was sent to the customer. Returns ok, stale (superseded) or missing."""
        result = await self._eval(
            _DELIVERED, tenant_id, conversation_id,
            generation, sequence, message_id, self.ttl, self.unacked_max, _now()[1],
        )  # fmt: skip
        return result[0]

    async def acknowledge(
        self, tenant_id: str, conversation_id: str, generation: int, sequence: int, message_id: str = ""
    ) -> AckResult:
        """Move the cursor forward atomically. Duplicates and acks beyond what was delivered change nothing."""
        result = await self._eval(
            _ACK, tenant_id, conversation_id, generation, sequence, message_id, self.ttl, _now()[1]
        )
        return AckResult(result[0], int(result[1]), int(result[2]))

    async def buffer(self, tenant_id: str, conversation_id: str, sequence: int, frame: dict) -> int:
        """Keep a frame that could not be sent. Returns the buffer length, -1 if no session,
        -2 if the frame is already acknowledged. Oldest entries are dropped beyond pending_max."""
        return int(
            await self._eval(
                _BUFFER, tenant_id, conversation_id, sequence, json.dumps(frame), self.pending_max, self.ttl
            )
        )

    async def drain(self, tenant_id: str, conversation_id: str) -> list[tuple[int, dict]]:
        """Take every buffered frame, in sequence order, and empty the buffer."""
        items = await self._eval(_DRAIN, tenant_id, conversation_id)
        out = []
        for item in items:
            sequence, _, body = item.partition("|")
            out.append((int(sequence), json.loads(body)))
        return out

    async def heartbeat(self, tenant_id: str, conversation_id: str, *, role: str, connection_id: str) -> str:
        """Refresh the heartbeat and TTL. Returns the session state, stale or missing."""
        now, now_iso = _now()
        return await self._eval(_HEARTBEAT, tenant_id, conversation_id, role, connection_id, now, now_iso, self.ttl)

    async def disconnect(
        self, tenant_id: str, conversation_id: str, *, role: str, connection_id: str, clean: bool
    ) -> str:
        """Mark a participant disconnected. An unexpected customer drop sets reconnecting."""
        return await self._eval(
            _DISCONNECT, tenant_id, conversation_id, role, connection_id, "1" if clean else "0", _now()[1], self.ttl
        )

    async def close(self, tenant_id: str, conversation_id: str) -> bool:
        """The conversation ended. The keys expire after closed_ttl_seconds."""
        return bool(await self._eval(_CLOSE, tenant_id, conversation_id, self.closed_ttl, _now()[1]))

    async def get(self, tenant_id: str, conversation_id: str) -> LiveSessionState | None:
        """Session lookup (for example after a reconnect). None if it does not exist or expired."""
        main, unacked, pending = self.keys(tenant_id, conversation_id)
        try:
            raw = await self.redis.hgetall(main)
            if not raw:
                return None
            ids = await self.redis.zrange(unacked, 0, -1)
            pending_count = await self.redis.llen(pending)
        except UNAVAILABLE as exc:
            raise LiveSessionUnavailable(str(exc)) from exc
        if raw.get("tenant_id") != tenant_id:
            return None  # defence in depth: the tenant is already part of the key
        return LiveSessionState(
            tenant_id=raw["tenant_id"],
            conversation_id=raw["conversation_id"],
            state=raw.get("state", STATE_ACTIVE),
            owner_pod=raw.get("owner_pod", ""),
            owner_generation=int(raw.get("owner_generation", 0)),
            previous_owner_pod=raw.get("previous_owner_pod", ""),
            customer_state=raw.get("customer_state", "disconnected"),
            customer_id=raw.get("customer_id", ""),
            agent_state=raw.get("agent_state", "disconnected"),
            agent_id=raw.get("agent_id", ""),
            last_acknowledged_sequence=int(raw.get("last_acknowledged_sequence", 0)),
            last_acknowledged_message_id=raw.get("last_acknowledged_message_id", ""),
            last_delivered_sequence=int(raw.get("last_delivered_sequence", 0)),
            last_heartbeat=float(raw.get("last_heartbeat", 0)),
            unacknowledged_message_ids=list(ids),
            pending_count=int(pending_count),
            created_at=raw.get("created_at", ""),
            updated_at=raw.get("updated_at", ""),
        )


class LiveSessionTracker:
    """One connection's view of the session. Redis problems are logged, never fatal to chat:
    the durable log and ChatCore's own Redis session still deliver and replay messages."""

    def __init__(
        self,
        store: LiveSessionStore,
        tenant_id: str,
        conversation_id: str,
        *,
        role: str,
        pod: str,
        connection_id: str,
        participant_id: str,
        heartbeat_interval: float = 10.0,
    ) -> None:
        self.store = store
        self.tenant_id = tenant_id
        self.conversation_id = conversation_id
        self.role = role
        self.pod = pod
        self.connection_id = connection_id
        self.participant_id = participant_id
        self.heartbeat_interval = heartbeat_interval
        self.generation = 0
        self.available = True
        self.superseded = False
        self._last_heartbeat = 0.0

    @property
    def owns_cursor(self) -> bool:
        return self.role == ROLE_CUSTOMER and self.available and not self.superseded and self.generation > 0

    def _unavailable(self, action: str) -> None:
        if self.available:
            log.warning("live session state unavailable", extra={"action": action,
                        "conversation_id": self.conversation_id})  # fmt: skip
        self.available = False

    async def claim(self) -> Claim | None:
        try:
            claim = await self.store.claim(
                self.tenant_id, self.conversation_id, role=self.role, pod=self.pod,
                connection_id=self.connection_id, participant_id=self.participant_id,
            )  # fmt: skip
        except LiveSessionUnavailable:
            self._unavailable("claim")
            return None
        self.available = True
        if self.role == ROLE_CUSTOMER:
            self.generation = claim.generation
        self._last_heartbeat = time.monotonic()
        log.info(
            "live session claimed",
            extra={"conversation_id": self.conversation_id, "role": self.role, "generation": claim.generation,
                   "state": claim.state, "previous_owner_pod": claim.previous_owner_pod},
        )  # fmt: skip
        return claim

    async def activate(self) -> None:
        if self.owns_cursor:
            try:
                await self.store.activate(self.tenant_id, self.conversation_id, self.generation)
            except LiveSessionUnavailable:
                self._unavailable("activate")

    async def delivered(self, sequence: int, message_id: str) -> None:
        if not self.owns_cursor:
            return
        try:
            status = await self.store.record_delivered(
                self.tenant_id, self.conversation_id, self.generation, sequence, message_id
            )
        except LiveSessionUnavailable:
            self._unavailable("delivered")
            return
        if status == "stale":
            self.superseded = True

    async def acknowledge(self, sequence: int, message_id: str) -> AckResult | None:
        if not self.owns_cursor:
            return None
        try:
            result = await self.store.acknowledge(
                self.tenant_id, self.conversation_id, self.generation, sequence, message_id
            )
        except LiveSessionUnavailable:
            self._unavailable("acknowledge")
            return None
        if result.status == "stale":
            self.superseded = True
        return result

    async def buffer(self, sequence: int, frame: dict) -> None:
        if self.role != ROLE_CUSTOMER or not self.available:
            return
        try:
            await self.store.buffer(self.tenant_id, self.conversation_id, sequence, frame)
        except LiveSessionUnavailable:
            self._unavailable("buffer")

    async def drain(self) -> list[tuple[int, dict]]:
        if not self.owns_cursor:
            return []
        try:
            return await self.store.drain(self.tenant_id, self.conversation_id)
        except LiveSessionUnavailable:
            self._unavailable("drain")
            return []

    async def heartbeat(self, *, force: bool = False) -> None:
        """Refresh at most once per heartbeat_interval, unless forced."""
        if not force and time.monotonic() - self._last_heartbeat < self.heartbeat_interval:
            return
        self._last_heartbeat = time.monotonic()
        try:
            status = await self.store.heartbeat(
                self.tenant_id, self.conversation_id, role=self.role, connection_id=self.connection_id
            )
        except LiveSessionUnavailable:
            self._unavailable("heartbeat")
            return
        self.available = True
        if status == "stale":
            self.superseded = True

    async def disconnect(self, *, clean: bool) -> None:
        try:
            await self.store.disconnect(
                self.tenant_id, self.conversation_id, role=self.role, connection_id=self.connection_id, clean=clean
            )
        except LiveSessionUnavailable:
            self._unavailable("disconnect")

    async def close(self) -> None:
        try:
            await self.store.close(self.tenant_id, self.conversation_id)
        except LiveSessionUnavailable:
            self._unavailable("close")
