"""Redis-backed distributed session state for live conversations, with ownership fencing.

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

Ownership and fencing (docs/session-handover.md has the state machine):

- One pod owns a conversation at a time, holding a short lease
  (owner_lease_expires_at). The lease is renewed by the customer's own activity
  and released when the customer disconnects.
- A pod may claim the conversation only if it has no owner, the owner released
  it, the lease expired, or it is already the owner. Otherwise the claim is
  refused as busy: two pods never own the same conversation at once.
- Each claim increments owner_generation, the fencing token. Every write carries
  the writer's generation and is refused ("stale") if it is not current, so an
  old owner that lost its lease, for example during a network delay, cannot
  change anything once another pod has claimed the conversation.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field

from engagehub_common.events import utcnow
from redis.exceptions import RedisError

from app.live_metrics import LIVE_CLAIMS, LIVE_HANDOVERS, LIVE_OWNER_GAP, LIVE_STALE_REJECTIONS
from app.recovery_observability import HANDOVER_STARTED, STALE_OWNER_REJECTED, recovery_log, span

log = logging.getLogger(__name__)

UNAVAILABLE = (RedisError, OSError, TimeoutError)

STATE_ACTIVE = "active"
STATE_RECONNECTING = "reconnecting"
STATE_HANDOVER_STARTED = "handover_started"
STATE_HANDOVER_COMPLETED = "handover_completed"
STATE_RECOVERY_FAILED = "recovery_failed"
STATE_CLOSED = "closed"
STATES = (
    STATE_ACTIVE,
    STATE_RECONNECTING,
    STATE_HANDOVER_STARTED,
    STATE_HANDOVER_COMPLETED,
    STATE_RECOVERY_FAILED,
    STATE_CLOSED,
)

ROLE_CUSTOMER = "customer"
ROLE_AGENT = "agent"

HANDOVER_FIELDS = (
    "handover_from_pod", "handover_to_pod", "handover_from_generation", "handover_to_generation",
    "handover_reason", "handover_started_at", "handover_completed_at", "handover_error",
)  # fmt: skip

# KEYS[1] = live hash, KEYS[2] = unacked sorted set, KEYS[3] = pending list (same slot)
_EXPIRE_ALL = """
local function expire_all(ttl)
  for i = 1, 3 do redis.call('EXPIRE', KEYS[i], ttl) end
end
"""

_CLAIM = (
    _EXPIRE_ALL
    + """
-- ARGV: role, pod, connection_id, now, now_iso, ttl, tenant, conversation, participant, lease_seconds
local existed = redis.call('EXISTS', KEYS[1])
if existed == 0 then
  redis.call('HSET', KEYS[1], 'tenant_id', ARGV[7], 'conversation_id', ARGV[8], 'created_at', ARGV[5],
    'owner_pod', '', 'owner_generation', 0, 'owner_lease_expires_at', 0, 'state', 'active',
    'last_acknowledged_sequence', 0, 'last_delivered_sequence', 0, 'customer_state', 'disconnected',
    'agent_state', 'disconnected')
end
local now = tonumber(ARGV[4])
-- The owner's own last sign of life (agents also update last_heartbeat).
local previous_heartbeat = redis.call('HGET', KEYS[1], 'owner_heartbeat') or '0'
local acked = redis.call('HGET', KEYS[1], 'last_acknowledged_sequence') or '0'
local state = redis.call('HGET', KEYS[1], 'state')
local owner = redis.call('HGET', KEYS[1], 'owner_pod') or ''
local generation = tonumber(redis.call('HGET', KEYS[1], 'owner_generation') or '0')
local lease = tonumber(redis.call('HGET', KEYS[1], 'owner_lease_expires_at') or '0')
local new_state = state
local reason = ''
if ARGV[1] == 'customer' then
  -- Another pod holds a live lease: refuse, so two pods never own the conversation.
  if state ~= 'closed' and owner ~= '' and owner ~= ARGV[2] and lease > now then
    return {'busy', tostring(generation), state, owner, tostring(math.ceil((lease - now) * 1000)),
      tostring(existed), state, '', previous_heartbeat, acked}
  end
  generation = generation + 1
  if state ~= 'closed' then
    if owner ~= '' and owner ~= ARGV[2] then
      if state == 'recovery_failed' then reason = 'recovery_retry'
      elseif lease == 0 then reason = 'released'
      else reason = 'lease_expired' end
      new_state = 'handover_started'
      redis.call('HSET', KEYS[1], 'handover_from_pod', owner, 'handover_to_pod', ARGV[2],
        'handover_from_generation', generation - 1, 'handover_to_generation', generation,
        'handover_reason', reason, 'handover_started_at', ARGV[5], 'handover_completed_at', '',
        'handover_error', '')
    elseif state == 'reconnecting' or state == 'recovery_failed' then new_state = state
    else new_state = 'active' end
  end
  redis.call('HSET', KEYS[1], 'owner_pod', ARGV[2], 'owner_generation', generation,
    'owner_lease_expires_at', now + tonumber(ARGV[10]), 'previous_owner_pod', owner,
    'customer_state', 'connected', 'customer_connection_id', ARGV[3], 'customer_pod', ARGV[2],
    'customer_id', ARGV[9], 'state', new_state, 'owner_heartbeat', ARGV[4])
else
  redis.call('HSET', KEYS[1], 'agent_state', 'connected', 'agent_connection_id', ARGV[3],
    'agent_pod', ARGV[2], 'agent_id', ARGV[9])
end
redis.call('HSET', KEYS[1], 'last_heartbeat', ARGV[4], 'last_heartbeat_at', ARGV[5], 'updated_at', ARGV[5])
expire_all(ARGV[6])
return {'claimed', tostring(generation), state, owner, '0', tostring(existed), new_state, reason, previous_heartbeat,
  acked}
"""
)

_COMPLETE = (
    _EXPIRE_ALL
    + """
-- ARGV: generation, ttl, now_iso. After the replay succeeded.
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[1] then return 'stale' end
local state = redis.call('HGET', KEYS[1], 'state')
if state == 'handover_started' then
  state = 'handover_completed'
  redis.call('HSET', KEYS[1], 'state', state, 'handover_completed_at', ARGV[3])
elseif state == 'reconnecting' or state == 'recovery_failed' then
  state = 'active'
  redis.call('HSET', KEYS[1], 'state', state)
end
expire_all(ARGV[2])
return state
"""
)

_FAIL = (
    _EXPIRE_ALL
    + """
-- ARGV: generation, error, ttl, now_iso. Recovery did not complete: give the lease up for a retry.
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[1] then return 'stale' end
redis.call('HSET', KEYS[1], 'state', 'recovery_failed', 'handover_error', ARGV[2],
  'owner_lease_expires_at', 0, 'updated_at', ARGV[4])
expire_all(ARGV[3])
return 'recovery_failed'
"""
)

_VERIFY = """
-- ARGV: generation. Is this generation still the owner? (checked before committing a message)
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[1] then return 'stale' end
if redis.call('HGET', KEYS[1], 'state') == 'closed' then return 'closed' end
return 'ok'
"""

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
-- ARGV: role, connection_id, now, now_iso, ttl, generation, lease_seconds
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], ARGV[1] .. '_connection_id') ~= ARGV[2] then return 'stale' end
if ARGV[1] == 'customer' then
  if redis.call('HGET', KEYS[1], 'owner_generation') ~= ARGV[6] then return 'stale' end
  -- The owner's lease lives as long as its customer is active.
  redis.call('HSET', KEYS[1], 'owner_lease_expires_at', tonumber(ARGV[3]) + tonumber(ARGV[7]),
    'owner_heartbeat', ARGV[3])
end
redis.call('HSET', KEYS[1], 'last_heartbeat', ARGV[3], 'last_heartbeat_at', ARGV[4])
expire_all(ARGV[5])
return redis.call('HGET', KEYS[1], 'state')
"""
)

_DISCONNECT = (
    _EXPIRE_ALL
    + """
-- ARGV: role, connection_id, clean, now_iso, ttl, generation
if redis.call('EXISTS', KEYS[1]) == 0 then return 'missing' end
if redis.call('HGET', KEYS[1], ARGV[1] .. '_connection_id') ~= ARGV[2] then return 'stale' end
redis.call('HSET', KEYS[1], ARGV[1] .. '_state', 'disconnected', 'updated_at', ARGV[4])
local state = redis.call('HGET', KEYS[1], 'state')
if ARGV[1] == 'customer' and redis.call('HGET', KEYS[1], 'owner_generation') == ARGV[6] then
  -- The owner lets go explicitly, so the customer's next connection can be claimed at once.
  redis.call('HSET', KEYS[1], 'owner_lease_expires_at', 0)
  if ARGV[3] == '0' and state ~= 'closed' then
    redis.call('HSET', KEYS[1], 'state', 'reconnecting')
    state = 'reconnecting'
  end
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
    status: str  # claimed or busy
    generation: int
    previous_state: str
    previous_owner_pod: str
    existed: bool
    state: str
    reason: str = ""  # for a handover: released, lease_expired or recovery_retry
    retry_after_ms: int = 0  # for busy: when the current owner's lease ends
    previous_heartbeat: float = 0.0  # Unix time of the last heartbeat before this claim
    last_acknowledged_sequence: int = 0  # the customer's cursor when the claim was made

    @property
    def claimed(self) -> bool:
        return self.status == "claimed"

    @property
    def handover(self) -> bool:
        return self.state == STATE_HANDOVER_STARTED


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
    owner_lease_expires_at: float = 0.0
    owner_heartbeat: float = 0.0
    handover: dict = field(default_factory=dict)
    unacknowledged_message_ids: list[str] = field(default_factory=list)
    pending_count: int = 0
    created_at: str = ""
    updated_at: str = ""


def _iso() -> str:
    return utcnow().isoformat().replace("+00:00", "Z")


class LiveSessionStore:
    def __init__(
        self,
        redis,
        *,
        ttl_seconds: int = 3600,
        closed_ttl_seconds: int = 300,
        pending_max: int = 200,
        unacked_max: int = 1000,
        lease_seconds: float = 15.0,
        clock=time.time,
    ) -> None:
        self.redis = redis
        self.ttl = ttl_seconds
        self.closed_ttl = closed_ttl_seconds
        self.pending_max = pending_max
        self.unacked_max = unacked_max
        self.lease_seconds = lease_seconds
        self.clock = clock  # injectable, so tests can move time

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
        """Register a connection. A customer connection asks for ownership: granted (with
        generation + 1 and a fresh lease) unless another pod holds a live lease."""
        result = await self._eval(
            _CLAIM, tenant_id, conversation_id,
            role, pod, connection_id, self.clock(), _iso(), self.ttl, tenant_id, conversation_id, participant_id,
            self.lease_seconds,
        )  # fmt: skip
        return Claim(
            status=result[0],
            generation=int(result[1]),
            previous_state=result[2],
            previous_owner_pod=result[3],
            retry_after_ms=int(result[4]),
            existed=result[5] == "1",
            state=result[6],
            reason=result[7],
            previous_heartbeat=float(result[8] or 0),
            last_acknowledged_sequence=int(result[9] or 0),
        )

    async def complete(self, tenant_id: str, conversation_id: str, generation: int) -> str:
        """The replay succeeded: handover_started becomes handover_completed; reconnecting
        and recovery_failed become active. Returns the state, or stale or missing."""
        return await self._eval(_COMPLETE, tenant_id, conversation_id, generation, self.ttl, _iso())

    async def activate(self, tenant_id: str, conversation_id: str, generation: int) -> str:
        """The earlier name of complete, kept for existing callers."""
        return await self.complete(tenant_id, conversation_id, generation)

    async def fail(self, tenant_id: str, conversation_id: str, generation: int, error: str) -> str:
        """Recovery failed: state recovery_failed, lease released so the next attempt can claim."""
        return await self._eval(_FAIL, tenant_id, conversation_id, generation, error[:500], self.ttl, _iso())

    async def verify(self, tenant_id: str, conversation_id: str, generation: int) -> str:
        """ok if this generation still owns the conversation; otherwise stale, closed or missing."""
        return await self._eval(_VERIFY, tenant_id, conversation_id, generation)

    async def record_delivered(
        self, tenant_id: str, conversation_id: str, generation: int, sequence: int, message_id: str
    ) -> str:
        """A message was sent to the customer. Returns ok, stale (superseded) or missing."""
        result = await self._eval(
            _DELIVERED, tenant_id, conversation_id,
            generation, sequence, message_id, self.ttl, self.unacked_max, _iso(),
        )  # fmt: skip
        return result[0]

    async def acknowledge(
        self, tenant_id: str, conversation_id: str, generation: int, sequence: int, message_id: str = ""
    ) -> AckResult:
        """Move the cursor forward atomically. Duplicates and acks beyond what was delivered change nothing."""
        with span("redis.cursor_update", conversation_id=conversation_id, sequence_number=sequence,
                  owner_generation=generation, cursor="live_session"):  # fmt: skip
            result = await self._eval(
                _ACK, tenant_id, conversation_id, generation, sequence, message_id, self.ttl, _iso()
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

    async def heartbeat(
        self, tenant_id: str, conversation_id: str, *, role: str, connection_id: str, generation: int = 0
    ) -> str:
        """Refresh the heartbeat and TTL; for the owning customer connection, renew the lease.
        Returns the session state, stale (superseded) or missing."""
        return await self._eval(
            _HEARTBEAT, tenant_id, conversation_id,
            role, connection_id, self.clock(), _iso(), self.ttl, generation, self.lease_seconds,
        )  # fmt: skip

    async def disconnect(
        self, tenant_id: str, conversation_id: str, *, role: str, connection_id: str, clean: bool, generation: int = 0
    ) -> str:
        """Mark a participant disconnected. The owning customer connection also releases the
        lease; an unexpected drop sets reconnecting."""
        return await self._eval(
            _DISCONNECT, tenant_id, conversation_id,
            role, connection_id, "1" if clean else "0", _iso(), self.ttl, generation,
        )  # fmt: skip

    async def close(self, tenant_id: str, conversation_id: str) -> bool:
        """The conversation ended. The keys expire after closed_ttl_seconds."""
        return bool(await self._eval(_CLOSE, tenant_id, conversation_id, self.closed_ttl, _iso()))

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
            owner_lease_expires_at=float(raw.get("owner_lease_expires_at", 0)),
            owner_heartbeat=float(raw.get("owner_heartbeat", 0)),
            handover={k.removeprefix("handover_"): raw[k] for k in HANDOVER_FIELDS if raw.get(k)},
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
        on_change=None,
    ) -> None:
        self.store = store
        # Called with (tenant_id, conversation_id) after a change worth snapshotting
        # (app/live_snapshots.py publishes it to the compacted chat.live-session-state topic).
        self.on_change = on_change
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
        self.released = False  # disconnected: no more heartbeats, which would renew a released lease
        # Local view of the cursor, for the chat_pending_messages gauge (no Redis read per scrape).
        self.delivered_through = 0
        self.acknowledged_through = 0
        self._last_heartbeat = 0.0

    @property
    def pending_messages(self) -> int:
        """Delivered to the customer through this connection but not acknowledged yet."""
        return max(0, self.delivered_through - self.acknowledged_through)

    def log(self, message: str, *, level: int = logging.INFO, **fields) -> None:
        recovery_log(log, message, level=level, tenant_id=self.tenant_id, conversation_id=self.conversation_id,
                     pod_id=self.pod, owner_generation=self.generation or None, role=self.role, **fields)  # fmt: skip

    @property
    def owns_cursor(self) -> bool:
        return self.role == ROLE_CUSTOMER and self.available and not self.superseded and self.generation > 0

    def _unavailable(self, action: str) -> None:
        if self.available:
            log.warning("live session state unavailable", extra={"action": action,
                        "conversation_id": self.conversation_id})  # fmt: skip
        self.available = False

    async def _changed(self) -> None:
        if self.on_change is None:
            return
        try:
            await self.on_change(self.tenant_id, self.conversation_id)
        except Exception:
            log.warning("live session change not published", exc_info=True)

    def _check(self, status: str, action: str) -> None:
        if status == "stale" and not self.superseded:
            self.superseded = True
            LIVE_STALE_REJECTIONS.labels(action).inc()
            STALE_OWNER_REJECTED.labels(action).inc()
            self.log("stale owner rejected", level=logging.WARNING, recovery_state="fenced",
                     error_code="stale_owner", action=action)  # fmt: skip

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
            LIVE_CLAIMS.labels(claim.status).inc()
        if self.role == ROLE_CUSTOMER and claim.claimed:
            self.generation = claim.generation
            self.acknowledged_through = self.delivered_through = claim.last_acknowledged_sequence
        if claim.handover:
            LIVE_HANDOVERS.labels(claim.reason, "started").inc()
            HANDOVER_STARTED.labels(claim.reason).inc()
            if claim.previous_heartbeat > 0:
                LIVE_OWNER_GAP.labels(claim.reason).observe(max(0.0, self.store.clock() - claim.previous_heartbeat))
        self._last_heartbeat = time.monotonic()
        if claim.handover:
            message, state = "conversation claimed by new pod", "handover_started"
        elif claim.claimed:
            message, state = "live session claimed", "claimed"
        else:
            message, state = "live session busy", "ownership_busy"
        self.log(
            message, level=logging.INFO if claim.claimed else logging.WARNING, recovery_state=state,
            error_code=None if claim.claimed else "ownership_busy",
            sequence_number=claim.last_acknowledged_sequence or None, status=claim.status, state=claim.state,
            previous_owner_pod=claim.previous_owner_pod, reason=claim.reason, generation=claim.generation,
        )  # fmt: skip
        return claim

    async def complete(self) -> str | None:
        if not self.owns_cursor:
            return None
        try:
            state = await self.store.complete(self.tenant_id, self.conversation_id, self.generation)
        except LiveSessionUnavailable:
            self._unavailable("complete")
            return None
        self._check(state, "complete")
        if not self.superseded:
            await self._changed()
        return state

    async def activate(self) -> None:
        await self.complete()

    async def fail(self, error: str) -> None:
        if not self.owns_cursor:
            return
        try:
            await self.store.fail(self.tenant_id, self.conversation_id, self.generation, error)
        except LiveSessionUnavailable:
            self._unavailable("fail")

    async def verify(self) -> bool:
        """Before a write: does this connection still own the conversation?

        If Redis cannot be reached the write is allowed. ChatCore's per-connection epoch,
        checked atomically when the message is reserved, still fences a superseded socket.
        """
        if self.superseded:
            return False
        if self.role != ROLE_CUSTOMER or not self.available or self.generation == 0:
            return True
        try:
            status = await self.store.verify(self.tenant_id, self.conversation_id, self.generation)
        except LiveSessionUnavailable:
            self._unavailable("verify")
            return True
        if status in ("stale", "missing"):
            self._check("stale", "verify")
        return not self.superseded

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
        self._check(status, "delivered")
        if status == "ok":
            self.delivered_through = max(self.delivered_through, sequence)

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
        self._check(result.status, "acknowledge")
        if result.status in ("ok", "duplicate"):
            self.acknowledged_through = max(self.acknowledged_through, result.last_acknowledged_sequence)
        if result.status == "ok":
            await self._changed()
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
        """Refresh at most once per heartbeat_interval, unless forced. Renews the owner's lease."""
        if (
            self.superseded
            or self.released
            or (not force and time.monotonic() - self._last_heartbeat < self.heartbeat_interval)
        ):
            return
        self._last_heartbeat = time.monotonic()
        try:
            status = await self.store.heartbeat(
                self.tenant_id, self.conversation_id, role=self.role, connection_id=self.connection_id,
                generation=self.generation,
            )  # fmt: skip
        except LiveSessionUnavailable:
            self._unavailable("heartbeat")
            return
        self.available = True
        self._check(status, "heartbeat")

    async def disconnect(self, *, clean: bool) -> None:
        if self.superseded:
            return  # a newer connection owns the session; leave its state alone
        self.released = True
        try:
            await self.store.disconnect(
                self.tenant_id, self.conversation_id, role=self.role, connection_id=self.connection_id, clean=clean,
                generation=self.generation,
            )  # fmt: skip
        except LiveSessionUnavailable:
            self._unavailable("disconnect")
            return
        await self._changed()

    async def close(self) -> None:
        try:
            await self.store.close(self.tenant_id, self.conversation_id)
        except LiveSessionUnavailable:
            self._unavailable("close")
            return
        await self._changed()
