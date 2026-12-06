"""Kafka-based replay and idempotent recovery for live chat.

``chat.conversation-events`` -> ConversationEventConsumer -> chat_conversation_events (PostgreSQL)
-> KafkaReplay -> missing messages, in sequence order, to a reconnecting socket.

- **Consumer group** ``chat-conversation-events``: one group across all chat pods, so each
  record is stored once. The runner (engagehub_common.messaging.consumer) commits offsets
  only after the handler succeeded or the record was dead-lettered.
- **Idempotency**: the event ID is checked in Redis first (``eh:dedupe:<group>:<event_id>``);
  the table's unique constraints on ``(tenant_id, conversation_id, sequence_number)``,
  ``event_id`` and ``message_id`` make a redelivery a no-op even without Redis.
- **Out of order**: records are stored by sequence number whatever order they arrive in.
  Replay returns only the contiguous run after the cursor, so a message is never shown
  after a gap that is still being filled. A record that claims a sequence number already
  held by a different message is a conflict: it is dead-lettered, never overwritten.
- **Retries**: database outages are retried until they clear (no dead-lettering); other
  failures are retried with backoff, then sent to ``chat.conversation-events.dlq``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from engagehub_common.conversation_events import ConversationEvent
from engagehub_common.events import EventEnvelope
from engagehub_common.messaging.bus import Record
from engagehub_common.messaging.consumer import NonRetryableError
from sqlalchemy import and_, or_, select

from app.live_session import LiveSessionStore, LiveSessionUnavailable
from app.live_snapshots import LiveSnapshotTable
from app.recovery_observability import COMMITTED, DEDUPLICATED, recovery_log, span
from app.replies.models import ConversationEventRecord

log = logging.getLogger(__name__)

CONSUMER_GROUP = "chat-conversation-events"


class SequenceConflict(Exception):
    """Another message already holds this sequence number (or this ID): never overwrite."""


class ConversationEventStore:
    def __init__(self, db) -> None:
        self.db = db

    async def add(self, event: ConversationEvent, record: Record | None = None) -> str:
        """Store one event. Returns ``stored`` or ``duplicate``; raises SequenceConflict."""
        values = {
            "event_id": event.event_id,
            "tenant_id": event.tenant_id,
            "conversation_id": event.conversation_id,
            "sequence_number": event.sequence_number,
            "message_id": event.message_id,
            "client_message_id": event.client_message_id,
            "event_type": event.event_type.value,
            "producer_id": event.producer_id,
            "body": event.model_dump_json(),
            "kafka_partition": record.partition if record else -1,
            "kafka_offset": record.offset if record else -1,
        }
        with span("postgres.message_commit", tenant_id=event.tenant_id, conversation_id=event.conversation_id,
                  sequence_number=event.sequence_number, event_id=event.event_id,
                  table="chat_conversation_events") as current:  # fmt: skip
            status = await self._insert(event, values)
            current.set_attribute("engagehub.outcome", status)
        if status == "stored":
            COMMITTED.labels("replay_store").inc()
        else:
            DEDUPLICATED.labels("replay_store").inc()
        return status

    async def _insert(self, event: ConversationEvent, values: dict) -> str:
        async with self.db.session() as session:
            if await self._check_existing(session, event):
                return "duplicate"
            if await self.db.insert_ignore(session, ConversationEventRecord, values):
                return "stored"
            # Lost a race with a concurrent insert of the same or a conflicting record.
            if await self._check_existing(session, event):
                return "duplicate"
        raise SequenceConflict(f"could not store {event.idempotency_key}")

    async def _check_existing(self, session, event: ConversationEvent) -> bool:
        rows = (
            await session.execute(
                select(ConversationEventRecord).where(
                    or_(
                        and_(
                            ConversationEventRecord.tenant_id == event.tenant_id,
                            ConversationEventRecord.conversation_id == event.conversation_id,
                            ConversationEventRecord.sequence_number == event.sequence_number,
                        ),
                        ConversationEventRecord.message_id == event.message_id,
                        ConversationEventRecord.event_id == event.event_id,
                    )
                )
            )
        ).scalars()
        found = False
        for row in rows:
            same = (row.tenant_id, row.conversation_id, row.sequence_number, row.message_id) == (
                event.tenant_id,
                event.conversation_id,
                event.sequence_number,
                event.message_id,
            )
            if not same:
                raise SequenceConflict(
                    f"{event.idempotency_key} (message {event.message_id}) conflicts with stored "
                    f"{row.tenant_id}:{row.conversation_id}:{row.sequence_number} (message {row.message_id})"
                )
            found = True
        return found

    async def after(
        self, tenant_id: str, conversation_id: str, after_sequence: int, limit: int = 1000
    ) -> list[ConversationEvent]:
        """Stored events above ``after_sequence``, in sequence order (gaps included)."""
        async with self.db.session() as session:
            rows = (
                await session.execute(
                    select(ConversationEventRecord.body)
                    .where(ConversationEventRecord.tenant_id == tenant_id)
                    .where(ConversationEventRecord.conversation_id == conversation_id)
                    .where(ConversationEventRecord.sequence_number > after_sequence)
                    .order_by(ConversationEventRecord.sequence_number)
                    .limit(limit)
                )
            ).scalars()
            return [ConversationEvent.model_validate_json(body) for body in rows]

    async def envelopes_after(self, tenant_id: str, conversation_id: str, after_sequence: int) -> list[EventEnvelope]:
        """The same events as chat.messages envelopes, for ChatCore's replay."""
        return [e.to_envelope() for e in await self.after(tenant_id, conversation_id, after_sequence)]


def contiguous(events: list[ConversationEvent], after_sequence: int) -> list[ConversationEvent]:
    """The run after ``after_sequence`` with no gap: replay stops before a missing number."""
    out = []
    expected = after_sequence + 1
    for event in sorted(events, key=lambda e: e.sequence_number):
        if event.sequence_number < expected:
            continue
        if event.sequence_number != expected:
            break
        out.append(event)
        expected += 1
    return out


class ConversationEventConsumer:
    def __init__(self, store: ConversationEventStore) -> None:
        self.store = store

    async def handle(self, event: ConversationEvent, record: Record) -> None:
        try:
            status = await self.store.add(event, record)
        except SequenceConflict as exc:
            recovery_log(
                log, "conversation event conflicts with the stored sequence", level=logging.ERROR,
                tenant_id=event.tenant_id, conversation_id=event.conversation_id, pod_id=event.producer_id,
                sequence_number=event.sequence_number, event_id=event.event_id, recovery_state="replay_store",
                error_code="sequence_conflict", message_id=event.message_id,
            )  # fmt: skip
            raise NonRetryableError(str(exc)) from exc
        recovery_log(
            log, "conversation event stored" if status == "stored" else "duplicate conversation event ignored",
            tenant_id=event.tenant_id, conversation_id=event.conversation_id, pod_id=event.producer_id,
            sequence_number=event.sequence_number, event_id=event.event_id, recovery_state="replay_store",
            error_code=None if status == "stored" else "duplicate", message_id=event.message_id,
            kafka_partition=record.partition, kafka_offset=record.offset,
        )  # fmt: skip


@dataclass(frozen=True)
class ReplayCursor:
    sequence: int
    source: str  # redis, kafka_snapshot or none


class KafkaReplay:
    """Replay after a cursor: read the cursor, fetch what is missing, return it in order."""

    def __init__(
        self,
        store: ConversationEventStore,
        live_sessions: LiveSessionStore | None = None,
        snapshots: LiveSnapshotTable | None = None,
    ) -> None:
        self.store = store
        self.live_sessions = live_sessions
        self.snapshots = snapshots

    async def cursor(self, tenant_id: str, conversation_id: str) -> ReplayCursor:
        """The customer's last acknowledged sequence: the Redis live session first, then the
        latest snapshot from the compacted chat.live-session-state topic. The higher wins,
        since acknowledgements only move forward."""
        best = ReplayCursor(0, "none")
        if self.live_sessions is not None:
            try:
                state = await self.live_sessions.get(tenant_id, conversation_id)
            except LiveSessionUnavailable:
                state = None
            if state is not None:
                best = ReplayCursor(state.last_acknowledged_sequence, "redis")
        if self.snapshots is not None:
            snapshot = self.snapshots.get(tenant_id, conversation_id)
            if snapshot is not None and snapshot.last_acknowledged_sequence > best.sequence:
                best = ReplayCursor(snapshot.last_acknowledged_sequence, "kafka_snapshot")
        return best

    async def missing_after(self, tenant_id: str, conversation_id: str, after_sequence: int) -> list[ConversationEvent]:
        return contiguous(await self.store.after(tenant_id, conversation_id, after_sequence), after_sequence)

    async def replay(
        self, tenant_id: str, conversation_id: str, after_sequence: int | None = None
    ) -> tuple[ReplayCursor, list[ConversationEvent]]:
        cursor = await self.cursor(tenant_id, conversation_id)
        if after_sequence is not None:
            cursor = ReplayCursor(after_sequence, "client")
        return cursor, await self.missing_after(tenant_id, conversation_id, cursor.sequence)
