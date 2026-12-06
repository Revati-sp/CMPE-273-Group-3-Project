"""Latest live-session snapshot per conversation on the compacted ``chat.live-session-state`` topic.

Redis holds the live session (app/live_session.py). After each change that matters for
recovery (a completed claim, an acknowledgement, a disconnect, a close) the pod publishes
the session's snapshot here, keyed ``"<tenant_id>:<conversation_id>"``. Compaction keeps
the newest record per key, so the topic is a durable copy of every conversation's cursor.

Every pod reads the topic from the beginning without a consumer group into a
:class:`LiveSnapshotTable`. When Redis has lost a session, replay still knows where the
customer's acknowledgements reached.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Literal

from engagehub_common.events import new_id
from engagehub_common.messaging.bus import EventProducer, PublishError, Record
from engagehub_common.telemetry import inject_headers
from engagehub_common.topics import LIVE_SESSION_STATE
from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.live_session import LiveSessionState, LiveSessionStore, LiveSessionUnavailable
from app.recovery_observability import span

log = logging.getLogger(__name__)


class LiveSessionSnapshot(BaseModel):
    model_config = ConfigDict(extra="ignore")

    event_id: str = Field(default_factory=new_id, min_length=1)
    event_type: Literal["LiveSessionSnapshot"] = "LiveSessionSnapshot"
    tenant_id: str = Field(min_length=1)
    conversation_id: str = Field(min_length=1)
    state: str
    owner_pod: str = ""
    owner_generation: int = Field(ge=0)
    last_acknowledged_sequence: int = Field(ge=0)
    last_acknowledged_message_id: str = ""
    last_delivered_sequence: int = Field(ge=0)
    producer_id: str = Field(min_length=1)
    correlation_id: str = Field(default_factory=new_id)
    timestamp: datetime

    @field_validator("timestamp")
    @classmethod
    def _aware(cls, value: datetime) -> datetime:
        return value if value.tzinfo else value.replace(tzinfo=UTC)

    @property
    def key(self) -> bytes:
        return f"{self.tenant_id}:{self.conversation_id}".encode()

    @property
    def order(self) -> tuple:
        """Acknowledgements only move forward, so they order snapshots even across a Redis
        reset (which restarts the owner generation). The timestamp breaks ties."""
        return (self.last_acknowledged_sequence, self.last_delivered_sequence, self.timestamp)

    @classmethod
    def from_state(cls, state: LiveSessionState, producer_id: str) -> LiveSessionSnapshot:
        return cls(
            tenant_id=state.tenant_id,
            conversation_id=state.conversation_id,
            state=state.state,
            owner_pod=state.owner_pod,
            owner_generation=state.owner_generation,
            last_acknowledged_sequence=state.last_acknowledged_sequence,
            last_acknowledged_message_id=state.last_acknowledged_message_id,
            last_delivered_sequence=state.last_delivered_sequence,
            producer_id=producer_id,
            timestamp=datetime.now(UTC),
        )

    @classmethod
    def parse(cls, raw: bytes) -> LiveSessionSnapshot:
        return cls.model_validate_json(raw)


class LiveSnapshotPublisher:
    def __init__(self, producer: EventProducer, producer_id: str, live_sessions: LiveSessionStore) -> None:
        self.producer = producer
        self.producer_id = producer_id
        self.live_sessions = live_sessions

    async def publish(self, state: LiveSessionState) -> bool:
        snapshot = LiveSessionSnapshot.from_state(state, self.producer_id)
        try:
            attributes = {
                "topic": LIVE_SESSION_STATE,
                "tenant_id": state.tenant_id,
                "conversation_id": state.conversation_id,
                "owner_generation": state.owner_generation,
            }
            with span("kafka.publish", **attributes) as current:
                current.set_attribute("messaging.system", "kafka")
                current.set_attribute("messaging.destination.name", LIVE_SESSION_STATE)
                await self.producer.publish_raw(
                    LIVE_SESSION_STATE,
                    snapshot.key,
                    snapshot.model_dump_json().encode(),
                    (("correlation_id", snapshot.correlation_id.encode()), *inject_headers()),
                )
        except PublishError:
            log.warning("live session snapshot not published", extra={"conversation_id": state.conversation_id})
            return False
        return True

    async def publish_current(self, tenant_id: str, conversation_id: str) -> bool:
        """Best effort: Redis holds the live copy, and the next change publishes again."""
        try:
            state = await self.live_sessions.get(tenant_id, conversation_id)
        except LiveSessionUnavailable:
            return False
        return state is not None and await self.publish(state)


class LiveSnapshotTable:
    """This pod's view of the compacted topic. An older snapshot never replaces a newer one,
    so a redelivered or reordered record cannot move a cursor backwards."""

    def __init__(self) -> None:
        self.latest: dict[tuple[str, str], LiveSessionSnapshot] = {}

    def get(self, tenant_id: str, conversation_id: str) -> LiveSessionSnapshot | None:
        return self.latest.get((tenant_id, conversation_id))

    def apply(self, snapshot: LiveSessionSnapshot) -> bool:
        key = (snapshot.tenant_id, snapshot.conversation_id)
        current = self.latest.get(key)
        if current is not None and current.order >= snapshot.order:
            if current.order > snapshot.order:
                log.info("stale live session snapshot ignored", extra={"conversation_id": snapshot.conversation_id})
            return False
        self.latest[key] = snapshot
        return True

    async def handle(self, snapshot: LiveSessionSnapshot, _record: Record) -> None:
        self.apply(snapshot)
