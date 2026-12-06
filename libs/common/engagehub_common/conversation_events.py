"""The ``chat.conversation-events`` contract: one record per accepted chat message.

``chat.messages`` carries the platform's :class:`EventEnvelope`, whose schema forbids
unknown fields, so adding fields to it would break consumers still running the previous
version during a rolling update. The full idempotency contract for live chat therefore
lives on its own topic, published by :class:`ConversationLog` next to ``chat.messages``.

Every record carries the tenant and conversation, its identities (``event_id``,
``message_id``, ``client_message_id``), its place in the conversation
(``sequence_number``), who published it (``producer_id``) and when (``timestamp``).
The record key is ``"<tenant_id>:<conversation_id>"``, so one conversation stays in one
partition. Consumers ignore unknown fields, so fields can be added later.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from engagehub_common.events import MESSAGE_EVENT_TYPES, EventEnvelope, EventType

CONVERSATION_EVENT_SCHEMA_VERSION = 1


class ConversationEvent(BaseModel):
    model_config = ConfigDict(extra="ignore")

    schema_version: int = CONVERSATION_EVENT_SCHEMA_VERSION
    event_id: str = Field(min_length=1)  # the chat.messages event ID: one logical event, two topics
    event_type: EventType
    tenant_id: str = Field(min_length=1)
    conversation_id: str = Field(min_length=1)
    customer_id: str = Field(min_length=1)
    message_id: str = Field(min_length=1)
    client_message_id: str | None = None  # the sender's idempotency key; None for agent and system messages
    sequence_number: int = Field(ge=1)
    producer_id: str = Field(min_length=1)  # the pod that published the record
    producer_service: str = Field(min_length=1)
    correlation_id: str = Field(min_length=1)
    timestamp: datetime
    payload: dict[str, Any]  # text, sender and metadata, as on chat.messages

    @field_validator("event_type")
    @classmethod
    def _message_types_only(cls, value: EventType) -> EventType:
        if value not in MESSAGE_EVENT_TYPES:
            raise ValueError(f"{value} is not a chat message event")
        return value

    @field_validator("timestamp")
    @classmethod
    def _aware(cls, value: datetime) -> datetime:
        return value if value.tzinfo else value.replace(tzinfo=UTC)

    @property
    def key(self) -> bytes:
        return f"{self.tenant_id}:{self.conversation_id}".encode()

    @property
    def idempotency_key(self) -> str:
        """Identifies the message in its conversation, however often the record is delivered."""
        return f"{self.tenant_id}:{self.conversation_id}:{self.sequence_number}"

    @classmethod
    def from_envelope(cls, event: EventEnvelope, producer_id: str) -> ConversationEvent:
        client_message_id = event.payload.get("client_message_id")
        return cls(
            event_id=event.event_id,
            event_type=event.event_type,
            tenant_id=event.tenant_id,
            conversation_id=event.conversation_id,
            customer_id=event.customer_id,
            message_id=event.message_id,
            client_message_id=client_message_id if isinstance(client_message_id, str) else None,
            sequence_number=event.sequence_number,
            producer_id=producer_id,
            producer_service=event.producer_service,
            correlation_id=event.correlation_id,
            timestamp=event.timestamp,
            payload=event.payload,
        )

    def to_envelope(self) -> EventEnvelope:
        """The chat.messages form, for code that replays envelopes."""
        return EventEnvelope(
            event_id=self.event_id,
            event_type=self.event_type,
            conversation_id=self.conversation_id,
            tenant_id=self.tenant_id,
            customer_id=self.customer_id,
            message_id=self.message_id,
            sequence_number=self.sequence_number,
            correlation_id=self.correlation_id,
            timestamp=self.timestamp,
            producer_service=self.producer_service,
            payload=self.payload,
        )

    def to_bytes(self) -> bytes:
        return self.model_dump_json().encode()

    @classmethod
    def parse(cls, raw: bytes) -> ConversationEvent:
        return cls.model_validate_json(raw)
