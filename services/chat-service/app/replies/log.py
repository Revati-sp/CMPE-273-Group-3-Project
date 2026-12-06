"""Append-only, sequenced message log in PostgreSQL."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime

from engagehub_common.db import Database
from engagehub_common.messaging.consumer import NonRetryableError
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from app.recovery_observability import COMMITTED, DEDUPLICATED, span
from app.replies.models import ChatConversation, ChatMessage
from app.replies.schemas import SequencedMessage

log = logging.getLogger(__name__)


class UnknownConversation(NonRetryableError):
    """The event names a conversation that was never registered: retrying cannot help."""


class MessageIdConflict(NonRetryableError):
    """The same message ID was already used in a different conversation."""


class InvalidMessage(NonRetryableError):
    """The message itself is malformed (for example an unknown event type)."""


class ConversationOwnedElsewhere(Exception):
    pass


# The kinds of message the log accepts, and the default for each sender type.
EVENT_TYPES = frozenset({"customer_message", "agent_message", "human_message", "system_message"})
EVENT_TYPE_FOR_SENDER = {
    "customer": "customer_message",
    "virtual_agent": "agent_message",
    "human_agent": "human_message",
    "system": "system_message",
}
MAX_CLIENT_MESSAGE_ID = 64


@dataclass(frozen=True)
class AppendResult:
    message: SequencedMessage
    duplicate: bool


@dataclass(frozen=True)
class LogEntry:
    """A full row of the log, as returned by MessageLog.messages_after."""

    tenant_id: str
    conversation_id: str
    sequence_number: int
    message_id: str
    client_message_id: str | None
    sender_id: str
    sender_type: str
    message_text: str
    event_type: str
    created_at: datetime
    timestamp: datetime


def _to_entry(row: ChatMessage) -> LogEntry:
    return LogEntry(
        tenant_id=row.tenant_id,
        conversation_id=row.conversation_id,
        sequence_number=row.sequence_number,
        message_id=row.message_id,
        client_message_id=row.client_message_id,
        sender_id=row.sender_id,
        sender_type=row.sender_type,
        message_text=row.content,
        event_type=row.event_type,
        created_at=row.created_at,
        timestamp=row.timestamp,
    )


def _to_message(row: ChatMessage) -> SequencedMessage:
    return SequencedMessage(
        message_id=row.message_id,
        conversation_id=row.conversation_id,
        sequence_number=row.sequence_number,
        sender_type=row.sender_type,
        sender_id=row.sender_id,
        sender_name=row.sender_name,
        content=row.content,
        timestamp=row.timestamp,
        correlation_id=row.correlation_id,
    )


class MessageLog:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def register(self, conversation_id: str, tenant_id: str, customer_id: str) -> tuple[ChatConversation, bool]:
        """Create the conversation, or return it if this customer already owns it."""
        async with self.db.session() as session:
            created = await self.db.insert_ignore(
                session,
                ChatConversation,
                {
                    "conversation_id": conversation_id,
                    "tenant_id": tenant_id,
                    "customer_id": customer_id,
                    "last_sequence": 0,
                },
            )
            row = await session.get(ChatConversation, conversation_id)
            if row.tenant_id != tenant_id or row.customer_id != customer_id:
                raise ConversationOwnedElsewhere(conversation_id)
            return row, created

    async def get_conversation(self, conversation_id: str) -> ChatConversation | None:
        async with self.db.session() as session:
            return await session.get(ChatConversation, conversation_id)

    async def append(
        self,
        *,
        conversation_id: str,
        message_id: str,
        sender_type: str,
        sender_id: str,
        sender_name: str,
        content: str,
        timestamp,
        correlation_id: str,
        client_message_id: str | None = None,
        event_type: str | None = None,
    ) -> AppendResult:
        """Assign the next sequence number and store the message.

        Idempotent: a message whose ``message_id``, or whose ``client_message_id`` in the
        same conversation, is already stored is not stored again; the stored one is
        returned with ``duplicate=True``.

        Concurrency: the conversation row is locked (SELECT ... FOR UPDATE) for the whole
        transaction, so writers on any number of replicas take turns for one conversation
        and each reads the counter left by the previous one. Different conversations do
        not block each other.
        """
        event_type = event_type or EVENT_TYPE_FOR_SENDER.get(sender_type, "")
        if event_type not in EVENT_TYPES:
            raise InvalidMessage(f"unknown event type {event_type!r}")
        if client_message_id is not None and not 0 < len(client_message_id) <= MAX_CLIENT_MESSAGE_ID:
            raise InvalidMessage(f"client_message_id must be 1 to {MAX_CLIENT_MESSAGE_ID} characters")
        row = {
            "message_id": message_id,
            "client_message_id": client_message_id,
            "conversation_id": conversation_id,
            "event_type": event_type,
            "sender_type": sender_type,
            "sender_id": sender_id,
            "sender_name": sender_name,
            "content": content,
            "correlation_id": correlation_id,
            "timestamp": timestamp,
        }
        with span("postgres.message_commit", conversation_id=conversation_id, message_id=message_id,
                  table="chat_messages") as current:  # fmt: skip
            result = await self._append_or_resolve(row, message_id, conversation_id, client_message_id)
            current.set_attribute("engagehub.sequence_number", result.message.sequence_number)
            current.set_attribute("engagehub.duplicate", result.duplicate)
        if result.duplicate:
            DEDUPLICATED.labels("postgres").inc()
        else:
            COMMITTED.labels("postgres").inc()
        return result

    async def _append_or_resolve(self, row, message_id, conversation_id, client_message_id) -> AppendResult:
        try:
            return await self._append_once(row)
        except IntegrityError:
            # Same-conversation appends are serialised by the row lock, so this is a race on a
            # message ID across conversations, or a stale lock-free path. Resolve it from what is stored.
            existing = await self._find(message_id, conversation_id, client_message_id)
            if existing is None:
                raise
            if existing.conversation_id != conversation_id:
                raise MessageIdConflict(message_id) from None
            return AppendResult(existing, duplicate=True)

    async def _append_once(self, values: dict) -> AppendResult:
        conversation_id = values["conversation_id"]
        async with self.db.session() as session:
            conversation = await session.scalar(
                select(ChatConversation).where(ChatConversation.conversation_id == conversation_id).with_for_update()
            )
            if conversation is None:
                raise UnknownConversation(conversation_id)
            if values["client_message_id"] is not None:
                retried = await session.scalar(
                    select(ChatMessage).where(
                        ChatMessage.conversation_id == conversation_id,
                        ChatMessage.client_message_id == values["client_message_id"],
                    )
                )
                if retried is not None:
                    return AppendResult(_to_message(retried), duplicate=True)
            existing = await session.scalar(select(ChatMessage).where(ChatMessage.message_id == values["message_id"]))
            if existing is not None:
                if existing.conversation_id != conversation_id:
                    raise MessageIdConflict(values["message_id"])
                return AppendResult(_to_message(existing), duplicate=True)
            sequence = conversation.last_sequence + 1
            conversation.last_sequence = sequence
            row = ChatMessage(
                **values,
                tenant_id=conversation.tenant_id,
                customer_id=conversation.customer_id,
                sequence_number=sequence,
            )
            session.add(row)
            await session.flush()
            return AppendResult(_to_message(row), duplicate=False)

    async def _find(
        self, message_id: str, conversation_id: str | None = None, client_message_id: str | None = None
    ) -> SequencedMessage | None:
        async with self.db.session() as session:
            row = await session.scalar(select(ChatMessage).where(ChatMessage.message_id == message_id))
            if row is None and conversation_id and client_message_id:
                row = await session.scalar(
                    select(ChatMessage).where(
                        ChatMessage.conversation_id == conversation_id,
                        ChatMessage.client_message_id == client_message_id,
                    )
                )
            return _to_message(row) if row else None

    async def messages_after(
        self, tenant_id: str, conversation_id: str, after_sequence: int, limit: int = 1000
    ) -> list[LogEntry]:
        """Every stored field of the messages after ``after_sequence``, in sequence order.

        Scoped by tenant: a conversation ID from another tenant returns nothing.
        """
        async with self.db.session() as session:
            rows = await session.scalars(
                select(ChatMessage)
                .where(
                    ChatMessage.tenant_id == tenant_id,
                    ChatMessage.conversation_id == conversation_id,
                    ChatMessage.sequence_number > after_sequence,
                )
                .order_by(ChatMessage.sequence_number)
                .limit(limit)
            )
            return [_to_entry(r) for r in rows]

    async def after(self, conversation_id: str, after_sequence: int, limit: int = 1000) -> list[SequencedMessage]:
        async with self.db.session() as session:
            rows = await session.scalars(
                select(ChatMessage)
                .where(ChatMessage.conversation_id == conversation_id, ChatMessage.sequence_number > after_sequence)
                .order_by(ChatMessage.sequence_number)
                .limit(limit)
            )
            return [_to_message(r) for r in rows]

    async def between(self, conversation_id: str, after_sequence: int, up_to: int) -> list[SequencedMessage]:
        async with self.db.session() as session:
            rows = await session.scalars(
                select(ChatMessage)
                .where(
                    ChatMessage.conversation_id == conversation_id,
                    ChatMessage.sequence_number > after_sequence,
                    ChatMessage.sequence_number <= up_to,
                )
                .order_by(ChatMessage.sequence_number)
            )
            return [_to_message(r) for r in rows]

    async def message_at(self, conversation_id: str, sequence_number: int) -> SequencedMessage | None:
        async with self.db.session() as session:
            row = await session.scalar(
                select(ChatMessage).where(
                    ChatMessage.conversation_id == conversation_id, ChatMessage.sequence_number == sequence_number
                )
            )
            return _to_message(row) if row else None

    async def latest_sequence(self, conversation_id: str) -> int:
        async with self.db.session() as session:
            value = await session.scalar(
                select(func.max(ChatMessage.sequence_number)).where(ChatMessage.conversation_id == conversation_id)
            )
            return int(value or 0)
