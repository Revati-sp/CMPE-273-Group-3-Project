"""The durable, append-only reply log in PostgreSQL. The source of truth for replay."""

from datetime import datetime

from engagehub_common.events import utcnow
from sqlalchemy import BigInteger, DateTime, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class ReplyBase(DeclarativeBase):
    pass


class ChatConversation(ReplyBase):
    """One row per conversation. ``last_sequence`` is the per-conversation counter.

    The append path locks this row (SELECT ... FOR UPDATE), so two messages for one
    conversation cannot read the same counter value, even on different pods.
    """

    __tablename__ = "chat_conversations"

    conversation_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    customer_id: Mapped[str] = mapped_column(String(128), index=True)
    last_sequence: Mapped[int] = mapped_column(BigInteger, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ChatMessage(ReplyBase):
    """One accepted message. Rows are only inserted, never updated or deleted.

    The message text is stored in ``content`` (exposed as ``message_text`` by MessageLog).
    The column keeps its original name so that pods running the previous version keep
    working during a rolling update.
    """

    __tablename__ = "chat_messages"
    __table_args__ = (
        UniqueConstraint("conversation_id", "sequence_number", name="uq_chat_messages_conversation_sequence"),
        UniqueConstraint("message_id", name="uq_chat_messages_message_id"),
        # Several NULLs are allowed (agent replies have no client_message_id); a non-null
        # client_message_id can appear once per conversation, which makes client retries idempotent.
        UniqueConstraint("conversation_id", "client_message_id", name="uq_chat_messages_conversation_client"),
        Index("ix_chat_messages_conversation_sequence", "conversation_id", "sequence_number"),
    )

    id: Mapped[int] = mapped_column(Integer().with_variant(BigInteger, "postgresql"), primary_key=True)
    message_id: Mapped[str] = mapped_column(String(64))
    client_message_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    conversation_id: Mapped[str] = mapped_column(String(64))
    tenant_id: Mapped[str] = mapped_column(String(64), default="")
    event_type: Mapped[str] = mapped_column(String(32), default="")
    customer_id: Mapped[str] = mapped_column(String(128), default="")
    sequence_number: Mapped[int] = mapped_column(BigInteger)
    sender_type: Mapped[str] = mapped_column(String(32))
    sender_id: Mapped[str] = mapped_column(String(128))
    sender_name: Mapped[str] = mapped_column(String(128), default="")
    content: Mapped[str] = mapped_column(Text)
    correlation_id: Mapped[str] = mapped_column(String(64), default="")
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class HandoverRecord(ReplyBase):
    """Audit trail of live-session ownership changes (app/handover_log.py).

    One row per handover: a pod claimed a conversation another pod owned. Redis holds the
    current owner and generation; this table keeps the history after the Redis keys expire.
    (conversation_id, to_generation) is unique: a generation is claimed once.
    """

    __tablename__ = "chat_session_handovers"
    __table_args__ = (
        UniqueConstraint("conversation_id", "to_generation", name="uq_chat_session_handovers_generation"),
        Index("ix_chat_session_handovers_conversation", "conversation_id", "started_at"),
    )

    id: Mapped[int] = mapped_column(Integer().with_variant(BigInteger, "postgresql"), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64))
    conversation_id: Mapped[str] = mapped_column(String(64))
    from_pod: Mapped[str] = mapped_column(String(128), default="")
    to_pod: Mapped[str] = mapped_column(String(128))
    from_generation: Mapped[int] = mapped_column(BigInteger, default=0)
    to_generation: Mapped[int] = mapped_column(BigInteger)
    reason: Mapped[str] = mapped_column(String(32), default="")
    state: Mapped[str] = mapped_column(String(32))
    error: Mapped[str] = mapped_column(Text, default="")
    replayed_count: Mapped[int] = mapped_column(Integer, default=0)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class ConversationEventRecord(ReplyBase):
    """Replay store for live chat: one row per ``chat.conversation-events`` record (app/conversation_events.py).

    The sequence number is the one Redis assigned when the message was accepted, so this
    table mirrors the live conversation exactly. Redelivered records hit the unique
    constraints and are ignored; nothing is ever updated.
    """

    __tablename__ = "chat_conversation_events"
    __table_args__ = (
        UniqueConstraint("tenant_id", "conversation_id", "sequence_number", name="uq_chat_conversation_events_seq"),
        UniqueConstraint("event_id", name="uq_chat_conversation_events_event_id"),
        UniqueConstraint("message_id", name="uq_chat_conversation_events_message_id"),
    )

    id: Mapped[int] = mapped_column(Integer().with_variant(BigInteger, "postgresql"), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(64))
    tenant_id: Mapped[str] = mapped_column(String(64))
    conversation_id: Mapped[str] = mapped_column(String(64))
    sequence_number: Mapped[int] = mapped_column(BigInteger)
    message_id: Mapped[str] = mapped_column(String(64))
    client_message_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    event_type: Mapped[str] = mapped_column(String(32))
    producer_id: Mapped[str] = mapped_column(String(128))
    body: Mapped[str] = mapped_column(Text)  # the ConversationEvent JSON, replayed as is
    kafka_partition: Mapped[int] = mapped_column(Integer)
    kafka_offset: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


# Columns added after the table first shipped. create_all() does not alter existing tables,
# so on PostgreSQL they are added (idempotently) and backfilled at startup.
_MIGRATIONS = (
    "ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64) NOT NULL DEFAULT ''",
    "ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS customer_id VARCHAR(128) NOT NULL DEFAULT ''",
    "UPDATE chat_messages AS m SET tenant_id = c.tenant_id, customer_id = c.customer_id "
    "FROM chat_conversations AS c WHERE m.conversation_id = c.conversation_id AND m.tenant_id = ''",
    "ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS client_message_id VARCHAR(64)",
    "ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS event_type VARCHAR(32) NOT NULL DEFAULT ''",
    "UPDATE chat_messages SET event_type = CASE sender_type WHEN 'customer' THEN 'customer_message' "
    "WHEN 'human_agent' THEN 'human_message' WHEN 'system' THEN 'system_message' ELSE 'agent_message' END "
    "WHERE event_type = ''",
    # On a new database this index already exists (it backs the unique constraint), so this is a no-op.
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_chat_messages_conversation_client "
    "ON chat_messages (conversation_id, client_message_id)",
)


async def migrate(db) -> None:
    from sqlalchemy import text

    if db.dialect != "postgresql":
        return
    async with db.engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(7219005)"))  # one replica at a time
        for statement in _MIGRATIONS:
            await conn.execute(text(statement))
