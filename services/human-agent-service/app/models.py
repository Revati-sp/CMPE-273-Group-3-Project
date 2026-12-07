from datetime import datetime

from engagehub_common.events import new_id, utcnow
from sqlalchemy import JSON, Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Set by the agent: available, busy or unavailable. "offline" is not chosen: it is reported
# when the agent has no live heartbeat (and is also how older builds stored "unavailable").
STATUS_AVAILABLE = "available"
STATUS_BUSY = "busy"
STATUS_UNAVAILABLE = "unavailable"
STATUS_OFFLINE = "offline"
AGENT_SETTABLE = (STATUS_AVAILABLE, STATUS_BUSY, STATUS_UNAVAILABLE)

QUEUE_WAITING = "waiting"
QUEUE_OFFERED = "offered"
QUEUE_ASSIGNED = "assigned"
QUEUE_ESCALATED = "escalated"
QUEUE_RESOLVED = "resolved"
QUEUE_RELEASED = "released"
OPEN_STATES = (QUEUE_WAITING, QUEUE_OFFERED, QUEUE_ASSIGNED, QUEUE_ESCALATED)


class Base(DeclarativeBase):
    pass


class HumanAgent(Base):
    __tablename__ = "human_agents"
    __table_args__ = (Index("ix_human_agents_tenant_enabled", "tenant_id", "enabled"),)

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    name: Mapped[str] = mapped_column(String(128))
    status: Mapped[str] = mapped_column(String(16), default=STATUS_OFFLINE)
    languages: Mapped[list] = mapped_column(JSON, default=lambda: ["en"])
    skills: Mapped[list] = mapped_column(JSON, default=list)
    max_concurrent: Mapped[int] = mapped_column(Integer, default=3)
    last_assigned_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Supervisor-managed: a disabled agent is never offered conversations.
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    email: Mapped[str] = mapped_column(String(254), default="")
    # Updated while the agent's dashboard is open; "online" means seen recently.
    last_active_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # Demo assignment order (Alice 1, Bob 2): the tie-break after "came online first".
    assignment_order: Mapped[int] = mapped_column(Integer, default=100)
    active_conversation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


OPEN_STATES_SQL = "status IN ('waiting', 'offered', 'assigned', 'escalated')"


class QueueEntry(Base):
    __tablename__ = "queue_entries"
    __table_args__ = (
        Index("ix_queue_tenant_status", "tenant_id", "status"),
        Index("ix_queue_tenant_status_enqueued", "tenant_id", "status", "enqueued_at"),
        # At most one open entry per conversation: a second escalation cannot queue it twice.
        Index(
            "uq_queue_open_conversation", "tenant_id", "conversation_id", unique=True,
            postgresql_where=text(OPEN_STATES_SQL), sqlite_where=text(OPEN_STATES_SQL),
        ),
    )  # fmt: skip

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(64))
    conversation_id: Mapped[str] = mapped_column(String(64), index=True)
    customer_id: Mapped[str] = mapped_column(String(128))
    # The source event's ID: redelivering a handoff cannot enqueue a conversation twice.
    source_event_id: Mapped[str] = mapped_column(String(64), unique=True)
    status: Mapped[str] = mapped_column(String(16), default=QUEUE_WAITING)
    priority: Mapped[int] = mapped_column(Integer, default=1)
    reason: Mapped[str] = mapped_column(String(128), default="")
    intent: Mapped[str] = mapped_column(String(32), default="unknown")
    language: Mapped[str] = mapped_column(String(8), default="en")
    sentiment: Mapped[float] = mapped_column(Float, default=0.0)
    tier: Mapped[str] = mapped_column(String(16), default="standard")
    summary: Mapped[str] = mapped_column(Text, default="")
    handoff: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    handler: Mapped[str] = mapped_column(String(64), default="")
    frustrated: Mapped[bool] = mapped_column(Boolean, default=False)
    offered_to: Mapped[str | None] = mapped_column(
        String(128), ForeignKey("human_agents.id", ondelete="SET NULL"), nullable=True
    )
    offered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    assigned_to: Mapped[str | None] = mapped_column(
        String(128), ForeignKey("human_agents.id", ondelete="SET NULL"), nullable=True
    )
    rejected_by: Mapped[list] = mapped_column(JSON, default=list)
    enqueued_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    assigned_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    assignment_count: Mapped[int] = mapped_column(Integer, default=0)
    timed_out: Mapped[bool] = mapped_column(Boolean, default=False)


class InternalNote(Base):
    __tablename__ = "internal_notes"

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    conversation_id: Mapped[str] = mapped_column(String(64), index=True)
    author_id: Mapped[str] = mapped_column(String(128))
    author_name: Mapped[str] = mapped_column(String(128))
    text: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


# History (append-only). The queue entry keeps the current state; these keep every step.
ASSIGNMENT_ACTIONS = (
    "offered",
    "offer_expired",
    "accepted",
    "rejected",
    "transferred",
    "reassigned",
    "released",
    "resolved",
)


class AgentAssignment(Base):
    """One step of a conversation's assignment: offered, accepted, rejected, transferred..."""

    __tablename__ = "agent_assignments"
    __table_args__ = (
        Index("ix_agent_assignments_tenant_agent", "tenant_id", "agent_id", "created_at"),
        Index("ix_agent_assignments_tenant_conversation", "tenant_id", "conversation_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(64))
    queue_entry_id: Mapped[str] = mapped_column(String(64), ForeignKey("queue_entries.id", ondelete="CASCADE"))
    conversation_id: Mapped[str] = mapped_column(String(64))
    agent_id: Mapped[str | None] = mapped_column(
        String(128), ForeignKey("human_agents.id", ondelete="SET NULL"), nullable=True
    )
    action: Mapped[str] = mapped_column(String(32))
    actor_id: Mapped[str] = mapped_column(String(128), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class AgentStatusChange(Base):
    """Every change of a human agent's status, by whom and during which conversation."""

    __tablename__ = "agent_status_changes"
    __table_args__ = (Index("ix_agent_status_changes_tenant_agent", "tenant_id", "agent_id", "created_at"),)

    id: Mapped[str] = mapped_column(String(64), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(64))
    agent_id: Mapped[str] = mapped_column(String(128), ForeignKey("human_agents.id", ondelete="CASCADE"))
    previous_status: Mapped[str] = mapped_column(String(16), default="")
    status: Mapped[str] = mapped_column(String(16))
    changed_by: Mapped[str] = mapped_column(String(128), default="")
    conversation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
