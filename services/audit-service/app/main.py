"""Audit service: an append-only record of important actions."""

from datetime import datetime

from engagehub_common.auth import ROLE_ADMIN, Principal, require_roles
from engagehub_common.config import ServiceSettings
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.messaging.bus import Record
from engagehub_common.metrics import DUPLICATES_SUPPRESSED
from engagehub_common.scrub import scrub
from engagehub_common.service import Runtime, create_service_app, get_runtime
from engagehub_common.topics import AGENT_EVENTS, AUDIT_EVENTS, COMMERCE_EVENTS, ESCALATIONS, SESSION_EVENTS
from fastapi import APIRouter, Depends, FastAPI, Query
from sqlalchemy import JSON, DateTime, String, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

router = APIRouter()
GROUP = "audit-service"
_IGNORED = {EventType.TYPING, EventType.AGENT_ROUTED, EventType.SESSION_CONNECTED}
# Friendly names for events whose wire value stays available as the stored action when a test
# already matches that wire value. Handoff stays "handoff_requested".
_ACTION = {EventType.REFUND_CREATED: "refund.requested"}
_NORMALIZED = {
    EventType.HANDOFF_REQUESTED: "conversation.escalated",
    EventType.CONVERSATION_ESCALATED: "conversation.escalated",
    EventType.CONVERSATION_ESCALATED_NAMED: "conversation.escalated",
    EventType.HUMAN_AGENT_ACCEPTED: "human.agent.accepted",
    EventType.AGENT_ASSIGNED: "human.agent.accepted",
    EventType.AGENT_TRANSFERRED: "conversation.transferred",
    EventType.CONVERSATION_TRANSFERRED: "conversation.transferred",
    EventType.CONVERSATION_RESOLVED: "conversation.resolved",
    EventType.CONVERSATION_RESOLVED_NAMED: "conversation.resolved",
    EventType.SESSION_MIGRATED: "session.handover",
    EventType.RETURN_REQUESTED: "return.requested",
    EventType.REFUND_CREATED: "refund.requested",
}
_RESOURCE = {
    EventType.RETURN_REQUESTED: "return",
    EventType.RETURN_APPROVED: "return",
    EventType.RETURN_REJECTED: "return",
    EventType.REFUND_CREATED: "refund",
    EventType.REFUND_COMPLETED: "refund",
    EventType.SESSION_MIGRATED: "session",
    EventType.HANDOFF_REQUESTED: "conversation",
    EventType.CONVERSATION_ESCALATED: "conversation",
    EventType.CONVERSATION_ESCALATED_NAMED: "conversation",
    EventType.HUMAN_AGENT_ACCEPTED: "conversation",
    EventType.AGENT_ASSIGNED: "conversation",
    EventType.AGENT_TRANSFERRED: "conversation",
    EventType.CONVERSATION_TRANSFERRED: "conversation",
    EventType.CONVERSATION_RESOLVED: "conversation",
    EventType.CONVERSATION_RESOLVED_NAMED: "conversation",
}


class Base(DeclarativeBase):
    pass


class AuditRecord(Base):
    __tablename__ = "audit_records"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    conversation_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    action: Mapped[str] = mapped_column(String(64), index=True)
    actor_id: Mapped[str] = mapped_column(String(128), default="")
    actor_role: Mapped[str] = mapped_column(String(32), default="")
    actor_type: Mapped[str] = mapped_column(String(32), default="")
    resource: Mapped[str] = mapped_column(String(128), default="")
    resource_type: Mapped[str] = mapped_column(String(64), default="")
    resource_id: Mapped[str] = mapped_column(String(128), default="")
    correlation_id: Mapped[str] = mapped_column(String(64))
    producer_service: Mapped[str] = mapped_column(String(64))
    details: Mapped[dict] = mapped_column(JSON, default=dict)
    metadata_json: Mapped[dict] = mapped_column("metadata", JSON, default=dict)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)


class AuditConsumer:
    def __init__(self, rt: Runtime) -> None:
        self.rt = rt

    async def handle_event(self, event: EventEnvelope, _record: Record) -> None:
        if event.event_type in _IGNORED:
            return
        fields = _fields(event)
        async with self.rt.db.session() as session:
            created = await self.rt.db.insert_ignore(
                session,
                AuditRecord,
                {
                    "event_id": event.event_id,
                    "tenant_id": event.tenant_id,
                    "conversation_id": event.conversation_id,
                    "correlation_id": event.correlation_id,
                    "producer_service": event.producer_service,
                    "occurred_at": event.timestamp,
                    **fields,
                },
            )
        if not created:
            DUPLICATES_SUPPRESSED.labels("audit").inc()


@router.get("/audit")
async def list_audit(
    action: str | None = None,
    conversation_id: str | None = None,
    limit: int = Query(default=100, le=500),
    principal: Principal = Depends(require_roles(ROLE_ADMIN)),
    rt: Runtime = Depends(get_runtime),
) -> list[dict]:
    query = select(AuditRecord).where(AuditRecord.tenant_id == principal.tenant_id)
    if action:
        query = query.where(AuditRecord.action == action)
    if conversation_id:
        query = query.where(AuditRecord.conversation_id == conversation_id)
    async with rt.db.session() as session:
        rows = await session.scalars(query.order_by(AuditRecord.occurred_at.desc()).limit(limit))
        return [
            {
                "id": r.event_id,
                "action": r.action,
                "event_id": r.event_id,
                "tenant_id": r.tenant_id,
                "actor_id": r.actor_id,
                "actor_role": r.actor_role,
                "actor_type": r.actor_type,
                "resource": r.resource,
                "resource_type": r.resource_type,
                "resource_id": r.resource_id,
                "conversation_id": r.conversation_id,
                "correlation_id": r.correlation_id,
                "producer_service": r.producer_service,
                "details": r.details,
                "metadata": r.metadata_json,
                "timestamp": r.occurred_at.isoformat(),
                "occurred_at": r.occurred_at.isoformat(),
            }
            for r in rows
        ]


def _fields(event: EventEnvelope) -> dict:
    payload = scrub(event.payload)
    if event.event_type == EventType.AUDIT_RECORDED:
        details = scrub(payload.get("details") or {})
        metadata = scrub(payload.get("metadata") or details)
        return {
            "action": payload.get("action", "unknown"),
            "actor_id": payload.get("actor_id", ""),
            "actor_role": payload.get("actor_role", ""),
            "actor_type": payload.get("actor_type") or payload.get("actor_role") or "user",
            "resource": payload.get("resource", ""),
            "resource_type": payload.get("resource_type", ""),
            "resource_id": payload.get("resource_id") or payload.get("resource", ""),
            "details": details,
            "metadata_json": metadata,
        }
    # Customer text in a handoff summary is not an audit fact.
    details = {key: value for key, value in payload.items() if key != "summary"}
    resource_id = (
        payload.get("resource_id")
        or payload.get("order_id")
        or payload.get("return_id")
        or payload.get("refund_id")
        or event.conversation_id
        or ""
    )
    action = _ACTION.get(event.event_type, event.event_type.value)
    return {
        "action": action,
        "actor_id": payload.get("actor_id") or event.producer_service,
        "actor_role": payload.get("actor_role") or "system",
        "actor_type": payload.get("actor_type") or "system",
        "resource": payload.get("resource") or resource_id,
        "resource_type": payload.get("resource_type") or _RESOURCE.get(event.event_type, "event"),
        "resource_id": resource_id,
        "details": details,
        "metadata_json": {**details, "normalized_action": _NORMALIZED.get(event.event_type, action)},
    }


def create_app(runtime: Runtime | None = None) -> FastAPI:
    settings = ServiceSettings(service_name="audit-service")

    async def setup(app: FastAPI, rt: Runtime) -> None:
        await rt.db.create_schema(Base)
        rt.add_consumer(
            [AUDIT_EVENTS, AGENT_EVENTS, ESCALATIONS, SESSION_EVENTS, COMMERCE_EVENTS],
            GROUP,
            AuditConsumer(rt).handle_event,
            dedupe=False,
        )

    app = create_service_app("EngageHub Audit Service", settings, runtime=runtime, kafka=True, db=True, setup=setup)
    app.include_router(router)
    return app
