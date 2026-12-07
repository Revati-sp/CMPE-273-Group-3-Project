"""Notification service: stores and delivers notifications requested through Kafka.

The event ID is the primary key, so a retried or redelivered event cannot notify
anyone twice. If this service is down, events wait in Kafka at the group's committed
offset and are processed when it returns.

Delivery uses a local adapter. This process does not send email or SMS.
"""

import logging
from datetime import datetime
from typing import Protocol

import httpx
from engagehub_common.auth import Principal, get_principal
from engagehub_common.config import ServiceSettings
from engagehub_common.events import EventEnvelope, EventType, derive_event_id
from engagehub_common.messaging.bus import Record
from engagehub_common.messaging.consumer import NonRetryableError
from engagehub_common.metrics import DUPLICATES_SUPPRESSED
from engagehub_common.plugins import build, is_object_path
from engagehub_common.service import Runtime, create_service_app, get_runtime
from engagehub_common.topics import AGENT_EVENTS, ANALYTICS, COMMERCE_EVENTS, ESCALATIONS, NOTIFICATIONS, SESSION_EVENTS
from engagehub_common.webhooks import post_signed
from fastapi import APIRouter, Depends, FastAPI, HTTPException
from sqlalchemy import Boolean, DateTime, Integer, String, Text, func, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

log = logging.getLogger(__name__)
router = APIRouter()
GROUP = "notification-service"
TERMINAL = frozenset({"sent", "dead-lettered"})

# Domain events that become an in-app notification. The recipient is the customer on the event.
_TEMPLATES = {
    EventType.RETURN_REQUESTED: (
        "order_status_changed",
        "Order updated",
        "A return was requested for your order.",
    ),
    EventType.RETURN_APPROVED: ("return_approved", "Return approved", "Your return was approved."),
    EventType.REFUND_COMPLETED: ("refund_completed", "Refund completed", "Your refund was completed."),
    EventType.CONVERSATION_ESCALATED: (
        "conversation_escalated",
        "Conversation escalated",
        "A specialist will take this conversation.",
    ),
    EventType.CONVERSATION_ESCALATED_NAMED: (
        "conversation_escalated",
        "Conversation escalated",
        "A specialist will take this conversation.",
    ),
    EventType.HANDOFF_REQUESTED: (
        "conversation_escalated",
        "Conversation escalated",
        "A specialist will take this conversation.",
    ),
    EventType.HUMAN_AGENT_ACCEPTED: (
        "human_agent_accepted",
        "An agent accepted",
        "A support agent joined the conversation.",
    ),
    EventType.AGENT_ASSIGNED: (
        "human_agent_accepted",
        "An agent accepted",
        "A support agent joined the conversation.",
    ),
    EventType.CONVERSATION_RESOLVED: (
        "conversation_resolved",
        "Conversation resolved",
        "This conversation is resolved.",
    ),
    EventType.CONVERSATION_RESOLVED_NAMED: (
        "conversation_resolved",
        "Conversation resolved",
        "This conversation is resolved.",
    ),
    EventType.SESSION_REPLAYED: (
        "session_recovered",
        "Session recovered",
        "Your chat session was restored.",
    ),
    EventType.SESSION_MIGRATED: (
        "session_recovered",
        "Session recovered",
        "Your chat session moved to a new server.",
    ),
}


class Base(DeclarativeBase):
    pass


class Notification(Base):
    __tablename__ = "notifications"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    recipient_id: Mapped[str] = mapped_column(String(128), index=True)
    conversation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    kind: Mapped[str] = mapped_column(String(64))
    title: Mapped[str] = mapped_column(String(256))
    body: Mapped[str] = mapped_column(Text)
    read: Mapped[bool] = mapped_column(Boolean, default=False)
    status: Mapped[str] = mapped_column(String(32), default="pending")
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    correlation_id: Mapped[str] = mapped_column(String(64), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class LocalNotifier:
    """Records a delivery in this process. It does not call an email or SMS provider."""

    def __init__(self) -> None:
        self.temporary_failures = 0
        self.delivered: list[str] = []

    async def send(self, *, event_id: str, kind: str, recipient_id: str, title: str, body: str) -> None:
        if kind == "undeliverable":
            raise NonRetryableError("no local route for this notification")
        if self.temporary_failures:
            self.temporary_failures -= 1
            raise ConnectionError("local provider unavailable")
        if event_id not in self.delivered:
            self.delivered.append(event_id)
        log.info(
            "notification delivered", extra={"kind": kind, "recipient": recipient_id, "title": title, "body": body}
        )


class Notifier(Protocol):
    """Delivers one notification. Raise ConnectionError for a temporary failure (retried),
    NonRetryableError when retrying cannot help (dead-lettered)."""

    async def send(self, *, event_id: str, kind: str, recipient_id: str, title: str, body: str) -> None: ...


class WebhookNotifier:
    """NOTIFICATION_PROVIDER=webhook: a signed POST to the company's own sender
    (NOTIFICATION_WEBHOOK_URL, NOTIFICATION_WEBHOOK_SECRET; engagehub_common/webhooks.py)."""

    def __init__(self, settings, http: httpx.AsyncClient | None = None) -> None:
        if not settings.notification_webhook_url:
            raise ValueError("NOTIFICATION_PROVIDER=webhook needs NOTIFICATION_WEBHOOK_URL")
        self.url = settings.notification_webhook_url
        self.secret = settings.notification_webhook_secret
        self.http = http or httpx.AsyncClient(timeout=5.0)

    async def send(self, *, event_id: str, kind: str, recipient_id: str, title: str, body: str) -> None:
        payload = {"event_id": event_id, "kind": kind, "recipient_id": recipient_id, "title": title, "body": body}
        await post_signed(self.http, self.url, self.secret, event_id, payload)


def build_notifier(settings) -> Notifier:
    """NOTIFICATION_PROVIDER: "local", "webhook" or "package.module:Name" (called with settings=)."""
    name = settings.notification_provider or "local"
    if name == "local":
        return LocalNotifier()
    if name == "webhook":
        return WebhookNotifier(settings)
    if is_object_path(name):
        return build(name, settings=settings)
    raise ValueError(f"unknown NOTIFICATION_PROVIDER: {name}")


class NotificationConsumer:
    def __init__(self, rt: Runtime, notifier: Notifier) -> None:
        self.rt = rt
        self.notifier = notifier
        self.db_failures = 0

    async def handle_event(self, event: EventEnvelope, _record: Record) -> None:
        if self.db_failures:
            self.db_failures -= 1
            raise ConnectionError("database unavailable")
        spec = _notification_for(event)
        if spec is None:
            return
        if not event.tenant_id.strip():
            raise NonRetryableError("missing tenant_id")
        terminal = None
        async with self.rt.db.session() as session:
            row = await session.get(Notification, event.event_id)
            if row is not None and row.status in TERMINAL:
                DUPLICATES_SUPPRESSED.labels("notification").inc()
                return
            if row is None:
                row = Notification(
                    event_id=event.event_id,
                    tenant_id=event.tenant_id,
                    recipient_id=spec["recipient_id"],
                    conversation_id=event.conversation_id,
                    kind=spec["kind"],
                    title=spec["title"],
                    body=spec["body"],
                    read=False,
                    status="pending",
                    attempts=0,
                    correlation_id=event.correlation_id,
                    created_at=event.timestamp,
                )
                session.add(row)
            row.attempts += 1
            attempt = row.attempts
            try:
                await self.notifier.send(
                    event_id=row.event_id,
                    kind=row.kind,
                    recipient_id=row.recipient_id,
                    title=row.title,
                    body=row.body,
                )
            except NonRetryableError as exc:
                row.status = "dead-lettered"
                terminal = exc
            except Exception:
                row.status = "failed"
            else:
                row.status = "sent"
            await self.rt.producer.publish(
                ANALYTICS,
                EventEnvelope(
                    event_id=derive_event_id(f"{event.event_id}:{row.status}:{attempt}", "notification-outcome"),
                    event_type=EventType.NOTIFICATION_OUTCOME,
                    conversation_id=event.conversation_id,
                    tenant_id=event.tenant_id,
                    customer_id=event.customer_id,
                    correlation_id=event.correlation_id,
                    producer_service=self.rt.settings.service_name,
                    payload={
                        "status": row.status,
                        "kind": row.kind,
                        "source_event_id": event.event_id,
                        "attempt": attempt,
                        "idempotency_key": f"{event.event_id}:{row.status}:{attempt}",
                    },
                ),
            )
        if isinstance(terminal, NonRetryableError):
            raise terminal
        if row.status == "failed":
            raise ConnectionError("notification delivery failed")


def _notification_for(event: EventEnvelope) -> dict | None:
    if event.event_type == EventType.NOTIFICATION_REQUESTED:
        payload = event.payload
        missing = [name for name in ("recipient_id", "kind", "title", "body") if not payload.get(name)]
        if missing:
            raise NonRetryableError(f"missing notification field: {', '.join(missing)}")
        return {
            "recipient_id": payload["recipient_id"],
            "kind": payload["kind"],
            "title": payload["title"],
            "body": payload["body"],
        }
    template = _TEMPLATES.get(event.event_type)
    if template is None:
        return None
    recipient = event.customer_id or event.payload.get("recipient_id") or event.payload.get("customer_id")
    if not recipient:
        return None
    kind, title, body = template
    return {"recipient_id": recipient, "kind": kind, "title": title, "body": body}


def _public(n: Notification) -> dict:
    return {
        "id": n.event_id,
        "event_id": n.event_id,
        "kind": n.kind,
        "title": n.title,
        "body": n.body,
        "read": n.read,
        "status": n.status,
        "attempts": n.attempts,
        "correlation_id": n.correlation_id,
        "conversation_id": n.conversation_id,
        "created_at": n.created_at.isoformat(),
    }


@router.get("/notifications")
async def list_notifications(
    principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)
) -> list[dict]:
    async with rt.db.session() as session:
        rows = await session.scalars(
            select(Notification)
            .where(Notification.tenant_id == principal.tenant_id, Notification.recipient_id == principal.subject)
            .order_by(Notification.created_at.desc())
            .limit(100)
        )
        return [_public(n) for n in rows]


@router.get("/notifications/unread-count")
async def unread_count(principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)) -> dict:
    async with rt.db.session() as session:
        count = await session.scalar(
            select(func.count())
            .select_from(Notification)
            .where(
                Notification.tenant_id == principal.tenant_id,
                Notification.recipient_id == principal.subject,
                Notification.read.is_(False),
                Notification.status == "sent",
            )
        )
    return {"unread": count or 0}


@router.post("/notifications/{notification_id}/read")
async def mark_read(
    notification_id: str, principal: Principal = Depends(get_principal), rt: Runtime = Depends(get_runtime)
) -> dict:
    async with rt.db.session() as session:
        notification = await session.get(Notification, notification_id)
        if (
            notification is None
            or notification.tenant_id != principal.tenant_id
            or notification.recipient_id != principal.subject
        ):
            raise HTTPException(404, "notification not found")
        notification.read = True
        return _public(notification)


def create_app(runtime: Runtime | None = None) -> FastAPI:
    settings = ServiceSettings(service_name="notification-service")

    async def setup(app: FastAPI, rt: Runtime) -> None:
        await rt.db.create_schema(Base)
        notifier = build_notifier(settings)
        consumer = NotificationConsumer(rt, notifier)
        app.state.notifier = notifier
        app.state.consumer = consumer
        # The primary key provides idempotency, so no Redis dedupe layer is needed.
        # Offsets are committed only after the record is delivered or dead-lettered.
        rt.add_consumer(
            [NOTIFICATIONS, COMMERCE_EVENTS, ESCALATIONS, AGENT_EVENTS, SESSION_EVENTS],
            GROUP,
            consumer.handle_event,
            dedupe=False,
        )

    app = create_service_app(
        "EngageHub Notification Service", settings, runtime=runtime, kafka=True, db=True, setup=setup
    )
    app.include_router(router)
    return app
