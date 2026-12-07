"""The human-agent queue: handoff intake, offers, accept/reject, transfer and resolve."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from engagehub_common.auth import ROLE_ADMIN, Principal
from engagehub_common.events import EventEnvelope, EventType, derive_event_id, new_id, sender, utcnow
from engagehub_common.handoff import build_handoff
from engagehub_common.messaging.bus import Record
from engagehub_common.metrics import HUMAN_QUEUE_DEPTH, QUEUE_DEPTH
from engagehub_common.service import Runtime
from engagehub_common.session.log import ConversationLog
from engagehub_common.session.store import (
    WORKFLOW_HUMAN,
    WORKFLOW_RESOLVED,
    WORKFLOW_VIRTUAL,
    WORKFLOW_WAITING_HUMAN,
    SessionStore,
)
from engagehub_common.topics import AGENT_EVENTS, ANALYTICS, ESCALATIONS, SESSION_EVENTS
from fastapi import HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.assignment import capacity_of, estimate_wait_seconds, pick_agent
from app.handoff_forwarding import build_forwarder
from app.models import (
    OPEN_STATES,
    QUEUE_ASSIGNED,
    QUEUE_ESCALATED,
    QUEUE_OFFERED,
    QUEUE_RELEASED,
    QUEUE_RESOLVED,
    QUEUE_WAITING,
    STATUS_AVAILABLE,
    STATUS_BUSY,
    STATUS_OFFLINE,
    STATUS_UNAVAILABLE,
    AgentAssignment,
    AgentStatusChange,
    HumanAgent,
    QueueEntry,
)
from app.presence import Presence, PresenceUnavailable

log = logging.getLogger(__name__)


def _aware(value: datetime | None) -> datetime | None:
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


class QueueService:
    def __init__(self, runtime: Runtime, store: SessionStore, conversation_log: ConversationLog) -> None:
        self.rt = runtime
        self.db = runtime.db
        self.store = store
        self.log = conversation_log
        self.settings = runtime.settings
        self.presence = Presence(runtime.redis, runtime.settings.human_agent_heartbeat_ttl_seconds)
        self.forwarder = build_forwarder(runtime.settings)  # HUMAN_HANDOFF_PROVIDER

    # Handoff intake from Kafka
    async def handle_event(self, event: EventEnvelope, _record: Record) -> None:
        if event.event_type != EventType.HANDOFF_REQUESTED:
            return
        payload = event.payload
        handoff = payload.get("handoff") or _handoff_from_event(event)
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", event.tenant_id)
            already_open = await session.scalar(
                select(QueueEntry.id).where(
                    QueueEntry.tenant_id == event.tenant_id,
                    QueueEntry.conversation_id == event.conversation_id,
                    QueueEntry.status.in_(OPEN_STATES),
                )
            )
            if already_open is not None and already_open != event.event_id:
                return  # a second escalation of a conversation that is already queued or assigned
            created = await self.db.insert_ignore(
                session,
                QueueEntry,
                {
                    "id": event.event_id,
                    "tenant_id": event.tenant_id,
                    "conversation_id": event.conversation_id,
                    "customer_id": event.customer_id,
                    "source_event_id": event.event_id,
                    "status": QUEUE_WAITING,
                    "priority": int(payload.get("priority") or 1),
                    "reason": payload.get("reason", ""),
                    "intent": payload.get("intent", "unknown"),
                    "language": payload.get("language", "en"),
                    "sentiment": float(payload.get("sentiment") or 0.0),
                    "tier": payload.get("tier", "standard"),
                    "summary": payload.get("summary", ""),
                    "handoff": handoff,
                    "handler": payload.get("handler") or "",
                    "frustrated": bool(payload.get("frustrated")),
                    "rejected_by": [],
                    "enqueued_at": utcnow(),
                    "assignment_count": 0,
                    "timed_out": False,
                },
            )
            if created:
                await self._publish_summary(event, handoff)
                await self._dispatch(session, event.tenant_id)
                position, wait = await self._queue_position(session, event.tenant_id, event.event_id)
        if created:
            await self._announce_wait(event, position, wait)
        # Also on a redelivery (created is False): an earlier attempt may have stored the entry
        # and then failed to reach the external helpdesk. The receiver drops repeats by event ID.
        await self.forwarder.forward(event, handoff)

    async def _publish_summary(self, event: EventEnvelope, handoff: dict) -> None:
        key = f"handoff-summary:{event.event_id}"
        await self.rt.producer.publish(
            ESCALATIONS,
            EventEnvelope(
                event_id=derive_event_id(event.event_id, "handoff-summary"),
                event_type=EventType.HANDOFF_SUMMARY_CREATED,
                conversation_id=event.conversation_id,
                tenant_id=event.tenant_id,
                customer_id=event.customer_id,
                correlation_id=event.correlation_id,
                producer_service=self.settings.service_name,
                payload={"handoff": handoff, "idempotency_key": key},
            ),
        )

    async def _announce_wait(self, event: EventEnvelope, position: int, wait_seconds: int) -> None:
        minutes = max(1, round(wait_seconds / 60))
        await self.log.append(
            tenant_id=event.tenant_id,
            conversation_id=event.conversation_id,
            customer_id=event.customer_id,
            event_type=EventType.SYSTEM_MESSAGE,
            payload={
                "text": f"You're number {position} in line. Estimated wait: about {minutes} minute(s).",
                "sender": sender("system", "queue", "Support Queue"),
                "metadata": {"queue_position": position, "estimated_wait_seconds": wait_seconds},
            },
            idempotency_key=f"queue-wait:{event.event_id}",
            correlation_id=event.correlation_id,
        )

    # Queries and shared helpers
    async def _agents(self, session: AsyncSession, tenant_id: str) -> list[HumanAgent]:
        return list((await session.scalars(select(HumanAgent).where(HumanAgent.tenant_id == tenant_id))).all())

    async def _workload(self, session: AsyncSession, tenant_id: str) -> dict[str, int]:
        workload: dict[str, int] = {}
        rows = await session.execute(
            select(QueueEntry.assigned_to, func.count())
            .where(
                QueueEntry.tenant_id == tenant_id,
                QueueEntry.status.in_((QUEUE_ASSIGNED, QUEUE_ESCALATED)),
                QueueEntry.assigned_to.is_not(None),
            )
            .group_by(QueueEntry.assigned_to)
        )
        for agent_id, count in rows:
            workload[agent_id] = count
        offers = await session.execute(
            select(QueueEntry.offered_to, func.count())
            .where(QueueEntry.tenant_id == tenant_id, QueueEntry.status == QUEUE_OFFERED)
            .group_by(QueueEntry.offered_to)
        )
        for agent_id, count in offers:
            workload[agent_id] = workload.get(agent_id, 0) + count
        return workload

    async def _waiting(self, session: AsyncSession, tenant_id: str) -> list[QueueEntry]:
        rows = await session.scalars(
            select(QueueEntry)
            .where(QueueEntry.tenant_id == tenant_id, QueueEntry.status == QUEUE_WAITING)
            .order_by(QueueEntry.enqueued_at, QueueEntry.id)  # strict FIFO
        )
        return list(rows.all())

    async def _queue_position(self, session, tenant_id: str, entry_id: str) -> tuple[int, int]:
        waiting = await self._waiting(session, tenant_id)
        ids = [e.id for e in waiting]
        position = ids.index(entry_id) + 1 if entry_id in ids else 1
        agents = await self._agents(session, tenant_id)
        workload = await self._workload(session, tenant_id)
        return position, estimate_wait_seconds(position, agents, self.settings.average_handle_seconds, workload)

    async def _expire_offers(self, session, tenant_id: str) -> None:
        cutoff = utcnow() - timedelta(seconds=self.settings.offer_timeout_seconds)
        rows = await session.scalars(
            select(QueueEntry).where(QueueEntry.tenant_id == tenant_id, QueueEntry.status == QUEUE_OFFERED)
        )
        for entry in rows.all():
            if _aware(entry.offered_at) and _aware(entry.offered_at) < cutoff:
                # Do not re-offer straight back to the agent who ignored it.
                agent_id = entry.offered_to
                entry.rejected_by = [*(entry.rejected_by or []), agent_id]
                entry.status, entry.offered_to, entry.offered_at = QUEUE_WAITING, None, None
                self._history(session, entry, "offer_expired", agent_id, "system")
                await self._requeued(entry, agent_id, "offer_timeout")

    async def _dispatch(self, session: AsyncSession, tenant_id: str) -> None:
        """Offer waiting conversations, oldest first, to the first eligible agent (assignment.py)."""
        await self._expire_offers(session, tenant_id)
        await session.flush()
        waiting = await self._waiting(session, tenant_id)
        agents = await self._agents(session, tenant_id)
        workload = await self._workload(session, tenant_id)
        presence = await self._presence(tenant_id, agents)
        for entry in waiting:
            agent = pick_agent(entry, agents, workload, presence, self.settings.human_agent_assignment_strategy)
            if agent is None:
                continue
            entry.status, entry.offered_to, entry.offered_at = QUEUE_OFFERED, agent.id, utcnow()
            workload[agent.id] = workload.get(agent.id, 0) + 1
            self._history(session, entry, "offered", agent.id, "system")
            offer = len(entry.rejected_by or []) + entry.assignment_count
            await self.rt.producer.publish(
                AGENT_EVENTS,
                self._event(
                    entry, EventType.HUMAN_AGENT_ASSIGNED, f"{entry.id}:offer:{agent.id}:{offer}", "",
                    {"agent_id": agent.id, "agent_name": agent.name, "awaiting_acceptance": True},
                ),
            )  # fmt: skip
        depth = sum(1 for e in waiting if e.status == QUEUE_WAITING)
        HUMAN_QUEUE_DEPTH.labels(tenant_id).set(depth)
        QUEUE_DEPTH.labels("human_agents", tenant_id).set(depth)
        await self._publish_positions(waiting)

    async def _publish_positions(self, entries: list[QueueEntry]) -> None:
        """Queue state and position in each conversation's session snapshot (Redis), so the
        customer's status and Chat Service's recovery status show where they are."""
        position = 0
        for entry in entries:
            if entry.status == QUEUE_WAITING:
                position += 1
            try:
                await self.store.update(
                    entry.tenant_id,
                    entry.conversation_id,
                    queue_state=entry.status,
                    queue_position=position if entry.status == QUEUE_WAITING else 0,
                )
            except Exception:
                log.warning("queue position not written to the session", exc_info=True)

    async def _presence(self, tenant_id: str, agents: list[HumanAgent]) -> dict[str, datetime]:
        """Online agents (Redis heartbeat) and since when. If Redis cannot be read, fall back to
        the database: an agent seen within the heartbeat TTL counts as online."""
        try:
            return await self.presence.online(tenant_id, [a.id for a in agents])
        except PresenceUnavailable:
            log.warning("presence unavailable; using last_active_at")
            cutoff = utcnow() - timedelta(seconds=self.settings.human_agent_heartbeat_ttl_seconds)
            return {
                a.id: _aware(a.last_active_at) for a in agents if a.last_active_at and _aware(a.last_active_at) > cutoff
            }

    def _history(self, session, entry: QueueEntry, action: str, agent_id: str | None, actor: str) -> None:
        session.add(
            AgentAssignment(
                tenant_id=entry.tenant_id,
                queue_entry_id=entry.id,
                conversation_id=entry.conversation_id,
                agent_id=agent_id,
                action=action,
                actor_id=actor,
                created_at=utcnow(),
            )
        )

    async def _open_entry(self, session, tenant_id: str, conversation_id: str) -> QueueEntry:
        entry = await session.scalar(
            select(QueueEntry)
            .where(
                QueueEntry.tenant_id == tenant_id,
                QueueEntry.conversation_id == conversation_id,
                QueueEntry.status.in_(OPEN_STATES),
            )
            .order_by(QueueEntry.enqueued_at.desc())
            .with_for_update()
        )
        if entry is None:
            raise HTTPException(404, "conversation is not in the queue")
        return entry

    # Agents
    async def get_or_create_agent(self, principal: Principal) -> HumanAgent:
        async with self.db.session() as session:
            agent = await session.get(HumanAgent, principal.subject)
            if agent is None:
                agent = HumanAgent(
                    id=principal.subject,
                    tenant_id=principal.tenant_id,
                    name=principal.name or principal.subject,
                    status=STATUS_UNAVAILABLE,
                    languages=["en"],
                    skills=[],
                )
                session.add(agent)
            return agent

    async def set_status(self, principal: Principal, status: str) -> HumanAgent:
        """The agent's own choice: available, busy or unavailable ("offline" is accepted as the
        older name of unavailable)."""
        if status == STATUS_OFFLINE:
            status = STATUS_UNAVAILABLE
        await self.get_or_create_agent(principal)
        await self.heartbeat(principal)
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", principal.tenant_id)
            agent = await session.get(HumanAgent, principal.subject)
            if status == STATUS_AVAILABLE and agent.enabled is False:
                raise HTTPException(409, "your account is disabled by a supervisor")
            if status == STATUS_AVAILABLE and await self._active_count(session, agent.id) >= capacity_of(agent):
                raise HTTPException(409, "resolve or transfer a conversation before becoming available")
            await self._change_status(session, agent, status, by=principal.subject)
            if status != STATUS_AVAILABLE:
                await self._return_offers(session, agent)
            await self._dispatch(session, principal.tenant_id)
        await self.rt.publish_audit(principal, "agent.status_changed", resource=principal.subject, status=status)
        return agent

    async def _return_offers(self, session, agent: HumanAgent) -> None:
        rows = await session.scalars(
            select(QueueEntry).where(
                QueueEntry.tenant_id == agent.tenant_id,
                QueueEntry.status == QUEUE_OFFERED,
                QueueEntry.offered_to == agent.id,
            )
        )
        for entry in rows.all():
            entry.status, entry.offered_to, entry.offered_at = QUEUE_WAITING, None, None
            self._history(session, entry, "released", agent.id, agent.id)
            await self._requeued(entry, agent.id, "agent_not_available")

    async def _latest_entry(self, session, tenant_id: str, conversation_id: str) -> QueueEntry | None:
        return await session.scalar(
            select(QueueEntry)
            .where(QueueEntry.tenant_id == tenant_id, QueueEntry.conversation_id == conversation_id)
            .order_by(QueueEntry.enqueued_at.desc(), QueueEntry.id.desc())
            .limit(1)
        )

    async def list_agents(self, tenant_id: str) -> list[dict]:
        """Every agent of the tenant with what the supervisor needs to see about each one."""
        async with self.db.session() as session:
            agents = await self._agents(session, tenant_id)
            workload = await self._workload(session, tenant_id)
            entries = list(
                (
                    await session.scalars(
                        select(QueueEntry)
                        .where(QueueEntry.tenant_id == tenant_id)
                        .order_by(QueueEntry.enqueued_at.desc())
                        .limit(2000)
                    )
                ).all()
            )
        try:
            presence = await self.presence.online(tenant_id, [a.id for a in agents])
        except PresenceUnavailable:
            presence = await self._presence(tenant_id, agents)
        out = []
        for a in sorted(agents, key=lambda agent: (agent.assignment_order or 1_000_000, agent.name)):
            mine = [e for e in entries if e.assigned_to == a.id]
            current = next((e for e in mine if e.status in (QUEUE_ASSIGNED, QUEUE_ESCALATED)), None)
            offer = next((e for e in entries if e.status == QUEUE_OFFERED and e.offered_to == a.id), None)
            seen = _aware(a.last_active_at)
            out.append(
                {
                    "id": a.id,
                    "name": a.name,
                    "email": a.email or "",
                    # The agent's own choice while online; "offline" without a live heartbeat.
                    "status": effective_status(a, a.id in presence),
                    "chosen_status": STATUS_UNAVAILABLE if a.status == STATUS_OFFLINE else a.status,
                    "enabled": a.enabled is not False,
                    "online": a.id in presence,
                    "online_since": presence[a.id].isoformat() if a.id in presence else None,
                    "last_heartbeat": seen.isoformat() if seen else None,
                    "last_active_at": seen.isoformat() if seen else None,
                    "tenant_id": a.tenant_id,
                    "assignment_order": a.assignment_order,
                    "active_conversation_id": a.active_conversation_id,
                    "created_at": _aware(a.created_at).isoformat() if a.created_at else None,
                    "updated_at": _aware(a.updated_at).isoformat() if a.updated_at else None,
                    "languages": a.languages,
                    "skills": a.skills,
                    "max_concurrent": capacity_of(a),
                    "active_conversations": workload.get(a.id, 0) - (1 if offer else 0),
                    "current_conversation": _brief(current),
                    "pending_offer": _brief(offer),
                    "handled_count": sum(1 for e in mine if e.status == QUEUE_RESOLVED),
                    "accepted_count": sum(1 for e in mine if e.assigned_at is not None),
                    "rejected_count": sum(1 for e in entries if a.id in (e.rejected_by or [])),
                }
            )
        return out

    async def _next_order(self, session, tenant_id: str) -> int:
        highest = await session.scalar(
            select(func.max(HumanAgent.assignment_order)).where(HumanAgent.tenant_id == tenant_id)
        )
        return (highest or 0) + 1

    async def create_agent(self, principal: Principal, fields: dict) -> dict:
        async with self.db.session() as session:
            if await session.get(HumanAgent, fields["id"]) is not None:
                raise HTTPException(409, "an agent with this ID already exists")
            session.add(
                HumanAgent(
                    id=fields["id"],
                    tenant_id=principal.tenant_id,
                    name=fields["name"],
                    email=fields.get("email", ""),
                    status=STATUS_UNAVAILABLE,
                    languages=fields.get("languages") or ["en"],
                    skills=fields.get("skills") or [],
                    max_concurrent=int(fields.get("max_concurrent") or 3),
                    enabled=True,
                    assignment_order=fields.get("assignment_order")
                    or await self._next_order(session, principal.tenant_id),
                )
            )
        await self.rt.publish_audit(principal, "agent.created", resource=fields["id"])
        return next(a for a in await self.list_agents(principal.tenant_id) if a["id"] == fields["id"])

    async def update_agent(self, principal: Principal, agent_id: str, fields: dict) -> dict:
        """Profile edits and enable/disable. Availability is not changed here: an agent who is
        chatting stays busy until they resolve or transfer the conversation."""
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", principal.tenant_id)
            agent = await session.get(HumanAgent, agent_id)
            if agent is None or agent.tenant_id != principal.tenant_id:
                raise HTTPException(404, "agent not found")
            if fields.get("enabled") is False and agent.enabled is not False:
                if await self._active_count(session, agent.id):
                    raise HTTPException(409, f"{agent.name} is in a conversation: reassign it before disabling")
                agent.enabled = False
                await self._return_offers(session, agent)
                await self._change_status(session, agent, STATUS_UNAVAILABLE, by=f"supervisor:{principal.subject}")
            elif fields.get("enabled") is True:
                agent.enabled = True
            if "max_concurrent" in fields:
                new_limit = int(fields["max_concurrent"])
                if (await self._workload(session, agent.tenant_id)).get(agent.id, 0) > new_limit:
                    raise HTTPException(409, "capacity is below the conversations this agent already has")
                agent.max_concurrent = new_limit
            for name in ("name", "email", "languages", "skills"):
                if name in fields:
                    setattr(agent, name, fields[name])
            await session.flush()
            await self._dispatch(session, principal.tenant_id)
        await self.rt.publish_audit(principal, "agent.updated", resource=agent_id, fields=sorted(fields))
        return next(a for a in await self.list_agents(principal.tenant_id) if a["id"] == agent_id)

    async def view_queue(self, principal: Principal) -> dict:
        tenant_id = principal.tenant_id
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", tenant_id)
            await self._dispatch(session, tenant_id)
            await session.flush()
            waiting = await self._waiting(session, tenant_id)
            agents = await self._agents(session, tenant_id)
            workload = await self._workload(session, tenant_id)
            mine = await session.scalars(
                select(QueueEntry)
                .where(
                    QueueEntry.tenant_id == tenant_id,
                    QueueEntry.status.in_((QUEUE_ASSIGNED, QUEUE_ESCALATED)),
                    QueueEntry.assigned_to == principal.subject,
                )
                .order_by(QueueEntry.assigned_at.desc())
            )
            offers = await session.scalars(
                select(QueueEntry).where(
                    QueueEntry.tenant_id == tenant_id,
                    QueueEntry.status == QUEUE_OFFERED,
                    QueueEntry.offered_to == principal.subject,
                )
            )
            return {
                "waiting": [
                    {
                        **_entry_dict(e),
                        "position": index + 1,
                        "estimated_wait_seconds": estimate_wait_seconds(
                            index + 1, agents, self.settings.average_handle_seconds, workload
                        ),
                    }
                    for index, e in enumerate(waiting)
                ],
                "offers": [_entry_dict(e) for e in offers.all()],
                "assigned": [_entry_dict(e) for e in mine.all()],
            }

    # Transitions. Hot state and events are written inside the transaction, so a broker or
    # Redis failure rolls back the database change and the operation can simply be retried.
    async def accept(self, principal: Principal, conversation_id: str, correlation_id: str) -> dict:
        tenant_id = principal.tenant_id
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", tenant_id)
            entry = await self._open_entry(session, tenant_id, conversation_id)
            if entry.status in (QUEUE_ASSIGNED, QUEUE_ESCALATED) and entry.assigned_to == principal.subject:
                return _entry_dict(entry)  # a repeated accept by the owner: same result, no new events
            if entry.status not in (QUEUE_WAITING, QUEUE_OFFERED):
                raise HTTPException(409, "conversation was already taken")
            if entry.status == QUEUE_OFFERED and entry.offered_to != principal.subject:
                raise HTTPException(409, "conversation is offered to another agent")
            agent = await session.get(HumanAgent, principal.subject)
            if agent is None or agent.tenant_id != tenant_id:
                raise HTTPException(403, "agent profile not found")
            if await self._active_count(session, agent.id) >= capacity_of(agent):
                raise HTTPException(409, "agent is at capacity: finish a conversation first")
            now = utcnow()
            entry.status, entry.assigned_to, entry.assigned_at = QUEUE_ASSIGNED, agent.id, now
            entry.offered_to, entry.offered_at = None, None
            entry.assignment_count += 1
            agent.last_assigned_at = now
            agent.active_conversation_id = entry.conversation_id
            self._history(session, entry, "accepted", agent.id, principal.subject)
            await self._on_assigned(entry, agent, correlation_id)
            await session.flush()
            # Busy only when this conversation fills the agent's capacity. A free slot stays Available.
            if await self._active_count(session, agent.id) >= capacity_of(agent):
                await self._change_status(
                    session, agent, STATUS_BUSY, by="system:accept", entry=entry, correlation_id=correlation_id
                )
            result = _entry_dict(entry)
        await self.rt.publish_audit(
            principal, "conversation.accepted", resource=conversation_id, conversation_id=conversation_id
        )
        return result

    async def _on_assigned(self, entry: QueueEntry, agent: HumanAgent, correlation_id: str) -> None:
        key = f"{entry.id}:assign:{entry.assignment_count}"
        await self.store.update(
            entry.tenant_id,
            entry.conversation_id,
            assigned_agent_type="human",
            assigned_agent_id=agent.id,
            assigned_agent_name=agent.name,
            workflow_state=WORKFLOW_HUMAN,
        )
        await self.log.append(
            tenant_id=entry.tenant_id,
            conversation_id=entry.conversation_id,
            customer_id=entry.customer_id,
            event_type=EventType.SYSTEM_MESSAGE,
            payload={
                "text": f"{agent.name} has joined the conversation.",
                "sender": sender("system", "queue", "Support Queue"),
            },
            idempotency_key=f"joined:{key}",
            correlation_id=correlation_id,
        )
        event = self._event(
            entry,
            EventType.AGENT_ASSIGNED,
            key,
            correlation_id,
            {
                "agent_id": agent.id,
                "agent_name": agent.name,
                "priority": entry.priority,
                "reason": entry.reason,
                "wait_seconds": max(0, int((utcnow() - _aware(entry.enqueued_at)).total_seconds())),
            },
        )
        await self.rt.producer.publish(AGENT_EVENTS, event)
        await self.rt.producer.publish(
            AGENT_EVENTS,
            self._event(entry, EventType.HUMAN_AGENT_ACCEPTED, f"{key}:accepted", correlation_id, event.payload),
        )
        await self.rt.producer.publish(
            ANALYTICS, event.model_copy(update={"event_id": derive_event_id(event.event_id, "analytics")})
        )
        await self.rt.publish_notification(
            tenant_id=entry.tenant_id,
            recipient_id=entry.customer_id,
            conversation_id=entry.conversation_id,
            customer_id=entry.customer_id,
            kind="agent_assigned",
            title="An agent has joined",
            body=f"{agent.name} is now helping you.",
            event_id=derive_event_id(key, "notification"),
            correlation_id=correlation_id,
        )

    def _event(self, entry: QueueEntry, event_type: EventType, key: str, correlation_id, payload) -> EventEnvelope:
        return EventEnvelope(
            event_id=derive_event_id(key, event_type.value),
            event_type=event_type,
            conversation_id=entry.conversation_id,
            tenant_id=entry.tenant_id,
            customer_id=entry.customer_id,
            correlation_id=correlation_id or new_id(),
            producer_service=self.settings.service_name,
            payload={**payload, "idempotency_key": key},
        )

    async def reject(self, principal: Principal, conversation_id: str, correlation_id: str = "") -> dict:
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", principal.tenant_id)
            entry = await self._open_entry(session, principal.tenant_id, conversation_id)
            if principal.subject in (entry.rejected_by or []) and entry.offered_to != principal.subject:
                return _entry_dict(entry)  # a repeated reject: already back in the queue
            if entry.status != QUEUE_OFFERED or entry.offered_to != principal.subject:
                raise HTTPException(409, "conversation is not offered to you")
            entry.rejected_by = [*(entry.rejected_by or []), principal.subject]
            self._history(session, entry, "rejected", principal.subject, principal.subject)
            entry.status, entry.offered_to, entry.offered_at = QUEUE_WAITING, None, None
            key = f"{entry.id}:reject:{len(entry.rejected_by or [])}"
            await self.rt.producer.publish(
                AGENT_EVENTS,
                self._event(
                    entry,
                    EventType.HUMAN_AGENT_REJECTED,
                    key,
                    correlation_id,
                    {"agent_id": principal.subject, "reason": "rejected"},
                ),
            )
            await self._requeued(entry, principal.subject, "rejected")
            await session.flush()
            await self._dispatch(session, principal.tenant_id)
            result = _entry_dict(entry)
        await self.rt.publish_audit(
            principal, "conversation.rejected", resource=conversation_id, conversation_id=conversation_id
        )
        return result

    async def _assigned_entry(self, session, principal: Principal, conversation_id: str) -> QueueEntry:
        entry = await self._open_entry(session, principal.tenant_id, conversation_id)
        if entry.assigned_to != principal.subject:
            raise HTTPException(403, "conversation is not assigned to you")
        return entry

    async def transfer(
        self, principal: Principal, conversation_id: str, target_agent_id: str | None, correlation_id: str
    ) -> dict:
        tenant_id = principal.tenant_id
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", tenant_id)
            latest = await self._latest_entry(session, tenant_id, conversation_id)
            if latest is not None and latest.assigned_to != principal.subject:
                done = await session.scalar(
                    select(AgentAssignment.id).where(
                        AgentAssignment.queue_entry_id == latest.id,
                        AgentAssignment.action == "transferred",
                        AgentAssignment.actor_id == principal.subject,
                    )
                )
                if done is not None:
                    return _entry_dict(latest)  # a repeated transfer: it already happened
            entry = await self._assigned_entry(session, principal, conversation_id)
            entry.assignment_count += 1
            key = f"{entry.id}:transfer:{entry.assignment_count}"
            self._history(session, entry, "transferred", target_agent_id, principal.subject)
            if target_agent_id is None:
                await self._release_to_virtual(entry, key, correlation_id)
            else:
                target = await session.get(HumanAgent, target_agent_id)
                if target is None or target.tenant_id != tenant_id or target.id == principal.subject:
                    raise HTTPException(404, "target agent not found")
                await self._require_free(session, target)
                await self._transfer_to_human(entry, target, key, correlation_id)
            await session.flush()
            await self._release_agent(session, principal.subject)
            await self._dispatch(session, tenant_id)
            result = _entry_dict(entry)
        await self.rt.publish_audit(
            principal,
            "conversation.transferred",
            resource=conversation_id,
            conversation_id=conversation_id,
            target=target_agent_id or "virtual",
        )
        return result

    async def _release_to_virtual(self, entry, key, correlation_id) -> None:
        entry.status, entry.assigned_to = QUEUE_RELEASED, None
        await self.store.update(
            entry.tenant_id,
            entry.conversation_id,
            assigned_agent_type="virtual",
            assigned_agent_id="",
            assigned_agent_name="",
            workflow_state=WORKFLOW_VIRTUAL,
            negative_count=0,
            uncertain_count=0,
        )
        await self.rt.producer.publish(
            AGENT_EVENTS,
            self._event(entry, EventType.AGENT_RELEASED, key, correlation_id, {"workflow_state": WORKFLOW_VIRTUAL}),
        )
        await self._system_message(entry, "You've been transferred back to our virtual assistant.", key, correlation_id)

    async def _transfer_to_human(self, entry, target: HumanAgent, key, correlation_id) -> None:
        entry.status, entry.assigned_to = QUEUE_OFFERED, None
        entry.offered_to, entry.offered_at = target.id, utcnow()
        await self.store.update(
            entry.tenant_id,
            entry.conversation_id,
            assigned_agent_type="virtual",
            assigned_agent_id="",
            assigned_agent_name="",
            workflow_state=WORKFLOW_WAITING_HUMAN,
        )
        transferred = {"target_agent_id": target.id, "target_agent_name": target.name}
        await self.rt.producer.publish(
            AGENT_EVENTS,
            self._event(entry, EventType.AGENT_TRANSFERRED, key, correlation_id, transferred),
        )
        await self.rt.producer.publish(
            AGENT_EVENTS,
            self._event(entry, EventType.CONVERSATION_TRANSFERRED, f"{key}:named", correlation_id, transferred),
        )
        await self._system_message(entry, f"You're being transferred to {target.name}.", key, correlation_id)

    async def _system_message(self, entry, text: str, key: str, correlation_id: str) -> None:
        await self.log.append(
            tenant_id=entry.tenant_id,
            conversation_id=entry.conversation_id,
            customer_id=entry.customer_id,
            event_type=EventType.SYSTEM_MESSAGE,
            payload={"text": text, "sender": sender("system", "queue", "Support Queue")},
            idempotency_key=f"system:{key}",
            correlation_id=correlation_id,
        )

    async def resolve(self, principal: Principal, conversation_id: str, correlation_id: str) -> dict:
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", principal.tenant_id)
            latest = await self._latest_entry(session, principal.tenant_id, conversation_id)
            if latest is not None and latest.status == QUEUE_RESOLVED and latest.assigned_to == principal.subject:
                return _entry_dict(latest)  # a repeated resolve: same result, no new events
            entry = await self._assigned_entry(session, principal, conversation_id)
            key = f"{entry.id}:resolve"
            self._history(session, entry, "resolved", principal.subject, principal.subject)
            entry.status, entry.resolved_at = QUEUE_RESOLVED, utcnow()
            await self._system_message(
                entry, "This conversation has been resolved. Thanks for contacting us!", key, correlation_id
            )
            await self.store.update(entry.tenant_id, conversation_id, workflow_state=WORKFLOW_RESOLVED)
            event = self._event(
                entry, EventType.CONVERSATION_RESOLVED, key, correlation_id,
                {"resolved_by": principal.subject, "agent_name": principal.name},
            )  # fmt: skip
            await self.rt.producer.publish(SESSION_EVENTS, event)
            await self.rt.producer.publish(
                SESSION_EVENTS,
                self._event(
                    entry, EventType.CONVERSATION_RESOLVED_NAMED, f"{key}:named", correlation_id, event.payload
                ),
            )
            await self.rt.publish_notification(
                tenant_id=entry.tenant_id,
                recipient_id=entry.customer_id,
                conversation_id=conversation_id,
                customer_id=entry.customer_id,
                kind="conversation_resolved",
                title="Your conversation was resolved",
                body="Please rate your support experience.",
                event_id=derive_event_id(key, "notification"),
                correlation_id=correlation_id,
            )
            await session.flush()
            await self._release_agent(session, principal.subject)
            await self._dispatch(session, principal.tenant_id)
            result = _entry_dict(entry)
        await self.rt.publish_audit(
            principal, "conversation.resolved", resource=conversation_id, conversation_id=conversation_id
        )
        return result

    async def escalate(self, principal: Principal, conversation_id: str, reason: str, correlation_id: str) -> dict:
        async with self.db.session() as session:
            entry = await self._assigned_entry(session, principal, conversation_id)
            entry.status = QUEUE_ESCALATED
            entry.priority += 1
            entry.reason = reason or entry.reason
            event = self._event(
                entry, EventType.CONVERSATION_ESCALATED, f"{entry.id}:escalate:{entry.priority}", correlation_id,
                {"escalated_by": principal.subject, "reason": reason},
            )  # fmt: skip
            await self.rt.producer.publish(ESCALATIONS, event)
            await self.rt.producer.publish(
                ESCALATIONS,
                self._event(
                    entry,
                    EventType.CONVERSATION_ESCALATED_NAMED,
                    f"{entry.id}:escalate-named:{entry.priority}",
                    correlation_id,
                    event.payload,
                ),
            )
            result = _entry_dict(entry)
        await self.rt.publish_audit(
            principal,
            "conversation.escalated",
            resource=conversation_id,
            conversation_id=conversation_id,
            reason=reason,
        )
        return result

    async def reassign(
        self, principal: Principal, conversation_id: str, target_agent_id: str, correlation_id: str
    ) -> dict:
        """Move ownership to another agent in this tenant. The row lock stops a double accept."""
        tenant_id = principal.tenant_id
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", tenant_id)
            entry = await self._open_entry(session, tenant_id, conversation_id)
            if entry.assigned_to != principal.subject and principal.role != ROLE_ADMIN:
                raise HTTPException(403, "conversation is not assigned to you")
            if entry.status not in (QUEUE_ASSIGNED, QUEUE_ESCALATED):
                raise HTTPException(409, "conversation is not owned by a human agent")
            target = await session.get(HumanAgent, target_agent_id)
            if target is None or target.tenant_id != tenant_id or target.id == entry.assigned_to:
                raise HTTPException(404, "target agent not found")
            await self._require_free(session, target)
            previous_owner = entry.assigned_to
            entry.assignment_count += 1
            self._history(session, entry, "reassigned", target.id, principal.subject)
            entry.status = QUEUE_ASSIGNED
            entry.assigned_to = target.id
            entry.assigned_at = utcnow()
            entry.offered_to, entry.offered_at = None, None
            key = f"{entry.id}:reassign:{entry.assignment_count}"
            await self.store.update(
                tenant_id,
                conversation_id,
                assigned_agent_type="human",
                assigned_agent_id=target.id,
                assigned_agent_name=target.name,
                workflow_state=WORKFLOW_HUMAN,
            )
            body = {"target_agent_id": target.id, "target_agent_name": target.name, "reassigned_by": principal.subject}
            await self.rt.producer.publish(
                AGENT_EVENTS,
                self._event(entry, EventType.CONVERSATION_TRANSFERRED, key, correlation_id, body),
            )
            await self._system_message(entry, f"{target.name} now owns this conversation.", key, correlation_id)
            target.active_conversation_id = entry.conversation_id
            await self._change_status(
                session, target, STATUS_BUSY, by="system:reassign", entry=entry, correlation_id=correlation_id
            )
            await session.flush()
            if previous_owner:
                await self._release_agent(session, previous_owner)
            await self._dispatch(session, tenant_id)
            result = _entry_dict(entry)
        await self.rt.publish_audit(
            principal,
            "conversation.reassigned",
            resource=conversation_id,
            conversation_id=conversation_id,
            target=target_agent_id,
        )
        return result

    async def _active_count(self, session, agent_id: str) -> int:
        return int(
            await session.scalar(
                select(func.count()).where(
                    QueueEntry.assigned_to == agent_id,
                    QueueEntry.status.in_((QUEUE_ASSIGNED, QUEUE_ESCALATED)),
                )
            )
            or 0
        )

    async def _require_free(self, session, target: HumanAgent) -> None:
        """A conversation only moves to an agent who is enabled, available, and under capacity."""
        if target.enabled is False:
            raise HTTPException(409, f"{target.name} is disabled")
        if target.status != STATUS_AVAILABLE:
            label = "unavailable" if target.status == STATUS_OFFLINE else target.status
            raise HTTPException(409, f"{target.name} is {label}")
        workload = await self._workload(session, target.tenant_id)
        if workload.get(target.id, 0) >= capacity_of(target):
            raise HTTPException(409, f"{target.name} is at capacity")

    async def _release_agent(self, session, agent_id: str) -> None:
        """A busy agent becomes available again once they are under max_concurrent."""
        agent = await session.get(HumanAgent, agent_id)
        if agent is None:
            return
        remaining = await self._active_count(session, agent_id)
        if remaining == 0:
            agent.active_conversation_id = None
        if agent.status == STATUS_BUSY and remaining < capacity_of(agent):
            await self._change_status(session, agent, STATUS_AVAILABLE, by="system:released")

    async def _change_status(
        self,
        session,
        agent: HumanAgent,
        status: str,
        *,
        by: str,
        entry: QueueEntry | None = None,
        correlation_id: str = "",
    ) -> None:
        previous = agent.status
        agent.status = status
        agent.last_active_at = utcnow()
        await session.flush()
        if previous == status:
            return
        conversation_id = entry.conversation_id if entry else agent.active_conversation_id
        session.add(
            AgentStatusChange(
                tenant_id=agent.tenant_id, agent_id=agent.id, previous_status=previous or "", status=status,
                changed_by=by, conversation_id=conversation_id, created_at=utcnow(),
            )
        )  # fmt: skip
        stamp = utcnow().isoformat()
        key = f"status:{agent.id}:{stamp}"
        await self.rt.producer.publish(
            AGENT_EVENTS,
            EventEnvelope(
                event_id=derive_event_id(f"{agent.id}:{status}:{stamp}", "status"),
                event_type=EventType.HUMAN_AGENT_STATUS_CHANGED,
                tenant_id=agent.tenant_id,
                conversation_id=conversation_id,
                customer_id=entry.customer_id if entry else None,
                correlation_id=correlation_id or new_id(),
                producer_service=self.settings.service_name,
                payload={
                    "agent_id": agent.id,
                    "agent_name": agent.name,
                    "previous_status": previous,
                    "status": status,
                    "changed_by": by,
                    "timestamp": stamp,
                    "idempotency_key": key,
                },
            ),
        )

    async def _requeued(self, entry: QueueEntry, agent_id: str | None, reason: str) -> None:
        count = len(entry.rejected_by or [])
        await self.rt.producer.publish(
            AGENT_EVENTS,
            self._event(
                entry, EventType.CONVERSATION_REQUEUED, f"{entry.id}:requeue:{count}", "",
                {"agent_id": agent_id, "reason": reason},
            ),
        )  # fmt: skip

    async def heartbeat(self, principal: Principal) -> None:
        """The agent's dashboard is open: refresh their Redis heartbeat (online), and record
        the time in the database at most every 10 seconds (the fallback when Redis is down)."""
        try:
            _, came_online = await self.presence.beat(principal.tenant_id, principal.subject)
        except Exception:
            log.warning("presence heartbeat not written", exc_info=True)
            came_online = False
        async with self.db.session() as session:
            agent = await session.get(HumanAgent, principal.subject)
            if agent is None:
                return
            seen = _aware(agent.last_active_at)
            if seen is None or (utcnow() - seen).total_seconds() > 10:
                agent.last_active_at = utcnow()
            if came_online:
                # Coming online can make queued conversations assignable.
                await self.db.lock_tenant(session, "queue", principal.tenant_id)
                await self._dispatch(session, principal.tenant_id)

    touch = heartbeat  # older name

    async def agent_conversations(self, tenant_id: str, agent_id: str, include_closed: bool) -> list[dict]:
        async with self.db.session() as session:
            agent = await session.get(HumanAgent, agent_id)
            if agent is None or agent.tenant_id != tenant_id:
                raise HTTPException(404, "agent not found")
            query = select(QueueEntry).where(
                QueueEntry.tenant_id == tenant_id,
                (QueueEntry.assigned_to == agent_id) | (QueueEntry.offered_to == agent_id),
            )
            if not include_closed:
                query = query.where(QueueEntry.status.in_(OPEN_STATES))
            rows = await session.scalars(query.order_by(QueueEntry.enqueued_at.desc()).limit(200))
            return [_entry_dict(e) for e in rows.all()]

    async def assignment_history(self, tenant_id: str, conversation_id: str) -> list[dict]:
        async with self.db.session() as session:
            rows = await session.scalars(
                select(AgentAssignment)
                .where(AgentAssignment.tenant_id == tenant_id, AgentAssignment.conversation_id == conversation_id)
                .order_by(AgentAssignment.created_at, AgentAssignment.id)
            )
            return [
                {
                    "action": r.action,
                    "agent_id": r.agent_id,
                    "actor_id": r.actor_id,
                    "queue_entry_id": r.queue_entry_id,
                    "at": _aware(r.created_at).isoformat(),
                }
                for r in rows.all()
            ]

    # Supervisor
    async def overview(self, tenant_id: str) -> dict:
        """Every open queue entry of the tenant, with the agents' names: the supervisor's view."""
        async with self.db.session() as session:
            await self.db.lock_tenant(session, "queue", tenant_id)
            await self._dispatch(session, tenant_id)
            await session.flush()
            names = {a.id: a.name for a in await self._agents(session, tenant_id)}
            rows = await session.scalars(
                select(QueueEntry)
                .where(QueueEntry.tenant_id == tenant_id, QueueEntry.status.in_(OPEN_STATES))
                .order_by(QueueEntry.priority.desc(), QueueEntry.enqueued_at)
            )
            entries = []
            for e in rows.all():
                entry = _entry_dict(e)
                entry["offered_to_name"] = names.get(e.offered_to or "", "")
                entry["assigned_to_name"] = names.get(e.assigned_to or "", "")
                entries.append(entry)
        return {"entries": entries}

    async def supervisor_transfer(
        self, principal: Principal, conversation_id: str, note: str, correlation_id: str
    ) -> dict:
        """A supervisor moves a conversation from the virtual agents to the human queue.

        The request goes through the same path as an automatic escalation: an
        ESCALATION_REQUESTED event that the Supervisor virtual agent turns into the customer's
        transfer message and a HANDOFF_REQUESTED for the queue. So the customer, the queue and
        the analytics see one kind of transfer, whoever started it."""
        state = await self.store.get(principal.tenant_id, conversation_id)
        if state is None:
            raise HTTPException(404, "conversation not found")
        if state.workflow_state != WORKFLOW_VIRTUAL:
            raise HTTPException(409, f"the conversation is not with a virtual agent ({state.workflow_state})")
        intent = state.last_intent or "unknown"
        event = EventEnvelope(
            event_id=derive_event_id(f"{conversation_id}:{state.seq}", "supervisor-transfer"),
            event_type=EventType.ESCALATION_REQUESTED,
            conversation_id=conversation_id,
            tenant_id=principal.tenant_id,
            customer_id=state.customer_id,
            correlation_id=correlation_id or new_id(),
            producer_service=self.settings.service_name,
            payload={
                "reason": "supervisor_decision",
                "agent": "supervisor",
                "intent": intent,
                "priority": 2,
                "sentiment": 0.0,
                "language": state.language or "en",
                "tier": state.customer_tier or "standard",
                "summary": note,
                "requested_by": principal.subject,
            },
        )
        await self.rt.producer.publish(ESCALATIONS, event)
        await self.rt.publish_audit(
            principal,
            "conversation.transfer_requested",
            resource=conversation_id,
            conversation_id=conversation_id,
            reason="supervisor_decision",
        )
        return {"conversation_id": conversation_id, "status": "transfer_requested", "event_id": event.event_id}


def _handoff_from_event(event: EventEnvelope) -> dict:
    payload = event.payload
    sentiment = float(payload.get("sentiment") or 0.0)
    return build_handoff(
        tenant_id=event.tenant_id,
        conversation_id=event.conversation_id or "",
        customer_id=event.customer_id or "",
        original_request=str(payload.get("text") or payload.get("summary") or ""),
        intent=str(payload.get("intent") or "unknown"),
        virtual_agent=str(payload.get("handler") or "supervisor"),
        history_summary=str(payload.get("summary") or ""),
        sentiment=sentiment,
        frustrated=bool(payload.get("frustrated")),
        reason=str(payload.get("reason") or "unspecified"),
        actions_attempted=[str(payload.get("handler") or "supervisor")],
        timestamp=event.timestamp.isoformat(),
    )


def effective_status(agent: HumanAgent, online: bool) -> str:
    """available, busy or unavailable as the agent chose it; offline without a heartbeat."""
    if not online:
        return STATUS_OFFLINE
    return STATUS_UNAVAILABLE if agent.status == STATUS_OFFLINE else agent.status


def _brief(e: QueueEntry | None) -> dict | None:
    if e is None:
        return None
    return {"conversation_id": e.conversation_id, "customer_id": e.customer_id, "status": e.status, "reason": e.reason}


def _entry_dict(e: QueueEntry) -> dict:
    return {
        "conversation_id": e.conversation_id,
        "customer_id": e.customer_id,
        "status": e.status,
        "priority": e.priority,
        "reason": e.reason,
        "intent": e.intent,
        "language": e.language,
        "sentiment": e.sentiment,
        "tier": e.tier,
        "summary": e.summary,
        "handoff": e.handoff,
        "handler": e.handler,
        "timed_out": e.timed_out,
        "frustrated": e.frustrated,
        "offered_to": e.offered_to,
        "assigned_to": e.assigned_to,
        "enqueued_at": e.enqueued_at.isoformat() if e.enqueued_at else None,
        "assigned_at": e.assigned_at.isoformat() if e.assigned_at else None,
    }
