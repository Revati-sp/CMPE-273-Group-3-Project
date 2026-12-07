"""A Kafka worker hosting one virtual agent, plus the supervisor's handoff workflow."""

from __future__ import annotations

import asyncio
import logging
import time

from engagehub_common.agent_stats import AgentStats
from engagehub_common.events import EventEnvelope, EventType, agent_response_event, derive_event_id, sender, utcnow
from engagehub_common.handoff import build_handoff
from engagehub_common.llm import LLMProvider
from engagehub_common.messaging.bus import EventProducer, Record
from engagehub_common.metrics import (
    AGENT_PROCESSING_SECONDS,
    AGENT_TASKS_ESCALATED,
    AGENT_TASKS_FAILED,
    AGENT_TASKS_PROCESSED,
    AGENT_TASKS_RECEIVED,
    AGENT_TASKS_RETRIED,
)
from engagehub_common.service import Runtime
from engagehub_common.session.history import HistoryClient, HistoryUnavailable
from engagehub_common.session.log import ConversationLog
from engagehub_common.session.store import WORKFLOW_VIRTUAL, WORKFLOW_WAITING_HUMAN, SessionStore
from engagehub_common.topics import AGENT_EVENTS, AGENT_RESPONSES, ESCALATIONS, agent_task_topic

from app.agents import AgentReply, AgentTask, VirtualAgent
from app.clients import DependencyUnavailable
from app.contracts import contract_for

log = logging.getLogger(__name__)


class AgentWorker:
    def __init__(
        self,
        agent: VirtualAgent,
        runtime: Runtime,
        store: SessionStore,
        producer: EventProducer,
        history: HistoryClient,
        llm: LLMProvider,
    ) -> None:
        self.agent = agent
        self.runtime = runtime
        self.store = store
        self.producer = producer
        self.history = history
        self.llm = llm
        self.service = runtime.settings.service_name
        self.log = ConversationLog(store, producer, self.service, restore=history.restore_session)
        self.stats = AgentStats(runtime.redis)

    async def handle_task(self, event: EventEnvelope, record: Record) -> None:
        if event.event_type != EventType.AGENT_TASK:
            return
        agent_type = self.agent.agent_type
        AGENT_TASKS_RECEIVED.labels(agent_type).inc()
        if await self._redelivered(event.event_id):
            AGENT_TASKS_RETRIED.labels(agent_type).inc()
        started = time.perf_counter()
        await self.stats.task_started(agent_type)
        try:
            outcome = await self._handle_task(event, record)
        except Exception as exc:
            await self.stats.task_finished(
                event.tenant_id, agent_type, event.conversation_id or "", ok=False,
                response_ms=(time.perf_counter() - started) * 1000,
            )  # fmt: skip
            # Counted per attempt: the consumer runner retries, then dead-letters.
            AGENT_TASKS_FAILED.labels(agent_type, type(exc).__name__).inc()
            log.warning(
                "agent task failed",
                extra=self._task_fields(event, outcome="failed", error=type(exc).__name__),
            )
            raise
        finally:
            AGENT_PROCESSING_SECONDS.labels(agent_type).observe(time.perf_counter() - started)
        AGENT_TASKS_PROCESSED.labels(agent_type, outcome).inc()
        await self.stats.task_finished(
            event.tenant_id, agent_type, event.conversation_id or "", ok=outcome != "skipped",
            response_ms=(time.perf_counter() - started) * 1000,
        )  # fmt: skip
        log.info("agent task processed", extra=self._task_fields(event, outcome=outcome))

    async def _handle_task(self, event: EventEnvelope, _record: Record) -> str:
        state = await self.store.get(event.tenant_id, event.conversation_id)
        if state is not None and state.workflow_state != WORKFLOW_VIRTUAL:
            log.info("skipping stale task: conversation has moved on")
            return "skipped"
        task = AgentTask(
            tenant_id=event.tenant_id,
            customer_id=event.customer_id,
            text=event.payload["text"],
            source_message_id=event.payload["source_message_id"],
            language=event.payload.get("language", "en"),
        )
        outcome = "replied"
        try:
            reply = await self.agent.respond(task)
        except DependencyUnavailable as exc:
            log.warning("agent dependency unavailable", extra={"error": str(exc)})
            outcome = "degraded"
            reply = AgentReply(
                "I'm having trouble reaching our systems right now, so I'm connecting you with a person.",
                escalate_reason="dependency_unavailable",
            )
        await self._post_reply(event, reply)
        if reply.escalate_reason:
            AGENT_TASKS_ESCALATED.labels(self.agent.agent_type, reply.escalate_reason).inc()
            if outcome == "replied":
                outcome = "escalated"
        return outcome

    def _task_fields(self, event: EventEnvelope, *, outcome: str, error: str | None = None) -> dict:
        contract = contract_for(self.agent.agent_type)
        fields = {
            "agent_type": self.agent.agent_type,
            "outcome": outcome,
            "instance": self.runtime.settings.pod_name,
            "tenant_id": event.tenant_id,
            "conversation_id": event.conversation_id,
            "message_id": event.message_id,
            "event_id": event.event_id,
            "intent": event.payload.get("intent"),
            "correlation_id": event.correlation_id,
            "topic": agent_task_topic(self.agent.agent_type),
            "consumer_group": contract.consumer_group,
        }
        if error:
            fields["error"] = error
        return fields

    async def _redelivered(self, event_id: str) -> bool:
        """True when this event id was already attempted. A crash before commit redelivers it."""
        redis = self.runtime.redis
        if redis is None:
            return False
        key = f"eh:agent-attempt:{self.agent.agent_type}:{event_id}"
        try:
            first = await redis.set(key, "1", ex=7 * 24 * 3600, nx=True)
        except Exception:
            log.warning("attempt marker unavailable", extra={"event_id": event_id, "agent_type": self.agent.agent_type})
            return False
        return not first

    async def _post_reply(self, event: EventEnvelope, reply: AgentReply) -> None:
        # The key is derived from the source message, so a redelivered task reuses the same reply.
        result = await self.log.append(
            tenant_id=event.tenant_id,
            conversation_id=event.conversation_id,
            customer_id=event.customer_id,
            event_type=EventType.AGENT_MESSAGE,
            payload={
                "text": reply.text,
                "sender": sender("virtual_agent", self.agent.agent_type, self.agent.display_name),
                "metadata": reply.metadata,
                "source_message_id": event.payload["source_message_id"],
            },
            idempotency_key=f"reply:{event.payload['source_message_id']}:{self.agent.agent_type}",
            correlation_id=event.correlation_id,
        )
        await self._publish_agent_response(event, reply, result.event)
        if reply.notification:
            await self.runtime.publish_notification(
                tenant_id=event.tenant_id,
                recipient_id=event.customer_id,
                conversation_id=event.conversation_id,
                customer_id=event.customer_id,
                event_id=derive_event_id(event.event_id, "notification"),
                correlation_id=event.correlation_id,
                **reply.notification,
            )
        if reply.escalate_reason:
            await self.producer.publish(
                ESCALATIONS,
                EventEnvelope(
                    event_id=derive_event_id(event.event_id, "agent-escalation"),
                    event_type=EventType.ESCALATION_REQUESTED,
                    conversation_id=event.conversation_id,
                    tenant_id=event.tenant_id,
                    customer_id=event.customer_id,
                    correlation_id=event.correlation_id,
                    producer_service=self.service,
                    payload={
                        **{k: event.payload.get(k) for k in ("intent", "sentiment", "language", "tier", "priority")},
                        "reason": reply.escalate_reason,
                        "agent": self.agent.agent_type,
                    },
                ),
            )

    async def _publish_agent_response(self, task: EventEnvelope, reply: AgentReply, sequenced: EventEnvelope) -> None:
        """Publish the reply to agent.responses, where chat-service commits it to the customer reply log.

        Reusing the sequenced reply's message ID means a redelivered task produces an
        identical record, and chat-service stores it only once.
        """
        await self.producer.publish(
            AGENT_RESPONSES,
            agent_response_event(
                event_id=derive_event_id(task.event_id, "agent-response"),
                conversation_id=task.conversation_id,
                tenant_id=task.tenant_id,
                customer_id=task.customer_id,
                message_id=sequenced.message_id,
                text=reply.text,
                sender_id=self.agent.agent_type,
                sender_name=self.agent.display_name,
                producer_service=self.service,
                correlation_id=task.correlation_id,
                metadata=reply.metadata,
                source_message_id=task.payload["source_message_id"],
            ),
        )
        key = f"virtual-agent-response:{sequenced.message_id}"
        await self.producer.publish(
            AGENT_EVENTS,
            EventEnvelope(
                event_id=derive_event_id(task.event_id, "virtual-agent-response-created"),
                event_type=EventType.VIRTUAL_AGENT_RESPONSE_CREATED,
                conversation_id=task.conversation_id,
                tenant_id=task.tenant_id,
                customer_id=task.customer_id,
                correlation_id=task.correlation_id,
                producer_service=self.service,
                payload={
                    "agent": self.agent.agent_type,
                    "agent_name": self.agent.display_name,
                    "message_id": sequenced.message_id,
                    "source_message_id": task.payload["source_message_id"],
                    "escalate_reason": reply.escalate_reason,
                    "idempotency_key": key,
                },
            ),
        )

    async def handle_escalation(self, event: EventEnvelope, _record: Record) -> None:
        """Supervisor: summarise the conversation and hand it to the human queue."""
        if event.event_type != EventType.ESCALATION_REQUESTED:
            return
        state = await self.store.get(event.tenant_id, event.conversation_id)
        if state is not None and state.workflow_state != WORKFLOW_VIRTUAL:
            return  # A handoff already happened for an earlier escalation.
        summary = await self._summarize(event)
        await self.store.update(event.tenant_id, event.conversation_id, workflow_state=WORKFLOW_WAITING_HUMAN)
        await self.stats.escalated(
            event.tenant_id, event.payload.get("agent") or "supervisor", event.conversation_id or ""
        )
        await self.log.append(
            tenant_id=event.tenant_id,
            conversation_id=event.conversation_id,
            customer_id=event.customer_id,
            event_type=EventType.SYSTEM_MESSAGE,
            payload={
                "text": transfer_message(event.payload.get("reason", "")),
                "sender": sender("virtual_agent", "supervisor", "Supervisor"),
            },
            idempotency_key=f"handoff:{event.event_id}",
            correlation_id=event.correlation_id,
        )
        sentiment = float(event.payload.get("sentiment") or 0.0)
        handler = event.payload.get("agent") or "supervisor"
        reason = event.payload.get("reason", "unspecified")
        intent = event.payload.get("intent") or "unknown"
        frustrated = sentiment <= -0.5
        handoff = build_handoff(
            tenant_id=event.tenant_id,
            conversation_id=event.conversation_id or "",
            customer_id=event.customer_id or "",
            original_request=str(event.payload.get("text") or summary),
            intent=intent,
            virtual_agent=handler,
            history_summary=summary,
            sentiment=sentiment,
            frustrated=frustrated,
            reason=reason,
            actions_attempted=[handler],
            timestamp=utcnow().isoformat(),
        )
        await self.producer.publish(
            ESCALATIONS,
            EventEnvelope(
                event_id=derive_event_id(event.event_id, "handoff"),
                event_type=EventType.HANDOFF_REQUESTED,
                conversation_id=event.conversation_id,
                tenant_id=event.tenant_id,
                customer_id=event.customer_id,
                correlation_id=event.correlation_id,
                producer_service=self.service,
                payload={
                    "summary": summary,
                    "handler": handler,
                    "frustrated": frustrated,
                    "reason": reason,
                    "priority": event.payload.get("priority") or 1,
                    "intent": intent,
                    "sentiment": sentiment,
                    "language": event.payload.get("language") or (state.language if state else "en"),
                    "tier": event.payload.get("tier") or "standard",
                    "handoff": handoff,
                    "idempotency_key": f"handoff:{event.event_id}",
                },
            ),
        )

    async def _summarize(self, event: EventEnvelope) -> str:
        try:
            messages = await self.history.messages_after(event.tenant_id, event.conversation_id, 0)
        except HistoryUnavailable:
            # Do not block the handoff on the summary: use what is still in the Redis buffer.
            log.warning("history unavailable; summarising from the hot buffer")
            raw = await self.store.hot_log_after(event.tenant_id, event.conversation_id, 0)
            messages = [EventEnvelope.model_validate_json(m) for m in raw]
        transcript = [
            {"role": m.payload.get("sender", {}).get("type", "system"), "text": m.payload.get("text", "")}
            for m in messages
        ]
        return await self.llm.summarize(transcript)


TRANSFER_TEXT = "I’m transferring your conversation to a human support agent."


def transfer_message(reason: str) -> str:
    """What the customer reads when a virtual agent hands the conversation to a person.

    Every variant contains TRANSFER_TEXT, so the customer always sees the same sentence."""
    kind = reason.split(":")[0]
    if kind == "unsupported_request":
        lead = "That’s outside what our virtual assistants can help with."
    elif kind in ("uncertainty", "repeated_failure"):
        lead = "Sorry, I wasn’t able to understand your request."
    elif kind == "supervisor_decision":
        lead = "A support supervisor has asked a person to take over."
    elif kind == "customer_request":
        lead = "Of course."
    else:
        lead = "This needs a person’s attention."
    return f"{lead} {TRANSFER_TEXT}"


async def heartbeat_loop(store: SessionStore, agent_type: str, instance: str, interval: float) -> None:
    """Publish liveness so the orchestrator can route around an agent with no workers."""
    while True:
        try:
            await store.worker_heartbeat(agent_type, instance)
        except Exception as exc:
            log.warning("heartbeat failed", extra={"error": repr(exc)})
        await asyncio.sleep(interval)
