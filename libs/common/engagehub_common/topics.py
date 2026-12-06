"""Kafka topic names and their provisioning specification."""

from __future__ import annotations

from dataclasses import dataclass

CHAT_MESSAGES = "chat.messages"
SESSION_EVENTS = "chat.session-events"
AGENT_EVENTS = "chat.agent-events"
ESCALATIONS = "chat.escalations"
NOTIFICATIONS = "chat.notifications"
ANALYTICS = "chat.analytics"
AUDIT_EVENTS = "chat.audit-events"
DEAD_LETTER = "chat.dead-letter-events"
# Customer reply stream: fake or real virtual-agent replies, sequenced into PostgreSQL.
CHAT_REPLIES = "chat.replies"
CHAT_REPLIES_DLQ = "chat.replies.dlq"
CHAT_REPLIES_DELIVERY = "chat.replies.delivery"  # sequenced messages fanned out to every chat pod
# Latest session snapshot per conversation. Compacted: holds state, not history.
SESSION_STATE = "chat.session-state"
SESSION_STATE_DLQ = "chat.session-state.dlq"
# Accepted live-chat messages with the full idempotency contract (ConversationEvent), keyed
# "<tenant_id>:<conversation_id>". Consumed by chat-service into its replay store.
CONVERSATION_EVENTS = "chat.conversation-events"
CONVERSATION_EVENTS_DLQ = "chat.conversation-events.dlq"
# Latest live-session snapshot (owner, generation, cursor) per conversation. Compacted.
LIVE_SESSION_STATE = "chat.live-session-state"
# Real virtual-agent responses (EventEnvelope, event_type agent_response), keyed by conversation ID.
AGENT_RESPONSES = "agent.responses"
# Product, return, and refund facts. Keyed by tenant ID. At-least-once; consumers dedupe on event_id.
COMMERCE_EVENTS = "commerce.events"

AGENT_TYPES = (
    "product_advisor",
    "order_tracking",
    "returns_refunds",
    "billing",
    "technical_support",
    "faq",
    "complaint_management",
    "supervisor",
)


def agent_task_topic(agent_type: str) -> str:
    if agent_type not in AGENT_TYPES:
        raise ValueError(f"unknown agent type: {agent_type}")
    return f"chat.agent-tasks.{agent_type}"


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    retention_ms: int
    cleanup_policy: str = "delete"  # "compact" keeps the latest record per key

    def configs(self, min_insync: int) -> dict[str, str]:
        configs = {"cleanup.policy": self.cleanup_policy, "min.insync.replicas": str(min_insync)}
        if self.cleanup_policy == "compact":
            # Compact promptly, and keep tombstones long enough for consumers to see them.
            configs.update({"segment.ms": str(3_600_000), "min.cleanable.dirty.ratio": "0.1",
                            "delete.retention.ms": str(_DAY_MS)})  # fmt: skip
        else:
            configs["retention.ms"] = str(self.retention_ms)
        return configs


_DAY_MS = 24 * 3600 * 1000

TOPIC_SPECS: tuple[TopicSpec, ...] = (
    TopicSpec(CHAT_MESSAGES, 12, 14 * _DAY_MS),
    TopicSpec(SESSION_EVENTS, 6, 7 * _DAY_MS),
    TopicSpec(AGENT_EVENTS, 6, 7 * _DAY_MS),
    TopicSpec(ESCALATIONS, 6, 14 * _DAY_MS),
    TopicSpec(NOTIFICATIONS, 6, 7 * _DAY_MS),
    TopicSpec(ANALYTICS, 6, 7 * _DAY_MS),
    TopicSpec(AUDIT_EVENTS, 6, 30 * _DAY_MS),
    TopicSpec(DEAD_LETTER, 3, 30 * _DAY_MS),
    TopicSpec(CHAT_REPLIES, 12, 14 * _DAY_MS),
    TopicSpec(CHAT_REPLIES_DLQ, 3, 30 * _DAY_MS),
    TopicSpec(CHAT_REPLIES_DELIVERY, 12, 1 * _DAY_MS),
    TopicSpec(AGENT_RESPONSES, 12, 14 * _DAY_MS),
    TopicSpec(SESSION_STATE, 12, 0, cleanup_policy="compact"),
    TopicSpec(SESSION_STATE_DLQ, 3, 30 * _DAY_MS),
    TopicSpec(CONVERSATION_EVENTS, 12, 14 * _DAY_MS),
    TopicSpec(CONVERSATION_EVENTS_DLQ, 3, 30 * _DAY_MS),
    TopicSpec(LIVE_SESSION_STATE, 12, 0, cleanup_policy="compact"),
    TopicSpec(COMMERCE_EVENTS, 6, 30 * _DAY_MS),
    # 12 partitions: a consumer group uses at most one replica per partition, and the agent
    # autoscalers go up to 10 replicas. Existing topics keep their count (see README).
    *(TopicSpec(agent_task_topic(a), 12, 3 * _DAY_MS) for a in AGENT_TYPES),
)
