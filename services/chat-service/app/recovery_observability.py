"""Session recovery observability for Chat Service: metrics, structured logs and trace spans.

Metrics (docs/chat-recovery-metrics.md lists their labels and PromQL for dashboards):

    chat_websocket_connections_total        chat_session_handover_started_total
    chat_websocket_reconnects_total         chat_session_handover_completed_total
    chat_messages_committed_total           chat_session_handover_failed_total
    chat_messages_replayed_total            chat_stale_owner_rejected_total
    chat_messages_deduplicated_total        chat_recovery_duration_seconds
    chat_pending_messages                   chat_active_sessions

Every label has a small, fixed set of values. Tenant and conversation IDs are never labels
(they would create a series per conversation); they are in the structured logs instead.

Structured logs from :func:`recovery_log` always carry the same eight fields, ``None`` when
not applicable, so a log query can rely on them: tenant_id, conversation_id, pod_id,
owner_generation, sequence_number, event_id, recovery_state, error_code.

Spans from :func:`span` use the platform tracer (engagehub_common.telemetry), so they join
the request's trace and are exported to Jaeger when OTEL_ENABLED is true.
"""

from __future__ import annotations

import logging
import weakref
from contextlib import contextmanager

from engagehub_common.telemetry import tracer
from prometheus_client import Counter, Gauge, Histogram

# Connections and reconnects

CONNECTIONS = Counter(
    "chat_websocket_connections_total",
    "Live-chat WebSocket connection attempts, by endpoint (customer, agent) and result "
    "(accepted, ownership_busy, server_draining, rejected, unavailable)",
    ["endpoint", "result"],
)
RECONNECTS = Counter(
    "chat_websocket_reconnects_total",
    "Accepted connections that resumed an existing session, by endpoint and kind "
    "(reconnect_frame: the client sent reconnect; resume: a new socket for a session that already existed)",
    ["endpoint", "kind"],
)

# Messages

COMMITTED = Counter(
    "chat_messages_committed_total",
    "Messages durably committed for the first time, by store "
    "(redis_kafka: sequenced in Redis and acknowledged by Kafka; postgres: the reply log; "
    "replay_store: the Kafka-fed replay table). One message can be counted once per store.",
    ["store"],
)
REPLAYED = Counter(
    "chat_messages_replayed_total",
    "Messages sent again after a connect or reconnect, by source "
    "(redis, kafka, durable, redis_partial, pending_buffer, postgres)",
    ["source"],
)
DEDUPLICATED = Counter(
    "chat_messages_deduplicated_total",
    "Duplicates recognised and dropped, by stage (client_retry, fanout, replay_overlap, "
    "pending_overlap, replay_store, postgres)",
    ["stage"],
)

# Ownership and handover

HANDOVER_STARTED = Counter(
    "chat_session_handover_started_total",
    "Sessions claimed from another pod, by reason (lease_expired, released, recovery_retry)",
    ["reason"],
)
HANDOVER_COMPLETED = Counter(
    "chat_session_handover_completed_total", "Handovers whose replay finished, by reason", ["reason"]
)
HANDOVER_FAILED = Counter(
    "chat_session_handover_failed_total", "Handovers that could not open or replay, by reason", ["reason"]
)
STALE_OWNER_REJECTED = Counter(
    "chat_stale_owner_rejected_total",
    "Writes refused because a newer owner generation exists, by action "
    "(verify, delivered, acknowledge, heartbeat, complete)",
    ["action"],
)
RECOVERY_DURATION = Histogram(
    "chat_recovery_duration_seconds",
    "From a customer's claim to the end of the replay, by kind (handover: from another pod; reconnect: same pod)",
    ["kind"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)

# Pod state, computed when Prometheus scrapes

PENDING = Gauge(
    "chat_pending_messages",
    "Messages delivered to live customers on this pod but not yet acknowledged",
)
ACTIVE_SESSIONS = Gauge("chat_active_sessions", "Live customer sessions this pod currently owns")

_REGISTRIES: weakref.WeakSet = weakref.WeakSet()


def register_connections(connections) -> None:
    """Let the gauges read this app's live connections (app.live_drain.LiveConnections)."""
    _REGISTRIES.add(connections)


def _owned_trackers():
    for registry in list(_REGISTRIES):
        for entry in list(registry.entries):
            tracker = entry.tracker
            if tracker.owns_cursor and not entry.handed_off:
                yield tracker


ACTIVE_SESSIONS.set_function(lambda: sum(1 for _ in _owned_trackers()))
PENDING.set_function(lambda: sum(t.pending_messages for t in _owned_trackers()))

# Structured logs

LOG_FIELDS = (
    "tenant_id",
    "conversation_id",
    "pod_id",
    "owner_generation",
    "sequence_number",
    "event_id",
    "recovery_state",
    "error_code",
)


def recovery_log(
    logger: logging.Logger,
    message: str,
    *,
    level: int = logging.INFO,
    tenant_id: str | None = None,
    conversation_id: str | None = None,
    pod_id: str | None = None,
    owner_generation: int | None = None,
    sequence_number: int | None = None,
    event_id: str | None = None,
    recovery_state: str | None = None,
    error_code: str | None = None,
    **extra,
) -> None:
    """One structured recovery event. The eight standard fields are always present."""
    fields = {
        "tenant_id": tenant_id,
        "conversation_id": conversation_id,
        "pod_id": pod_id,
        "owner_generation": owner_generation,
        "sequence_number": sequence_number,
        "event_id": event_id,
        "recovery_state": recovery_state,
        "error_code": error_code,
    }
    logger.log(level, message, extra={**extra, **fields})


# Spans


@contextmanager
def span(name: str, **attributes):
    """A trace span with ``engagehub.*`` attributes; ``None`` values are left out."""
    attrs = {f"engagehub.{k}": v for k, v in attributes.items() if v is not None}
    with tracer().start_as_current_span(name, attributes=attrs) as current:
        yield current
