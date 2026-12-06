"""Session recovery observability (app/recovery_observability.py): metrics, structured logs and spans.

Each test drives a real path through two in-process Chat Service pods (shared Redis and Kafka)
and checks what an operator would see: the chat_* metric changes, the structured log records
with their eight standard fields, and the trace spans.
"""

import logging

import pytest
from app.recovery_observability import LOG_FIELDS
from engagehub_common.testing import auth_headers, token
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from prometheus_client import REGISTRY
from starlette.websockets import WebSocketDisconnect
from tests.test_chaos_recovery import (  # noqa: F401
    ack,
    agent_says,
    connect_when_free,
    messages_until,
    pods,
    say,
    start_conversation,
)
from tests.test_live_protocol import ALICE, DANA, TENANT, handshake, send_message, url
from tests.test_live_session import DownRedis
from tests.test_reply_stream import recv, wait_for

EXPORTER = InMemorySpanExporter()


def _install_span_exporter() -> None:
    provider = trace.get_tracer_provider()
    if not isinstance(provider, TracerProvider):
        provider = TracerProvider()
        trace.set_tracer_provider(provider)
    provider.add_span_processor(SimpleSpanProcessor(EXPORTER))


_install_span_exporter()

METRICS = (
    "chat_websocket_connections_total",
    "chat_websocket_reconnects_total",
    "chat_messages_committed_total",
    "chat_messages_replayed_total",
    "chat_messages_deduplicated_total",
    "chat_session_handover_started_total",
    "chat_session_handover_completed_total",
    "chat_session_handover_failed_total",
    "chat_stale_owner_rejected_total",
    "chat_recovery_duration_seconds",
    "chat_pending_messages",
    "chat_active_sessions",
)


@pytest.fixture
def signals(caplog):
    """Collects what one test produced: metric deltas, recovery log records and finished spans."""
    caplog.set_level(logging.INFO)
    EXPORTER.clear()
    before = {}

    class Signals:
        def value(self, name, **labels):
            return REGISTRY.get_sample_value(name, labels) or 0.0

        def mark(self, name, **labels):
            before[(name, tuple(sorted(labels.items())))] = self.value(name, **labels)

        def delta(self, name, **labels):
            return self.value(name, **labels) - before.get((name, tuple(sorted(labels.items()))), 0.0)

        def logs(self, message):
            return [r for r in caplog.records if r.getMessage() == message]

        def spans(self, name):
            return [s for s in EXPORTER.get_finished_spans() if s.name == name]

    return Signals()


def mark_all(signals, *series):
    for name, labels in series:
        signals.mark(name, **labels)


def assert_standard_fields(record):
    missing = [field for field in LOG_FIELDS if not hasattr(record, field)]
    assert not missing, f"{record.getMessage()!r} lacks {missing}"


# Names


def test_every_recovery_metric_is_exported():
    exported = set()
    for family in REGISTRY.collect():
        exported.add(family.name)
        exported.update(sample.name for sample in family.samples)
    missing = [name for name in METRICS if name not in exported and name.removesuffix("_total") not in exported]
    assert not missing


# Success paths


def test_a_normal_session_emits_connection_commit_ack_and_gauge_signals(pods, signals):  # noqa: F811
    pod1, pod2 = pods["pod-1"], pods["pod-2"]
    mark_all(signals, ("chat_websocket_connections_total", {"endpoint": "customer", "result": "accepted"}),
             ("chat_messages_committed_total", {"store": "redis_kafka"}),
             ("chat_messages_committed_total", {"store": "replay_store"}),
             ("chat_messages_deduplicated_total", {"stage": "client_retry"}))  # fmt: skip
    conv = start_conversation(pod1)
    with pod2.websocket_connect(url("agent", conv)) as agent, pod1.websocket_connect(url("customer", conv)) as ws:
        handshake(agent, ALICE)
        handshake(ws)
        assert signals.value("chat_active_sessions") >= 1
        assert signals.delta("chat_websocket_connections_total", endpoint="customer", result="accepted") == 1

        # A committed message, then the client's retry of it.
        sequence = say(ws, conv, "client-msg-0001", "Where is my order?")
        assert say(ws, conv, "client-msg-0001", "Where is my order?") == sequence
        assert signals.delta("chat_messages_committed_total", store="redis_kafka") == 1
        assert signals.delta("chat_messages_deduplicated_total", stage="client_retry") == 1
        [committed] = signals.logs("message committed")
        [duplicate] = signals.logs("duplicate message ignored")
        for record in (committed, duplicate):
            assert_standard_fields(record)
            assert (record.tenant_id, record.conversation_id, record.pod_id) == (TENANT, conv, "pod-1")
            assert (record.owner_generation, record.sequence_number) == (1, sequence)
            assert record.event_id and record.recovery_state == "active"
        assert committed.error_code is None and duplicate.error_code == "duplicate"

        # Pending until acknowledged.
        agent_says(agent, conv, 1, "Checking now")
        messages_until(ws, sequence + 1)
        assert signals.value("chat_pending_messages") >= 1
        ack(ws, conv, sequence + 1)
        assert signals.value("chat_pending_messages") == 0

    wait_for(lambda: signals.delta("chat_messages_committed_total", store="replay_store") >= 3)
    names = {s.name for s in EXPORTER.get_finished_spans()}
    assert {"chat.websocket.message", "kafka.publish", "redis.cursor_update", "chat.replay",
            "postgres.message_commit"} <= names  # fmt: skip
    topics = {s.attributes["messaging.destination.name"] for s in signals.spans("kafka.publish")}
    assert {"chat.messages", "chat.conversation-events"} <= topics
    frames = {s.attributes.get("engagehub.frame_type") for s in signals.spans("chat.websocket.message")}
    assert {"message", "acknowledged"} <= frames
    commit = [s for s in signals.spans("postgres.message_commit")
              if s.attributes["engagehub.table"] == "chat_conversation_events"]  # fmt: skip
    assert commit and commit[0].attributes["engagehub.conversation_id"] == conv


def test_a_reconnect_to_the_same_pod_is_counted_and_timed(pods, signals):  # noqa: F811
    pod1 = pods["pod-1"]
    conv = start_conversation(pod1)
    mark_all(signals, ("chat_websocket_reconnects_total", {"endpoint": "customer", "kind": "resume"}),
             ("chat_recovery_duration_seconds_count", {"kind": "reconnect"}))  # fmt: skip
    with pod1.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
    with pod1.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
    wait_for(lambda: signals.delta("chat_recovery_duration_seconds_count", kind="reconnect") == 1)
    wait_for(lambda: bool(signals.logs("session synchronized")))
    assert signals.delta("chat_websocket_reconnects_total", endpoint="customer", kind="resume") == 1
    assert signals.delta("chat_recovery_duration_seconds_count", kind="reconnect") == 1
    synchronized = signals.logs("session synchronized")
    assert synchronized[-1].recovery_state == "synchronized"
    assert synchronized[-1].owner_generation == 2
    assert_standard_fields(synchronized[-1])
    replay = signals.logs("replay completed")[-1]
    assert_standard_fields(replay)
    assert replay.recovery_state == "replayed" and replay.sequence_number == 1


def test_a_handover_after_a_pod_failure_emits_the_whole_recovery_story(pods, signals):  # noqa: F811
    pod1, pod2 = pods["pod-1"], pods["pod-2"]
    mark_all(signals, ("chat_websocket_connections_total", {"endpoint": "customer", "result": "ownership_busy"}),
             ("chat_session_handover_started_total", {"reason": "lease_expired"}),
             ("chat_session_handover_completed_total", {"reason": "lease_expired"}),
             ("chat_recovery_duration_seconds_count", {"kind": "handover"}),
             ("chat_messages_replayed_total", {"source": "redis"}))  # fmt: skip
    conv = start_conversation(pod1)
    with pod2.websocket_connect(url("agent", conv)) as agent, pod1.websocket_connect(url("customer", conv)) as old:
        handshake(agent, ALICE)
        handshake(old)
        agent_says(agent, conv, 1, "Hello")
        messages_until(old, 2)
        pod1.app.state.live_sessions.redis = DownRedis()  # pod-1 stops renewing its lease
        pod1.app.state.core.store.redis = DownRedis()
        agent_says(agent, conv, 2, "Are you there?")
        new_context, new, _, frames, busy = connect_when_free(pod2, conv)
        # handover_completed is recorded just after the replay frames reach the client.
        wait_for(lambda: signals.delta("chat_session_handover_completed_total", reason="lease_expired") == 1)
        new_context.__exit__(None, None, None)

    assert busy and signals.delta("chat_websocket_connections_total", endpoint="customer", result="ownership_busy") >= 1
    assert signals.delta("chat_session_handover_started_total", reason="lease_expired") == 1
    assert signals.delta("chat_session_handover_completed_total", reason="lease_expired") == 1
    assert signals.delta("chat_recovery_duration_seconds_count", kind="handover") == 1
    assert signals.delta("chat_messages_replayed_total", source="redis") >= 3

    [busy_log] = [r for r in signals.logs("live session busy") if r.pod_id == "pod-2"][:1]
    assert (busy_log.recovery_state, busy_log.error_code, busy_log.levelno) == (
        "ownership_busy",
        "ownership_busy",
        logging.WARNING,
    )
    [started] = signals.logs("conversation claimed by new pod")
    [completed] = signals.logs("handover completed")
    for record in (busy_log, started, completed):
        assert_standard_fields(record)
        assert (record.tenant_id, record.conversation_id) == (TENANT, conv)
    assert (started.pod_id, started.owner_generation, started.recovery_state) == ("pod-2", 2, "handover_started")
    assert completed.recovery_state == "handover_completed" and completed.sequence_number == 3

    [handover] = signals.spans("chat.session.handover")
    assert handover.attributes["engagehub.reason"] == "lease_expired"
    assert handover.attributes["engagehub.from_pod"] == "pod-1"
    assert handover.attributes["engagehub.owner_generation"] == 2
    replay = [s for s in signals.spans("chat.replay") if s.parent and s.parent.span_id == handover.context.span_id]
    assert replay and replay[0].attributes["engagehub.replayed_count"] == 3  # the replay ran inside the handover


# Failure paths


def test_a_stale_owner_write_is_counted_and_logged(pods, signals):  # noqa: F811
    pod1 = pods["pod-1"]
    signals.mark("chat_stale_owner_rejected_total", action="verify")
    conv = start_conversation(pod1)
    with pod1.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        store = pod1.app.state.live_sessions
        store.clock = lambda: 10**12  # the lease looks expired to the next claimer
        pod1.portal.call(lambda: store.claim(TENANT, conv, role="customer", pod="pod-9", connection_id="x",
                                             participant_id="cust-acme-dana"))  # fmt: skip
        send_message(ws, conv, "client-msg-0009", "too late")
        assert recv(ws)["code"] == "stale_owner"
        with pytest.raises(WebSocketDisconnect):
            recv(ws)
    assert signals.delta("chat_stale_owner_rejected_total", action="verify") == 1
    [record] = signals.logs("stale owner rejected")
    assert_standard_fields(record)
    assert (record.error_code, record.recovery_state, record.owner_generation, record.pod_id) == (
        "stale_owner",
        "fenced",
        1,
        "pod-1",
    )
    assert any(
        s.attributes.get("engagehub.error_code") == "stale_owner" for s in signals.spans("chat.websocket.message")
    )


def test_a_failed_handover_is_counted_and_logged(pods, signals, monkeypatch):  # noqa: F811
    from app.core import ConnectionRejected

    pod2 = pods["pod-2"]
    signals.mark("chat_session_handover_failed_total", reason="released")
    conv = start_conversation(pods["pod-1"])
    store = pod2.app.state.live_sessions
    pod2.portal.call(lambda: store.claim(TENANT, conv, role="customer", pod="pod-0", connection_id="old",
                                         participant_id="cust-acme-dana"))  # fmt: skip
    pod2.portal.call(lambda: store.disconnect(TENANT, conv, role="customer", connection_id="old", clean=False,
                                              generation=1))  # fmt: skip

    async def unavailable(*_args, **_kwargs):
        raise ConnectionRejected(1013, "history unavailable", retryable=True)

    monkeypatch.setattr(pod2.app.state.core, "open_connection", unavailable)
    with pod2.websocket_connect(url("customer", conv)) as ws:
        ws.send_json({"type": "connect", "token": token(**DANA)})
        assert recv(ws)["type"] == "error"
    assert signals.delta("chat_session_handover_failed_total", reason="released") == 1
    [record] = signals.logs("recovery failed")
    assert_standard_fields(record)
    assert (record.recovery_state, record.error_code, record.owner_generation) == (
        "recovery_failed",
        "recovery_failed",
        2,
    )
    [handover] = signals.spans("chat.session.handover")
    assert handover.attributes["engagehub.reason"] == "released"


def test_a_draining_pod_counts_refused_connections(pods, signals):  # noqa: F811
    pod1 = pods["pod-1"]
    signals.mark("chat_websocket_connections_total", endpoint="customer", result="server_draining")
    conv = start_conversation(pod1)
    pod1.app.state.live_connections.grace_seconds = 30
    pod1.post("/internal/drain")
    with pod1.websocket_connect(url("customer", conv)) as ws:
        ws.send_json({"type": "connect", "token": token(**DANA)})
        assert recv(ws)["code"] == "server_draining"
    assert signals.delta("chat_websocket_connections_total", endpoint="customer", result="server_draining") == 1


def test_postgres_commits_and_duplicates_are_counted_and_traced(pods, signals):  # noqa: F811
    from datetime import UTC, datetime

    pod1 = pods["pod-1"]
    mark_all(signals, ("chat_messages_committed_total", {"store": "postgres"}),
             ("chat_messages_deduplicated_total", {"stage": "postgres"}))  # fmt: skip
    message_log = pod1.app.state.reply_log
    pod1.portal.call(lambda: message_log.register("conv-pg", TENANT, "cust-acme-dana"))
    append = dict(conversation_id="conv-pg", message_id="msg-pg-1", sender_type="virtual_agent", sender_id="va",
                  sender_name="VA", content="hi", timestamp=datetime.now(UTC), correlation_id="c")  # fmt: skip
    pod1.portal.call(lambda: message_log.append(**append))
    pod1.portal.call(lambda: message_log.append(**append))
    assert signals.delta("chat_messages_committed_total", store="postgres") == 1
    assert signals.delta("chat_messages_deduplicated_total", stage="postgres") == 1
    spans = [s for s in signals.spans("postgres.message_commit") if s.attributes["engagehub.table"] == "chat_messages"]
    assert [s.attributes["engagehub.duplicate"] for s in spans] == [False, True]
    assert spans[0].attributes["engagehub.sequence_number"] == 1


def test_recovery_status_reflects_in_gauges_only_for_owned_sessions(pods, signals):  # noqa: F811
    pod1 = pods["pod-1"]
    conv = start_conversation(pod1)
    before = signals.value("chat_active_sessions")
    with pod1.websocket_connect(url("agent", conv)) as agent:
        handshake(agent, ALICE)
        assert signals.value("chat_active_sessions") == before  # agents do not own sessions
    status = pod1.get(f"/live/{TENANT}/{conv}/status", headers=auth_headers(**DANA))
    assert status.status_code == 200
