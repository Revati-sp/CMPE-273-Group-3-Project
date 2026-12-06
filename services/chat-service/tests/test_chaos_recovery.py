"""Chat recovery after a Chat Service failure, with two pods in one process.

pod-1 and pod-2 are two Chat Service apps sharing one Redis server, one Kafka and one
database, as two replicas share them in Docker Compose or Kubernetes. Each test follows the demonstration
in scripts/chaos/live_chat_failover.py:

  customer starts a conversation -> customer and agent exchange messages -> the customer's
  pod becomes unavailable -> the customer reconnects -> the healthy pod detects that the
  owner is gone (its lease is no longer renewed) and claims the session -> the messages after
  the last acknowledgement are replayed in order, each once -> the conversation continues.
"""

import contextlib

import fakeredis
import fakeredis.aioredis
import pytest
from app.main import create_app
from engagehub_common.db import Database
from engagehub_common.session.store import SessionStore
from engagehub_common.testing import auth_headers, memory_runtime, token
from engagehub_common.topics import CHAT_MESSAGES
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from starlette.websockets import WebSocketDisconnect
from tests.conftest import KafkaBackedHistory
from tests.test_live_protocol import ALICE, DANA, TENANT, assign, handshake, next_of, send_message, url
from tests.test_live_session import DownRedis
from tests.test_reply_stream import recv, wait_for

LEASE = 3.0  # seconds; 15 in production (LIVE_OWNER_LEASE_SECONDS). Long enough that a slow CI
# runner still reaches pod-2 while pod-1's lease is live, so the "busy" step is always seen.


@pytest.fixture
def pods(tmp_path):
    from engagehub_common.messaging.memory import InMemoryKafka

    INBOX.clear()
    server = fakeredis.FakeServer()
    kafka = InMemoryKafka()
    running = {}
    for name in ("pod-1", "pod-2"):
        redis = fakeredis.aioredis.FakeRedis(server=server, decode_responses=True)
        runtime = memory_runtime("chat-service", redis=redis, kafka=kafka)
        # One database for both pods, like the shared PostgreSQL: the replay consumers form one
        # group with one Redis dedupe, so each event is stored once, by whichever pod reads it first.
        runtime.db = Database(f"sqlite+aiosqlite:///{tmp_path / 'chat.db'}")
        app = create_app(runtime=runtime, history=KafkaBackedHistory(kafka, SessionStore(redis)), pod_name=name)
        client = TestClient(app)
        client.__enter__()
        client.app.state.live_sessions.lease_seconds = LEASE
        client.app.state.settings.live_heartbeat_seconds = 0.2
        client.kafka, client.runtime, client.store, client.redis = kafka, runtime, SessionStore(redis), redis
        running[name] = client
    yield running
    for client in running.values():
        with contextlib.suppress(Exception):
            client.__exit__(None, None, None)


def metric(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


METRICS = (
    ("engagehub_live_ownership_claims_total", {"result": "busy"}),
    ("engagehub_live_ownership_claims_total", {"result": "claimed"}),
    ("engagehub_live_handovers_total", {"reason": "lease_expired", "outcome": "started"}),
    ("engagehub_live_handovers_total", {"reason": "lease_expired", "outcome": "completed"}),
    ("engagehub_live_handovers_total", {"reason": "released", "outcome": "completed"}),
    ("engagehub_live_owner_gap_seconds_count", {"reason": "lease_expired"}),
    ("engagehub_live_recovery_seconds_count", {}),
    ("engagehub_live_replayed_messages_total", {}),
)


def snapshot_metrics():
    return {(name, tuple(labels.items())): metric(name, **labels) for name, labels in METRICS}


def delta(before, name, **labels):
    return metric(name, **labels) - before[(name, tuple(labels.items()))]


def start_conversation(pod):
    response = pod.post("/conversations", json={}, headers=auth_headers(**DANA))
    assert response.status_code == 201
    conv = response.json()["conversation_id"]
    assign(pod, conv)  # Alice, a human agent, takes the conversation
    return conv


# Message frames each customer socket received, in arrival order (keyed by socket id).
INBOX: dict[int, list[dict]] = {}


def next_kept(ws, frame_type):
    """Like next_of, but keeps the message frames the customer's screen would show."""
    while True:
        frame = recv(ws)
        if frame["type"] == "message":
            INBOX.setdefault(id(ws), []).append(frame)
        if frame["type"] == frame_type:
            return frame


def say(ws, conv, client_message_id, text):
    send_message(ws, conv, client_message_id, text)
    return next_kept(ws, "delivered")["sequence_number"]


def agent_says(agent, conv, n, text):
    send_message(agent, conv, f"agent-msg-{n:04d}", text)
    return next_of(agent, "delivered")["sequence_number"]


def messages_until(ws, sequence):
    """Message frames received on ``ws`` up to and including ``sequence``."""
    inbox = INBOX.setdefault(id(ws), [])
    while not inbox or inbox[-1]["sequence_number"] < sequence:
        next_kept(ws, "message")
    return list(inbox)


def ack(ws, conv, sequence):
    ws.send_json({"type": "acknowledged", "tenant_id": TENANT, "conversation_id": conv, "sequence_number": sequence})
    assert next_kept(ws, "acknowledged")["status"] == "recorded"


def connect_when_free(pod, conv, *, attempts=20):
    """The customer's reconnect loop: retry ownership_busy after retry_after_ms."""
    import time

    busy = []
    for _ in range(attempts):
        ws_context = pod.websocket_connect(url("customer", conv))
        ws = ws_context.__enter__()
        ws.send_json({"type": "connect", "token": token(**DANA)})
        first = recv(ws)
        if first["type"] == "error" and first["code"] == "ownership_busy":
            busy.append(first)
            with contextlib.suppress(WebSocketDisconnect):
                recv(ws)
            ws_context.__exit__(None, None, None)
            time.sleep(first["retry_after_ms"] / 1000 + 0.05)
            continue
        assert first["type"] == "connect" and first["status"] == "accepted", first
        frames = []
        while not (frames and frames[-1]["type"] == "connect" and frames[-1].get("status") == "synchronized"):
            frames.append(recv(ws))
        return ws_context, ws, first, frames, busy
    raise AssertionError("never claimed")


def transcript(frames_before, frames_after):
    """What the customer's screen shows: messages merged by sequence number. A sequence the
    client already holds is dropped (the protocol's client-side rule), never shown twice."""
    shown = {}
    dropped = 0
    for frame in [*frames_before, *frames_after]:
        if frame["sequence_number"] in shown:
            assert shown[frame["sequence_number"]]["message_id"] == frame["message_id"]
            dropped += 1
        else:
            shown[frame["sequence_number"]] = frame
    return [shown[s] for s in sorted(shown)], dropped


def committed_sequences(kafka, conv):
    return [e.sequence_number for e in kafka.events(CHAT_MESSAGES) if e.conversation_id == conv]


def test_partitioned_pod_is_detected_and_the_session_recovers_on_a_healthy_pod(pods):
    pod1, pod2 = pods["pod-1"], pods["pod-2"]
    before = snapshot_metrics()

    # 1. The customer starts a conversation (on pod-1); Alice is connected through pod-2.
    conv = start_conversation(pod1)
    with contextlib.ExitStack() as sockets:
        old = sockets.enter_context(pod1.websocket_connect(url("customer", conv)))
        accepted, opening = handshake(old)
        INBOX[id(old)] = [f for f in opening if f["type"] == "message"]  # the greeting
        assert accepted["pod"] == "pod-1"
        agent = sockets.enter_context(pod2.websocket_connect(url("agent", conv)))
        handshake(agent, ALICE)

        # 2. Several messages are exchanged.
        assert say(old, conv, "client-msg-0001", "Where is my order?") == 2
        assert agent_says(agent, conv, 1, "Let me check that for you.") == 3
        assert say(old, conv, "client-msg-0002", "Order 1042") == 4
        assert agent_says(agent, conv, 2, "Found it, it shipped yesterday.") == 5
        received = messages_until(old, 5)
        assert [f["sequence_number"] for f in received] == [1, 3, 5]  # the customer's own come back as delivered
        ack(old, conv, 3)  # the customer's app acknowledged up to 3 before the failure

        # 3. pod-1 becomes unavailable: cut off from Redis, so it can neither renew its lease nor
        #    write. The customer's socket to it is gone (the client stops using it).
        pod1.app.state.live_sessions.redis = DownRedis()
        pod1.app.state.core.store.redis = DownRedis()

        # Alice keeps typing while the customer is cut off.
        assert agent_says(agent, conv, 3, "It should arrive tomorrow.") == 6
        assert agent_says(agent, conv, 4, "Anything else?") == 7

        # 4. The customer reconnects, and the gateway sends it to pod-2.
        # 5. pod-2 sees pod-1's lease still live (busy), then expired, and claims the session.
        new_context, new, accepted, frames, busy = connect_when_free(pod2, conv)
        sockets.callback(new_context.__exit__, None, None, None)
        assert busy and busy[0]["owner_pod"] == "pod-1" and busy[0]["retryable"] is True
        assert accepted["pod"] == "pod-2"
        status = pod2.get(f"/live/{TENANT}/{conv}/status", headers=auth_headers(**DANA)).json()
        assert status["owner"]["pod"] == "pod-2" and status["owner"]["generation"] == 2
        assert status["state"] == "handover_completed"
        assert (status["handover"]["from_pod"], status["handover"]["reason"]) == ("pod-1", "lease_expired")

        # 6. Messages after the last acknowledged sequence (3) are replayed, 7. in order.
        replayed = [f for f in frames if f["type"] == "message"]
        assert [f["sequence_number"] for f in replayed] == [4, 5, 6, 7]
        assert all(f["replayed"] for f in replayed)

        # 8. Nothing is duplicated: not on the new socket, not on screen, not in the log.
        assert len({f["message_id"] for f in replayed}) == len(replayed)
        shown, dropped = transcript(received, replayed)
        assert [f["sequence_number"] for f in shown] == [1, 3, 4, 5, 6, 7]  # 2 is the customer's own
        assert dropped == 1  # 5 was delivered but not acknowledged before the failure

        # 9. The conversation continues normally.
        assert say(new, conv, "client-msg-0003", "No, thanks!") == 8
        assert agent_says(agent, conv, 5, "Have a nice day.") == 9
        assert [f["sequence_number"] for f in messages_until(new, 9)] == [9]  # live, after the replay
        ack(new, conv, 9)
        assert committed_sequences(pod2.kafka, conv) == list(range(1, 10))

        # pod-1 comes back: its old socket is fenced, and its writes are refused.
        pod1.app.state.live_sessions.redis = pod1.redis
        pod1.app.state.core.store.redis = pod1.redis
        send_message(old, conv, "client-msg-0004", "sent through the old pod")
        errors = []
        with pytest.raises(WebSocketDisconnect) as closed:
            while True:
                frame = recv(old)
                if frame["type"] == "error":
                    errors.append(frame["code"])
        assert closed.value.code == 4409 and errors[-1] in ("superseded", "stale_owner")
        assert committed_sequences(pod2.kafka, conv) == list(range(1, 10))

        wait_for(lambda: pod2.get(f"/live/{TENANT}/{conv}/status",
                                  headers=auth_headers(**DANA)).json()["replay_store"]["events"] == 9)  # fmt: skip
        status = pod2.get(f"/live/{TENANT}/{conv}/status", headers=auth_headers(**DANA)).json()
        assert status["owner"]["pod"] == "pod-2" and status["owner"]["lease_live"] is True
        assert status["cursor"]["last_acknowledged_sequence"] == 9 and status["head_sequence"] == 9
        assert status["replay_store"]["contiguous_through"] == 9
        assert [(h["from_pod"], h["to_pod"], h["reason"], h["state"], h["replayed_count"])
                for h in status["handover_history"]] == [("pod-1", "pod-2", "lease_expired",
                                                          "handover_completed", 4)]  # fmt: skip

    # Failure and recovery metrics.
    assert delta(before, "engagehub_live_ownership_claims_total", result="busy") >= 1
    assert delta(before, "engagehub_live_handovers_total", reason="lease_expired", outcome="started") == 1
    assert delta(before, "engagehub_live_handovers_total", reason="lease_expired", outcome="completed") == 1
    assert delta(before, "engagehub_live_owner_gap_seconds_count", reason="lease_expired") == 1
    assert delta(before, "engagehub_live_recovery_seconds_count") == 1
    assert delta(before, "engagehub_live_replayed_messages_total") >= 4


def test_a_stopped_pod_releases_the_session_and_the_reconnect_is_immediate(pods):
    """A graceful stop (docker stop, kubectl delete pod) closes sockets with 1012 and releases
    the lease, so the healthy pod claims at once, without waiting for expiry."""
    pod1, pod2 = pods["pod-1"], pods["pod-2"]
    before = snapshot_metrics()
    conv = start_conversation(pod1)
    with pod2.websocket_connect(url("agent", conv)) as agent:
        handshake(agent, ALICE)
        with pod1.websocket_connect(url("customer", conv)) as old:
            handshake(old)
            assert say(old, conv, "client-msg-0001", "Hello") == 2
            assert agent_says(agent, conv, 1, "Hi Dana") == 3
            messages_until(old, 3)
            ack(old, conv, 2)
            old.close(code=1012)  # what the client sees when the pod shuts down
        wait_for(lambda: pod2.get(f"/live/{TENANT}/{conv}/status",
                                  headers=auth_headers(**DANA)).json()["state"] == "reconnecting")  # fmt: skip
        pods.pop("pod-1").__exit__(None, None, None)  # pod-1 is gone

        new_context, new, accepted, frames, busy = connect_when_free(pod2, conv)
        try:
            assert busy == [] and accepted["pod"] == "pod-2"
            assert [f["sequence_number"] for f in frames if f["type"] == "message"] == [3]
            assert say(new, conv, "client-msg-0002", "Still here") == 4
        finally:
            new_context.__exit__(None, None, None)
    assert delta(before, "engagehub_live_handovers_total", reason="released", outcome="completed") == 1


def test_recovery_status_is_scoped_to_the_tenant_and_customer(pods):
    pod1 = pods["pod-1"]
    conv = start_conversation(pod1)
    path = f"/live/{TENANT}/{conv}/status"
    assert pod1.get(path).status_code == 401
    assert pod1.get(path, headers=auth_headers(subject="cust-acme-vic", tenant=TENANT)).status_code == 404
    assert pod1.get(f"/live/globex/{conv}/status", headers=auth_headers(**DANA)).status_code == 404
    status = pod1.get(path, headers=auth_headers(**ALICE)).json()
    assert status["owner"] is None and status["head_sequence"] == 1 and status["served_by"] == "pod-1"
