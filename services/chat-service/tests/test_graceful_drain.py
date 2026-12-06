"""Graceful termination of a Chat Service pod (app/live_drain.py), as Kubernetes performs it.

preStop -> POST /internal/drain: readiness fails and new live sessions are refused; existing
connections keep working for the grace period; then each session is persisted (lease released,
state reconnecting, snapshot published) and the client is sent to another replica, which
claims the session at once and replays after the last acknowledgement.
"""

import time

import pytest
from app.live_snapshots import LiveSessionSnapshot
from engagehub_common.testing import auth_headers, token
from engagehub_common.topics import LIVE_SESSION_STATE
from starlette.websockets import WebSocketDisconnect
from tests.test_chaos_recovery import (  # noqa: F401
    LEASE,
    ack,
    agent_says,
    connect_when_free,
    messages_until,
    pods,
    say,
    start_conversation,
)
from tests.test_live_protocol import ALICE, DANA, TENANT, handshake, url
from tests.test_reply_stream import recv


def live_state(pod, conv):
    return pod.portal.call(pod.app.state.live_sessions.get, TENANT, conv)


def drain(pod, grace_seconds=30.0):
    """What the preStop hook does. A long grace lets the test act inside the drain window."""
    pod.app.state.live_connections.grace_seconds = grace_seconds
    response = pod.post("/internal/drain")
    assert response.status_code == 200 and response.json() == {"draining": True}


def test_a_draining_pod_refuses_new_sessions_and_fails_readiness(pods):  # noqa: F811
    pod1 = pods["pod-1"]
    conv = start_conversation(pod1)
    assert pod1.get("/ready").status_code == 200
    drain(pod1)
    assert pod1.get("/ready").status_code == 503  # the pod leaves the Service endpoints
    with pod1.websocket_connect(url("customer", conv)) as ws:
        ws.send_json({"type": "connect", "token": token(**DANA)})
        error = recv(ws)
        assert (error["type"], error["code"], error["retryable"]) == ("error", "server_draining", True)
        with pytest.raises(WebSocketDisconnect) as closed:
            recv(ws)
        assert closed.value.code == 1013
    assert live_state(pod1, conv) is None  # nothing was claimed


def test_existing_connections_drain_then_hand_off_to_another_replica(pods):  # noqa: F811
    pod1, pod2 = pods["pod-1"], pods["pod-2"]
    pod1.app.state.settings.public_gateway_url = "https://chat.example.com"
    conv = start_conversation(pod1)
    with pod2.websocket_connect(url("agent", conv)) as agent, pod1.websocket_connect(url("customer", conv)) as old:
        handshake(agent, ALICE)
        handshake(old)
        assert say(old, conv, "client-msg-0001", "Hello") == 2
        assert agent_says(agent, conv, 1, "Hi Dana") == 3
        messages_until(old, 3)
        ack(old, conv, 2)

        drain(pod1)
        # Existing connections keep working during the grace period.
        assert say(old, conv, "client-msg-0002", "Still typing during the drain") == 4
        assert agent_says(agent, conv, 2, "Got it") == 5
        messages_until(old, 5)
        ack(old, conv, 3)

        # The grace period ends: the session is persisted and handed off.
        handed_off = pod1.portal.call(pod1.app.state.live_connections.hand_off_all)
        assert handed_off == 1
        frame = recv(old)
        assert (frame["type"], frame["status"], frame["reason"]) == ("reconnect", "required", "server_draining")
        assert frame["reconnect_url"] == f"wss://chat.example.com/ws/customer/{TENANT}/{conv}"
        with pytest.raises(WebSocketDisconnect) as closed:
            recv(old)
        assert closed.value.code == 1012

    # Persisted before the socket closed: released lease, reconnecting, cursor kept, snapshot published.
    state = live_state(pod2, conv)
    assert (state.state, state.customer_state, state.owner_lease_expires_at) == ("reconnecting", "disconnected", 0)
    assert state.last_acknowledged_sequence == 3
    snapshots = [LiveSessionSnapshot.parse(r.value) for r in pod1.kafka.records(LIVE_SESSION_STATE)]
    assert any(s.state == "reconnecting" and s.last_acknowledged_sequence == 3 for s in snapshots)
    # The lease renewal task stopped with the hand-off: the lease stays released.
    time.sleep(LEASE / 2)
    assert live_state(pod2, conv).owner_lease_expires_at == 0

    # Another replica recovers the session at once: no ownership_busy, replay after the ack.
    new_context, new, accepted, frames, busy = connect_when_free(pod2, conv)
    try:
        assert busy == [] and accepted["pod"] == "pod-2"
        assert [f["sequence_number"] for f in frames if f["type"] == "message"] == [4, 5]
        status = pod2.get(f"/live/{TENANT}/{conv}/status", headers=auth_headers(**DANA)).json()
        assert status["owner"]["pod"] == "pod-2" and status["handover"]["reason"] == "released"
        assert say(new, conv, "client-msg-0003", "Back again") == 6  # fencing and sequencing intact
    finally:
        new_context.__exit__(None, None, None)


def test_sigterm_hands_off_whatever_is_still_open(pods):  # noqa: F811
    """The lifespan shutdown (after SIGTERM) hands off connections the drain timer did not reach."""
    pod1, pod2 = pods["pod-1"], pods["pod-2"]
    conv = start_conversation(pod1)
    with pod1.websocket_connect(url("customer", conv)) as old:
        handshake(old)
        drain(pod1, grace_seconds=60)
        pod1.portal.call(pod1.app.state.live_connections.shutdown)
        frame = recv(old)
        assert (frame["type"], frame["reason"]) == ("reconnect", "server_draining")
        with pytest.raises(WebSocketDisconnect):
            recv(old)
    assert live_state(pod2, conv).owner_lease_expires_at == 0
    assert pod1.app.state.live_connections.entries == set()
    new_context, _, accepted, _, busy = connect_when_free(pod2, conv)
    new_context.__exit__(None, None, None)
    assert busy == [] and accepted["pod"] == "pod-2"
