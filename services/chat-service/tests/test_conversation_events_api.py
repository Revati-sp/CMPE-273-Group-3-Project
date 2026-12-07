"""GET /conversations/{id}/events, and the agent and queue fields of the session snapshot."""

import contextlib
from functools import partial

from app.live_snapshots import LiveSessionSnapshot
from engagehub_common.testing import auth_headers
from engagehub_common.topics import LIVE_SESSION_STATE
from tests.test_chaos_recovery import INBOX, ack, messages_until, pods, say, start_conversation  # noqa: F401
from tests.test_live_protocol import ALICE, DANA, TENANT, handshake, url
from tests.test_reply_stream import wait_for

VIC = {"subject": "cust-acme-vic", "tenant": TENANT, "name": "Vic"}


def events(pod, conv, who=DANA, **params):
    return pod.get(f"/conversations/{conv}/events", params=params, headers=auth_headers(**who))


def test_committed_events_are_listed_in_order_with_their_keys(pods):  # noqa: F811
    pod = pods["pod-1"]
    conv = start_conversation(pod)
    with pod.websocket_connect(url("customer", conv)) as ws:
        _, opening = handshake(ws)
        INBOX[id(ws)] = [f for f in opening if f["type"] == "message"]
        assert say(ws, conv, "client-msg-0001", "Where is my order?") == 2
        assert say(ws, conv, "client-msg-0002", "ORD-1101") == 3
    wait_for(lambda: len(events(pod, conv).json()["events"]) == 3)
    body = events(pod, conv).json()
    assert [e["sequence_number"] for e in body["events"]] == [1, 2, 3]
    assert body["contiguous_through"] == 3
    second = body["events"][1]
    assert second["client_message_id"] == "client-msg-0001"
    assert second["idempotency_key"] == f"{TENANT}:{conv}:2"
    assert {e["tenant_id"] for e in body["events"]} == {TENANT}
    later = events(pod, conv, after_sequence=2).json()
    assert [e["sequence_number"] for e in later["events"]] == [3]
    assert later["contiguous_through"] == 3


def test_events_are_only_for_the_customer_and_their_tenant(pods):  # noqa: F811
    pod = pods["pod-1"]
    conv = start_conversation(pod)
    assert events(pod, conv, who=VIC).status_code == 404
    assert events(pod, conv, who={**DANA, "tenant": "globex"}).status_code == 404
    assert events(pod, conv, who=ALICE).status_code == 200  # staff of the tenant
    assert events(pod, "no-such-conversation").status_code == 404


def test_status_and_snapshot_show_the_current_agent_and_queue_position(pods):  # noqa: F811
    pod = pods["pod-1"]
    conv = start_conversation(pod)  # assigned to Alice
    pod.portal.call(partial(pod.store.update, TENANT, conv, queue_state="assigned", queue_position=0))
    status = pod.get(f"/live/{TENANT}/{conv}/status", headers=auth_headers(**DANA)).json()
    assert status["current_agent"]["type"] == "human"
    assert status["current_agent"]["id"] == "agent-acme-alice"
    assert status["queue"] == {"state": "assigned", "position": 0}
    assert status["workflow_state"] == "human_active"

    with contextlib.ExitStack() as sockets:
        ws = sockets.enter_context(pod.websocket_connect(url("customer", conv)))
        handshake(ws)
        INBOX[id(ws)] = []

        def snapshot():
            records = [LiveSessionSnapshot.parse(r.value) for r in pod.kafka.records(LIVE_SESSION_STATE)]
            mine = [s for s in records if s.conversation_id == conv]
            return mine[-1] if mine else None

        wait_for(lambda: snapshot() is not None)
        latest = snapshot()
        assert latest.current_agent_type == "human" and latest.current_agent_id == "agent-acme-alice"
        assert latest.queue_state == "assigned" and latest.workflow_state == "human_active"


def test_older_snapshot_records_without_the_new_fields_still_parse():
    old = (
        b'{"event_type": "LiveSessionSnapshot", "tenant_id": "acme", "conversation_id": "c1", "state": "active",'
        b' "owner_generation": 1, "last_acknowledged_sequence": 2, "last_delivered_sequence": 3,'
        b' "producer_id": "pod-1", "timestamp": "2026-12-01T00:00:00Z"}'
    )
    snapshot = LiveSessionSnapshot.parse(old)
    assert snapshot.queue_position == 0 and snapshot.current_agent_type == ""


def test_supervisors_see_this_tenants_handovers_and_live_sessions(pods):  # noqa: F811
    from tests.test_chaos_recovery import (
        test_a_stopped_pod_releases_the_session_and_the_reconnect_is_immediate as handover,
    )

    handover(pods)  # a real handover from pod-1 to pod-2
    supervisor = auth_headers(subject="admin-acme-supervisor", role="admin", tenant=TENANT)
    stats = pods["pod-2"].get("/live/stats", headers=supervisor).json()
    assert stats["handovers"]["total"] >= 1
    assert stats["handovers"]["by_state"].get("handover_completed", 0) >= 1
    assert stats["handovers"]["recent"][0]["to_pod"] == "pod-2"
    assert stats["this_pod"]["pod"] == "pod-2" and stats["this_pod"]["live_sessions"] >= 0
    globex = auth_headers(subject="admin-globex", role="admin", tenant="globex")
    assert pods["pod-2"].get("/live/stats", headers=globex).json()["handovers"]["total"] == 0
    assert pods["pod-2"].get("/live/stats", headers=auth_headers(**ALICE)).status_code == 403
