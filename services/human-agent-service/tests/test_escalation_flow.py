"""Queue ordering, ownership, handoff payload, and the named Kafka events."""

import subprocess
import sys
from pathlib import Path

from app.models import STATUS_BUSY
from engagehub_common.events import EventType
from engagehub_common.session.store import SessionState
from engagehub_common.topics import AGENT_EVENTS, ESCALATIONS, SESSION_EVENTS

pytest_plugins = ("tests.test_queue",)

from tests.test_queue import ALICE, BOB, CAROL, handoff, queue, set_status, wait_for  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]


def test_the_queue_is_strictly_first_in_first_out(client):
    """Priority no longer reorders the queue: the older conversation stays first."""
    client.portal.call(
        client.store.create,
        SessionState(conversation_id="c2", session_id="s2", tenant_id="acme", customer_id="cust-1"),
    )
    handoff(client, "c1", priority=1)
    wait_for(lambda: len(queue(client)["waiting"]) == 1)
    handoff(client, "c2", priority=5)
    wait_for(lambda: len(queue(client)["waiting"]) == 2)
    assert [item["conversation_id"] for item in queue(client)["waiting"]] == ["c1", "c2"]


def test_a_long_wait_is_not_promoted(client):
    client.app.state.queue.settings.queue_timeout_seconds = -1
    handoff(client, priority=1)
    wait_for(lambda: queue(client)["waiting"])
    entry = queue(client)["waiting"][0]
    assert entry["priority"] == 1 and not entry["timed_out"] and not entry["reason"].startswith("queue_timeout")


def test_handoff_summary_is_rules_based_and_a_duplicate_event_is_ignored(client):
    handoff(client, summary="Customer asked about ORD-1001.", sentiment=-0.8, frustrated=True)
    wait_for(lambda: queue(client)["waiting"])
    handoff(client, summary="Customer asked about ORD-1001.", sentiment=-0.8, frustrated=True)
    summaries = [e for e in client.kafka.events(ESCALATIONS) if e.event_type == EventType.HANDOFF_SUMMARY_CREATED]
    assert len(summaries) == 1
    handoff_payload = summaries[0].payload["handoff"]
    assert handoff_payload["summary_method"] == "rules"
    assert handoff_payload["frustration_level"] == "high"
    assert handoff_payload["order_id"] == "ORD-1001"
    assert handoff_payload["tenant_id"] == "acme" and handoff_payload["conversation_id"] == "c1"
    assert summaries[0].payload["idempotency_key"] == "handoff-summary:handoff-c1"
    assert summaries[0].correlation_id
    assert len(queue(client)["waiting"]) == 1


def test_reject_and_accept_publish_named_events(client):
    set_status(client, ALICE, "available")
    set_status(client, BOB, STATUS_BUSY)
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    assert client.post("/queue/c1/reject", headers=ALICE).status_code == 200
    rejected = [e for e in client.kafka.events(AGENT_EVENTS) if e.event_type == EventType.HUMAN_AGENT_REJECTED]
    assert rejected and rejected[0].payload["idempotency_key"]
    assert rejected[0].tenant_id == "acme" and rejected[0].conversation_id == "c1"
    set_status(client, BOB, "available")
    wait_for(lambda: queue(client, BOB)["offers"])
    assert client.post("/queue/c1/accept", headers=BOB).status_code == 200
    accepted = [e for e in client.kafka.events(AGENT_EVENTS) if e.event_type == EventType.HUMAN_AGENT_ACCEPTED]
    assert accepted and accepted[0].payload["idempotency_key"]
    assert client.portal.call(client.store.get, "acme", "c1").assigned_agent_id == "agent-acme-bob"


def test_reassign_moves_ownership_and_blocks_the_previous_agent(client):
    set_status(client, ALICE, "available")
    set_status(client, BOB, "available")
    handoff(client, intent="order")
    wait_for(lambda: queue(client, ALICE)["offers"] or queue(client, BOB)["offers"])
    owner_headers = ALICE if queue(client, ALICE)["offers"] else BOB
    other_headers = BOB if owner_headers is ALICE else ALICE
    assert client.post("/queue/c1/accept", headers=owner_headers).status_code == 200
    target = "agent-acme-bob" if owner_headers is ALICE else "agent-acme-alice"
    response = client.post("/conversations/c1/reassign", json={"target_agent_id": target}, headers=owner_headers)
    assert response.status_code == 200 and response.json()["assigned_to"] == target
    assert client.portal.call(client.store.get, "acme", "c1").assigned_agent_id == target
    assert client.post("/conversations/c1/resolve", headers=owner_headers).status_code == 403
    assert client.post("/conversations/c1/resolve", headers=other_headers).status_code == 200
    resolved = [e for e in client.kafka.events(SESSION_EVENTS) if e.event_type == EventType.CONVERSATION_RESOLVED_NAMED]
    assert resolved and resolved[0].payload["idempotency_key"]


def test_reassign_cannot_cross_tenants_or_reach_an_offline_agent(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    client.post("/queue/c1/accept", headers=ALICE)
    cross_tenant = client.post(
        "/conversations/c1/reassign", json={"target_agent_id": "agent-globex-carol"}, headers=ALICE
    )
    assert cross_tenant.status_code == 404
    assert (
        client.post("/conversations/c1/reassign", json={"target_agent_id": "agent-acme-bob"}, headers=ALICE).status_code
        == 409
    )
    assert client.post("/conversations/c1/notes", json={"text": "checked the order"}, headers=ALICE).status_code == 201
    assert client.get("/conversations/c1/notes", headers=CAROL).json() == []


def test_transfer_publishes_the_named_event(client):
    set_status(client, ALICE, "available")
    set_status(client, BOB, "available")
    handoff(client)
    wait_for(lambda: queue(client, ALICE)["offers"])  # Alice came online first
    client.post("/queue/c1/accept", headers=ALICE)
    assert (
        client.post("/conversations/c1/transfer", json={"target_agent_id": "agent-acme-bob"}, headers=ALICE).status_code
        == 200
    )
    named = [e for e in client.kafka.events(AGENT_EVENTS) if e.event_type == EventType.CONVERSATION_TRANSFERRED]
    assert named and named[0].payload["target_agent_id"] == "agent-acme-bob"
    assert named[0].payload["idempotency_key"]


def test_demo_script_walks_the_escalation():
    completed = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "demo_human_escalation.py")],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr
    output = completed.stdout
    for step in (
        "question:",
        "escalated:",
        "handoff:",
        "accepted:",
        "note:",
        "resolved:",
        "summary_method: rules",
    ):
        assert step in output
