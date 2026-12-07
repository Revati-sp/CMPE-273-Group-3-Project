"""Capacity, a same-tenant pool larger than Alice and Bob, and the classroom assignment order.

Production (the default) offers the least-loaded online agent and stops at max_concurrent.
demo_fixed_order ignores who came online first and follows assignment_order, which the
classroom seed sets to Alice then Bob. Neither strategy matches on an agent's name.
"""

import asyncio
import threading
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from app.assignment import DEMO_FIXED_ORDER, pick_agent
from app.main import create_app
from app.models import AgentAssignment
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.session.store import SessionState, SessionStore
from engagehub_common.testing import auth_headers, memory_runtime
from fastapi.testclient import TestClient
from sqlalchemy import func, select

pytest_plugins = ("tests.test_queue",)

from tests.test_queue import (  # noqa: E402
    ALICE,
    BOB,
    POSTGRES_URL,
    NoHistory,
    agent,
    context_backend,
    entry,
    queue,
    set_status,
    wait_for,
)
from tests.test_routing_rules import SUPERVISOR, agents, entries, escalate, offered_to  # noqa: E402

CAROL = auth_headers(subject="agent-acme-carol", role="agent", name="Carol Diaz")
DAVID = auth_headers(subject="agent-acme-david", role="agent", name="David Nguyen")
NAMES = {
    "agent-acme-alice": ALICE,
    "agent-acme-bob": BOB,
    "agent-acme-carol": CAROL,
    "agent-acme-david": DAVID,
}
T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


def test_demo_order_tries_the_lower_assignment_order_before_whoever_logged_in_first():
    alice, bob = agent("alice", order=1), agent("bob", order=2)
    later = T0 + timedelta(minutes=5)
    presence = {"alice": later, "bob": T0}
    assert pick_agent(entry(), [bob, alice], {}, presence, DEMO_FIXED_ORDER).id == "alice"
    assert pick_agent(entry(), [bob, alice], {}, presence).id == "bob"  # production: Bob came online first


def test_production_stops_at_capacity_and_then_uses_the_next_least_loaded_agent():
    alice, bob = agent("alice", order=1), agent("bob", order=2)
    alice.max_concurrent = 3
    presence = {"alice": T0, "bob": T0}
    # Bob is full, so Alice takes another even though she already has one.
    assert pick_agent(entry(), [alice, bob], {"alice": 1, "bob": 1}, presence).id == "alice"
    # Bob has nothing open, so production prefers him over Alice's spare slot.
    assert pick_agent(entry(), [alice, bob], {"alice": 2}, presence).id == "bob"
    assert pick_agent(entry(), [alice, bob], {"alice": 3}, presence).id == "bob"
    assert pick_agent(entry(), [alice, bob], {"alice": 3, "bob": 1}, presence) is None


def _open(strategy: str):
    runtime = memory_runtime("human-agent-service")
    runtime.settings.human_agent_assignment_strategy = strategy
    http = httpx.AsyncClient(transport=httpx.MockTransport(context_backend))
    app = create_app(runtime=runtime, history=NoHistory(), http=http)
    test_client = TestClient(app)
    test_client.__enter__()
    test_client.kafka = runtime.kafka
    test_client.store = SessionStore(runtime.redis)
    test_client.portal.call(
        test_client.store.create,
        SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="cust-1"),
    )
    return test_client


def test_demo_strategy_offers_alice_before_bob_when_bob_came_online_first():
    client = _open(DEMO_FIXED_ORDER)
    try:
        set_status(client, BOB, "available")
        set_status(client, ALICE, "available")
        escalate(client, "c1")
        assert offered_to(client, "c1") == "agent-acme-alice"
    finally:
        client.__exit__(None, None, None)


def test_new_agents_keep_their_capacity_and_production_does_not_overfill_them(client):
    created = client.post("/agents", json={"id": "agent-acme-carol", "name": "Carol Diaz"}, headers=SUPERVISOR)
    assert created.status_code == 201 and created.json()["max_concurrent"] == 3  # API default, not a forced 1
    edited = client.patch("/agents/agent-acme-carol", json={"max_concurrent": 2}, headers=SUPERVISOR)
    assert edited.status_code == 200 and edited.json()["max_concurrent"] == 2
    david = client.post(
        "/agents",
        json={"id": "agent-acme-david", "name": "David Nguyen", "max_concurrent": 3},
        headers=SUPERVISOR,
    )
    assert david.status_code == 201 and david.json()["max_concurrent"] == 3
    listed = agents(client)
    assert listed["agent-acme-alice"]["max_concurrent"] == 1  # classroom seed
    assert listed["agent-acme-bob"]["max_concurrent"] == 1
    assert [listed[i]["assignment_order"] for i in ("agent-acme-alice", "agent-acme-bob")] == [1, 2]

    for headers in (ALICE, BOB, CAROL, DAVID):
        set_status(client, headers, "available")
    # Online order is Alice, Bob, Carol, David. Equal load follows that order, then capacity stops each one.
    expected = {
        "c1": "agent-acme-alice",
        "c2": "agent-acme-bob",
        "c3": "agent-acme-carol",
        "c4": "agent-acme-david",
        "c5": "agent-acme-carol",
        "c6": "agent-acme-david",
        "c7": "agent-acme-david",
    }
    for conv, owner in expected.items():
        escalate(client, conv)
        assert offered_to(client, conv) == owner
    escalate(client, "c8")
    wait_for(lambda: entries(client).get("c8", {}).get("status") == "waiting")
    assert client.patch("/agents/agent-acme-carol", json={"max_concurrent": 1}, headers=SUPERVISOR).status_code == 409

    for conv, owner in expected.items():
        response = client.post(f"/queue/{conv}/accept", headers=NAMES[owner])
        assert response.status_code == 200, response.text
    listed = agents(client)
    assert listed["agent-acme-alice"]["status"] == "busy" and listed["agent-acme-alice"]["active_conversations"] == 1
    assert listed["agent-acme-bob"]["status"] == "busy"
    assert listed["agent-acme-carol"]["status"] == "busy" and listed["agent-acme-carol"]["active_conversations"] == 2
    assert listed["agent-acme-david"]["status"] == "busy" and listed["agent-acme-david"]["active_conversations"] == 3

    assert client.post("/conversations/c4/resolve", headers=DAVID).status_code == 200
    assert agents(client)["agent-acme-david"]["status"] == "available"
    assert offered_to(client, "c8") == "agent-acme-david"

    globex = auth_headers(subject="admin-globex", role="admin", tenant="globex")
    globex_ids = {a["id"] for a in client.get("/agents", headers=globex).json()}
    assert "agent-acme-carol" not in globex_ids and "agent-acme-david" not in globex_ids
    assert (
        queue(client, auth_headers(subject="agent-globex-carol", role="agent", tenant="globex", name="Carol"))[
            "waiting"
        ]
        == []
    )


@pytest.mark.skipif(not POSTGRES_URL, reason="set TEST_POSTGRES_URL to exercise PostgreSQL advisory and row locks")
def test_two_workers_cannot_create_two_assignments_on_postgresql(client):
    """Two queue workers, one PostgreSQL database. Not two live service replicas."""
    queue_service = client.app.state.queue
    assert queue_service.db.dialect == "postgresql"
    client.portal.call(
        client.store.create,
        SessionState(conversation_id="c-race", session_id="s-race", tenant_id="acme", customer_id="cust-1"),
    )
    event = EventEnvelope(
        event_id="handoff-race",
        event_type=EventType.HANDOFF_REQUESTED,
        conversation_id="c-race",
        tenant_id="acme",
        customer_id="cust-1",
        producer_service="virtual-agent-service",
        payload={"summary": "race", "reason": "customer_request", "priority": 1, "intent": "unknown"},
    )

    async def both_workers():
        await asyncio.gather(queue_service.handle_event(event, None), queue_service.handle_event(event, None))

    client.portal.call(both_workers)
    assert [e["conversation_id"] for e in entries(client).values() if e["conversation_id"] == "c-race"] == ["c-race"]

    set_status(client, ALICE, "unavailable")
    set_status(client, BOB, "unavailable")
    results = []
    start = threading.Barrier(2)

    def take(headers):
        start.wait()
        results.append(client.post("/queue/c-race/accept", headers=headers).status_code)

    threads = [threading.Thread(target=take, args=(headers,)) for headers in (ALICE, BOB)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(results) == [200, 409]

    async def accepted_rows():
        async with queue_service.db.session() as session:
            return int(
                await session.scalar(
                    select(func.count()).where(
                        AgentAssignment.conversation_id == "c-race", AgentAssignment.action == "accepted"
                    )
                )
                or 0
            )

    assert client.portal.call(accepted_rows) == 1
