"""Capacity on real PostgreSQL: max_concurrent is a hard limit, per tenant, even with concurrent workers.

Skipped without TEST_POSTGRES_URL. The agents here (pat, sam, zed) are ordinary rows made through
POST /agents; no production code names an agent.

TEST_POSTGRES_URL=postgresql+asyncpg://user@127.0.0.1:55493/eh_test python -m pytest tests/test_capacity_postgres.py
"""

import asyncio
import threading

import pytest
from app.models import QueueEntry
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.session.store import SessionState
from engagehub_common.testing import auth_headers
from sqlalchemy import func, select

pytest_plugins = ("tests.test_queue",)

from tests.test_queue import POSTGRES_URL, handoff, queue, set_status, wait_for  # noqa: E402
from tests.test_routing_rules import SUPERVISOR, agents, entries, escalate, offered_to  # noqa: E402

pytestmark = pytest.mark.skipif(not POSTGRES_URL, reason="set TEST_POSTGRES_URL to run against PostgreSQL")

PAT = auth_headers(subject="agent-acme-pat", role="agent", name="Pat Quinn")
SAM = auth_headers(subject="agent-acme-sam", role="agent", name="Sam Lee")
ZED = auth_headers(subject="agent-globex-zed", role="agent", tenant="globex", name="Zed Park")
GLOBEX_ADMIN = auth_headers(subject="admin-globex", role="admin", tenant="globex")


def new_agent(client, admin, agent_id, name, capacity):
    response = client.post("/agents", json={"id": agent_id, "name": name, "max_concurrent": capacity}, headers=admin)
    assert response.status_code == 201, response.text


def assigned_count(client, agent_id):
    async def count():
        async with client.app.state.queue.db.session() as session:
            return int(
                await session.scalar(
                    select(func.count()).where(QueueEntry.assigned_to == agent_id, QueueEntry.status == "assigned")
                )
                or 0
            )

    return client.portal.call(count)


def test_an_agent_with_three_slots_takes_three_and_the_fourth_waits_for_someone_else(client):
    assert client.app.state.queue.db.dialect == "postgresql"
    new_agent(client, SUPERVISOR, "agent-acme-pat", "Pat Quinn", 3)
    new_agent(client, SUPERVISOR, "agent-acme-sam", "Sam Lee", 2)
    set_status(client, PAT, "available")

    for conv in ("c1", "c2", "c3", "c4"):
        escalate(client, conv)
    # The consumer handles escalations concurrently, so which one waits is not fixed; how many is.
    wait_for(lambda: sorted(e["status"] for e in entries(client).values()) == ["offered"] * 3 + ["waiting"])
    by_conv = entries(client)
    offered = sorted(c for c, e in by_conv.items() if e["status"] == "offered")
    (waiting,) = [c for c, e in by_conv.items() if e["status"] == "waiting"]  # the fourth stays queued
    assert {by_conv[c]["offered_to"] for c in offered} == {"agent-acme-pat"}

    for conv in offered:
        assert client.post(f"/queue/{conv}/accept", headers=PAT).status_code == 200
    listed = agents(client)
    assert listed["agent-acme-pat"]["active_conversations"] == 3 and listed["agent-acme-pat"]["status"] == "busy"
    assert assigned_count(client, "agent-acme-pat") == 3  # the database agrees: three, not four
    assert entries(client)[waiting]["status"] == "waiting" and entries(client)[waiting]["offered_to"] is None
    assert client.post(f"/queue/{waiting}/accept", headers=PAT).status_code == 409  # at capacity, never offered
    assert assigned_count(client, "agent-acme-pat") == 3

    # Another available agent in the same tenant receives the waiting conversation.
    set_status(client, SAM, "available")
    assert offered_to(client, waiting) == "agent-acme-sam"
    assert client.post(f"/queue/{waiting}/accept", headers=SAM).status_code == 200
    assert assigned_count(client, "agent-acme-pat") == 3 and assigned_count(client, "agent-acme-sam") == 1
    for agent in agents(client).values():
        assert agent["active_conversations"] <= agent["max_concurrent"], agent["id"]

    # Resolving one frees a slot; Pat returns to Available and can take work again.
    assert client.post(f"/conversations/{offered[0]}/resolve", headers=PAT).status_code == 200
    assert agents(client)["agent-acme-pat"]["status"] == "available"
    assert assigned_count(client, "agent-acme-pat") == 2


def test_assignment_never_crosses_tenants(client):
    new_agent(client, SUPERVISOR, "agent-acme-pat", "Pat Quinn", 1)
    new_agent(client, GLOBEX_ADMIN, "agent-globex-zed", "Zed Park", 3)
    set_status(client, PAT, "available")
    set_status(client, ZED, "available")

    escalate(client, "c1")  # two acme conversations, one slot in acme
    escalate(client, "c2")
    wait_for(lambda: sorted(e["status"] for e in entries(client).values()) == ["offered", "waiting"])
    by_conv = entries(client)
    (waiting,) = [c for c, e in by_conv.items() if e["status"] == "waiting"]
    assert {e["offered_to"] for e in by_conv.values() if e["status"] == "offered"} == {"agent-acme-pat"}
    # Pat is full for acme and Zed has three free slots, but Zed belongs to globex: the waiting one is not his.
    assert queue(client, ZED)["offers"] == [] and queue(client, ZED)["waiting"] == []
    assert by_conv[waiting]["offered_to"] is None

    # The globex tenant's own conversation is offered to Zed, and acme's agent never sees it.
    client.portal.call(
        client.store.create,
        SessionState(conversation_id="g1", session_id="s-g1", tenant_id="globex", customer_id="cust-g"),
    )
    handoff(client, "g1", tenant="globex", intent="unknown", reason="unsupported_request")
    wait_for(lambda: [o["conversation_id"] for o in queue(client, ZED)["offers"]] == ["g1"])
    assert all(o["conversation_id"] != "g1" for o in queue(client, PAT)["offers"])
    assert client.post("/queue/g1/accept", headers=PAT).status_code in (403, 404, 409)
    assert client.post("/queue/g1/accept", headers=ZED).status_code == 200


def test_concurrent_workers_cannot_offer_more_than_the_capacity(client):
    """Six escalations handled at the same moment for an agent with three slots: three offered, three waiting."""
    new_agent(client, SUPERVISOR, "agent-acme-pat", "Pat Quinn", 3)
    set_status(client, PAT, "available")
    queue_service = client.app.state.queue
    conversations = [f"race-{n}" for n in range(6)]
    for conv in conversations:
        client.portal.call(
            client.store.create,
            SessionState(conversation_id=conv, session_id=f"s-{conv}", tenant_id="acme", customer_id="cust-1"),
        )
    events = [
        EventEnvelope(
            event_id=f"handoff-{conv}",
            event_type=EventType.HANDOFF_REQUESTED,
            conversation_id=conv,
            tenant_id="acme",
            customer_id="cust-1",
            producer_service="virtual-agent-service",
            payload={"summary": "race", "reason": "customer_request", "priority": 1, "intent": "unknown"},
        )
        for conv in conversations
    ]

    async def all_workers():
        # Every event is delivered twice, as Kafka may redeliver it, and all twelve run together.
        await asyncio.gather(*(queue_service.handle_event(e, None) for e in events + events))

    client.portal.call(all_workers)
    by_conv = entries(client)
    assert sorted(by_conv) == sorted(conversations)  # one entry per conversation, no duplicates
    statuses = sorted(e["status"] for e in by_conv.values())
    assert statuses == ["offered"] * 3 + ["waiting"] * 3
    assert {e["offered_to"] for e in by_conv.values() if e["status"] == "offered"} == {"agent-acme-pat"}


def test_two_agents_racing_for_one_waiting_conversation_produce_one_assignment(client):
    new_agent(client, SUPERVISOR, "agent-acme-pat", "Pat Quinn", 3)
    new_agent(client, SUPERVISOR, "agent-acme-sam", "Sam Lee", 3)
    set_status(client, PAT, "available")
    escalate(client, "c1")
    assert offered_to(client, "c1") == "agent-acme-pat"
    set_status(client, PAT, "unavailable")  # the offer returns to the queue
    wait_for(lambda: entries(client)["c1"]["status"] == "waiting")
    results, start = [], threading.Barrier(2)

    def take(headers):
        start.wait()
        results.append(client.post("/queue/c1/accept", headers=headers).status_code)

    threads = [threading.Thread(target=take, args=(h,)) for h in (PAT, SAM)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(results) == [200, 409]
    assert assigned_count(client, "agent-acme-pat") + assigned_count(client, "agent-acme-sam") == 1
