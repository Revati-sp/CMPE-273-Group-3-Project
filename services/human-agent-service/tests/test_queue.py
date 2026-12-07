import os
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
from app.assignment import estimate_wait_seconds, pick_agent
from app.main import create_app
from app.models import HumanAgent, QueueEntry
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.session.history import HistoryUnavailable
from engagehub_common.session.store import SessionState, SessionStore
from engagehub_common.testing import auth_headers, memory_runtime
from engagehub_common.topics import AGENT_EVENTS, ANALYTICS, CHAT_MESSAGES, ESCALATIONS, NOTIFICATIONS
from fastapi.testclient import TestClient

ALICE = auth_headers(subject="agent-acme-alice", role="agent", name="Alice Morgan")
BOB = auth_headers(subject="agent-acme-bob", role="agent", name="Bob Reyes")
CAROL = auth_headers(subject="agent-globex-carol", role="agent", tenant="globex", name="Carol")


class NoHistory:
    async def messages_after(self, *_a, **_k):
        raise HistoryUnavailable("unused")

    async def restore_session(self, *_):
        return False


VIRTUAL_AGENTS = {
    "agents": [
        {"agent_type": t, "online": t != "billing", "health": "healthy" if t != "billing" else "offline",
         "active_conversations": 1 if t == "order_tracking" else 0, "completed": 3 if t == "order_tracking" else 0,
         "failed": 0, "escalations": 1 if t == "supervisor" else 0}
        for t in ("product_advisor", "order_tracking", "returns_refunds", "billing", "technical_support", "faq",
                  "complaint_management", "supervisor")
    ]
}  # fmt: skip


def context_backend(request: httpx.Request) -> httpx.Response:
    if request.url.path.endswith("/agents/status"):
        return httpx.Response(200, json=VIRTUAL_AGENTS)
    if request.url.path.endswith("/live/stats"):
        return httpx.Response(200, json={"handovers": {"total": 2, "by_state": {"handover_completed": 2}}})
    if request.url.path == "/conversations":
        return httpx.Response(200, json=[
            {"id": "c1", "customer_id": "cust-1", "workflow_state": "waiting_human"},
            {"id": "c9", "customer_id": "cust-9", "workflow_state": "virtual"},
        ])  # fmt: skip
    if "/customers/" in request.url.path:
        return httpx.Response(200, json={"id": "cust-1", "tier": "vip"})
    if request.url.path.endswith("/orders"):
        return httpx.Response(200, json=[{"id": "ORD-1"}])
    if request.url.path.endswith("/messages"):
        return httpx.Response(200, json=[{"sequence_number": 1}])
    if "/conversations/" in request.url.path:
        return httpx.Response(200, json={"customer_id": "cust-1", "summary": "AI summary"})
    return httpx.Response(404)


# With TEST_POSTGRES_URL set, every test runs against PostgreSQL through the versioned
# migrations (real row locks and advisory locks); otherwise on SQLite from the models.
POSTGRES_URL = os.environ.get("TEST_POSTGRES_URL")


def reset_postgres(url: str) -> None:
    import asyncio

    from engagehub_common.db import Database
    from sqlalchemy import text

    async def drop() -> None:
        db = Database(url)
        async with db.engine.begin() as conn:
            for table in ("agent_assignments", "agent_status_changes", "queue_entries", "internal_notes",
                          "human_agents", "schema_migrations"):  # fmt: skip
                await conn.execute(text(f"DROP TABLE IF EXISTS {table} CASCADE"))
        await db.dispose()

    asyncio.run(drop())


@pytest.fixture
def client():
    runtime = memory_runtime("human-agent-service")
    if POSTGRES_URL:
        from engagehub_common.db import Database

        reset_postgres(POSTGRES_URL)
        runtime.db = Database(POSTGRES_URL)
    http = httpx.AsyncClient(transport=httpx.MockTransport(context_backend))
    app = create_app(runtime=runtime, history=NoHistory(), http=http)
    with TestClient(app) as test_client:
        test_client.kafka = runtime.kafka
        test_client.store = SessionStore(runtime.redis)
        test_client.portal.call(
            test_client.store.create,
            SessionState(conversation_id="c1", session_id="s", tenant_id="acme", customer_id="cust-1"),
        )
        yield test_client
        if POSTGRES_URL:
            # An injected runtime is not closed by the app: release its connections here,
            # on the event loop that opened them.
            test_client.portal.call(runtime.db.dispose)


def handoff(client, conv="c1", event_id=None, tenant="acme", **payload):
    event = EventEnvelope(
        event_id=event_id or f"handoff-{conv}",
        event_type=EventType.HANDOFF_REQUESTED,
        conversation_id=conv,
        tenant_id=tenant,
        customer_id="cust-1",
        producer_service="virtual-agent-service",
        payload={"summary": "AI summary", "reason": "customer_request", "priority": 1, "intent": "billing", **payload},
    )
    client.kafka.append(ESCALATIONS, conv.encode(), event.to_bytes())


def wait_for(predicate, timeout=3):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def queue(client, headers=ALICE):
    return client.get("/queue", headers=headers).json()


def set_status(client, headers, status):
    assert client.put("/agents/me/status", json={"status": status}, headers=headers).status_code == 200


def test_handoff_enters_queue_with_wait_estimate_and_summary(client):
    handoff(client)
    wait_for(lambda: queue(client)["waiting"])
    entry = queue(client)["waiting"][0]
    assert entry["summary"] == "AI summary" and entry["position"] == 1 and entry["estimated_wait_seconds"] > 0
    wait_for(lambda: any("in line" in e.payload["text"] for e in client.kafka.events(CHAT_MESSAGES)))


def test_redelivered_handoff_does_not_enqueue_twice(client):
    handoff(client)
    handoff(client)
    wait_for(lambda: queue(client)["waiting"])
    time.sleep(0.1)
    assert len(queue(client)["waiting"]) == 1


def test_available_agent_receives_offer_and_accept_assigns(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    assert client.post("/queue/c1/accept", headers=ALICE).status_code == 200

    view = queue(client)
    assert view["assigned"][0]["conversation_id"] == "c1" and view["offers"] == []
    state = client.portal.call(client.store.get, "acme", "c1")
    assert state.assigned_agent_id == "agent-acme-alice" and state.workflow_state == "human_active"
    assert EventType.AGENT_ASSIGNED in [e.event_type for e in client.kafka.events(AGENT_EVENTS)]
    assert client.kafka.events(ANALYTICS)
    assert client.kafka.events(NOTIFICATIONS)[0].payload["kind"] == "agent_assigned"
    assert any("has joined" in e.payload["text"] for e in client.kafka.events(CHAT_MESSAGES))


def test_reject_moves_offer_to_the_next_agent(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    set_status(client, BOB, "available")
    assert client.post("/queue/c1/reject", headers=ALICE).status_code == 200
    assert queue(client, BOB)["offers"][0]["conversation_id"] == "c1"
    assert queue(client, ALICE)["offers"] == []


def test_two_agents_cannot_take_the_same_conversation(client):
    set_status(client, ALICE, "available")
    set_status(client, BOB, "busy")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    assert client.post("/queue/c1/accept", headers=BOB).status_code == 409
    assert client.post("/queue/c1/accept", headers=ALICE).status_code == 200
    assert client.post("/queue/c1/accept", headers=BOB).status_code == 409


def test_transfer_to_colleague_then_accept(client):
    set_status(client, ALICE, "available")
    set_status(client, BOB, "available")
    handoff(client)
    wait_for(lambda: queue(client, ALICE)["offers"] or queue(client, BOB)["offers"])
    # Alice came online first, so she is offered it (skills do not decide the demo order).
    assert queue(client, ALICE)["offers"]
    client.post("/queue/c1/accept", headers=ALICE)
    response = client.post("/conversations/c1/transfer", json={"target_agent_id": "agent-acme-bob"}, headers=ALICE)
    assert response.status_code == 200
    assert queue(client, BOB)["offers"][0]["conversation_id"] == "c1"
    assert client.post("/queue/c1/accept", headers=BOB).status_code == 200


def test_transfer_back_to_virtual_agents(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    client.post("/queue/c1/accept", headers=ALICE)
    assert client.post("/conversations/c1/transfer", json={}, headers=ALICE).status_code == 200
    state = client.portal.call(client.store.get, "acme", "c1")
    assert state.workflow_state == "virtual" and state.assigned_agent_id == ""


def test_resolve_updates_state_and_notifies(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    client.post("/queue/c1/accept", headers=ALICE)
    assert client.post("/conversations/c1/resolve", headers=ALICE).status_code == 200
    assert client.portal.call(client.store.get, "acme", "c1").workflow_state == "resolved"
    assert queue(client)["assigned"] == []
    assert any(n.payload["kind"] == "conversation_resolved" for n in client.kafka.events(NOTIFICATIONS))


def test_only_the_assigned_agent_can_change_a_conversation(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    client.post("/queue/c1/accept", headers=ALICE)
    assert client.post("/conversations/c1/resolve", headers=BOB).status_code == 403
    assert client.post("/conversations/c1/transfer", json={}, headers=BOB).status_code == 403


def test_escalate_raises_priority(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    client.post("/queue/c1/accept", headers=ALICE)
    response = client.post("/conversations/c1/escalate", json={"reason": "legal"}, headers=ALICE)
    assert response.json()["status"] == "escalated" and response.json()["priority"] == 2
    assert any(e.event_type == EventType.CONVERSATION_ESCALATED for e in client.kafka.events(ESCALATIONS))


def test_broker_failure_rolls_back_accept_and_retry_succeeds(client):
    set_status(client, ALICE, "available")
    handoff(client)
    wait_for(lambda: queue(client)["offers"])
    client.kafka.fail_publishes = 1
    assert client.post("/queue/c1/accept", headers=ALICE).status_code == 503
    assert queue(client)["offers"][0]["conversation_id"] == "c1"
    assert client.post("/queue/c1/accept", headers=ALICE).status_code == 200
    joined = [e for e in client.kafka.events(CHAT_MESSAGES) if "has joined" in e.payload["text"]]
    assert len(joined) == 1


def test_notes_and_context_panels(client):
    assert client.post("/conversations/c1/notes", json={"text": "VIP, be careful"}, headers=ALICE).status_code == 201
    assert client.get("/conversations/c1/notes", headers=ALICE).json()[0]["text"] == "VIP, be careful"
    context = client.get("/conversations/c1/context", headers=ALICE).json()
    assert context["summary"] == "AI summary"
    assert context["customer"]["tier"] == "vip" and context["orders"] == [{"id": "ORD-1"}]
    assert context["messages"] == [{"sequence_number": 1}]


def test_tenant_isolation(client):
    client.post("/conversations/c1/notes", json={"text": "secret"}, headers=ALICE)
    handoff(client)
    wait_for(lambda: queue(client)["waiting"])
    assert queue(client, CAROL)["waiting"] == []
    assert client.get("/conversations/c1/notes", headers=CAROL).json() == []
    assert client.post("/queue/c1/accept", headers=CAROL).status_code == 404
    assert {a["id"] for a in client.get("/agents", headers=CAROL).json()} == {"agent-globex-carol", "agent-globex-dave"}


def test_customers_cannot_use_the_agent_api(client):
    customer = auth_headers(subject="cust-1")
    assert client.get("/queue", headers=customer).status_code == 403
    assert client.put("/agents/me/status", json={"status": "busy"}, headers=customer).status_code == 403


def agent(agent_id, status="available", order=100, enabled=True):
    return HumanAgent(
        id=agent_id, tenant_id="acme", name=agent_id, status=status, languages=["en"], skills=[],
        max_concurrent=1, assignment_order=order, enabled=enabled,
    )  # fmt: skip


def entry(**kwargs):
    return QueueEntry(**{"tenant_id": "acme", "intent": "unknown", "language": "en", "rejected_by": [], **kwargs})


T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)


def test_pick_agent_takes_whoever_came_online_first_then_the_assignment_order():
    alice, bob = agent("alice", order=1), agent("bob", order=2)
    assert pick_agent(entry(), [bob, alice], {}, {"alice": T0, "bob": T0}).id == "alice"  # tie: order
    later = T0 + timedelta(minutes=1)
    assert pick_agent(entry(), [alice, bob], {}, {"alice": later, "bob": T0}).id == "bob"  # Bob logged in first
    # Language and skills do not change the order.
    spanish = entry(language="es", intent="billing")
    bob.languages, bob.skills = ["en", "es"], ["billing"]
    assert pick_agent(spanish, [alice, bob], {}, {"alice": T0, "bob": T0}).id == "alice"


def test_pick_agent_needs_an_online_available_enabled_agent_under_capacity():
    online = {"a": T0}
    assert pick_agent(entry(), [agent("a")], {}, online).id == "a"
    assert pick_agent(entry(), [agent("a")], {}, {}) is None  # no heartbeat: offline
    assert pick_agent(entry(), [agent("a", status="busy")], {}, online) is None
    assert pick_agent(entry(), [agent("a", status="unavailable")], {}, online) is None
    assert pick_agent(entry(), [agent("a", enabled=False)], {}, online) is None
    assert pick_agent(entry(), [agent("a")], {"a": 1}, online) is None  # capacity 1 is full
    room = agent("a")
    room.max_concurrent = 2
    assert pick_agent(entry(), [room], {"a": 1}, online).id == "a"
    assert pick_agent(entry(), [room], {"a": 2}, online) is None
    assert pick_agent(entry(rejected_by=["a"]), [agent("a")], {}, online) is None
    other = agent("x")
    other.tenant_id = "globex"
    assert pick_agent(entry(), [other], {}, {"x": T0}) is None


def test_wait_estimate_scales_with_capacity():
    # Free slots, not a headcount: one agent can hold 3, the other has the default of 1.
    available = [SimpleNamespace(status="available", max_concurrent=3), SimpleNamespace(status="available")]
    assert estimate_wait_seconds(3, available, 240) == 180
    assert estimate_wait_seconds(3, [], 240) == 720
    loaded = [SimpleNamespace(id="a", status="available", max_concurrent=3)]
    assert estimate_wait_seconds(2, loaded, 240, {"a": 2}) == 480
