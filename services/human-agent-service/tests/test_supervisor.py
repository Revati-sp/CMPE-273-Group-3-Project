"""The supervisor console: the tenant's whole queue, and moving a conversation to a human."""

from functools import partial

from engagehub_common.events import EventType
from engagehub_common.testing import auth_headers
from engagehub_common.topics import ESCALATIONS

pytest_plugins = ("tests.test_queue",)

from tests.test_queue import ALICE, BOB, handoff, set_status, wait_for  # noqa: E402

SUPERVISOR = auth_headers(subject="admin-acme-supervisor", role="admin", name="Support Supervisor")
GLOBEX_SUPERVISOR = auth_headers(subject="admin-globex", role="admin", tenant="globex", name="Globex Admin")


def escalations(client):
    return [e for e in client.kafka.events(ESCALATIONS) if e.event_type == EventType.ESCALATION_REQUESTED]


def test_supervisor_transfers_a_virtual_conversation_to_the_human_path(client):
    response = client.post("/conversations/c1/takeover", json={"note": "Customer sounds upset."}, headers=SUPERVISOR)
    assert response.status_code == 202
    assert response.json()["status"] == "transfer_requested"
    [event] = escalations(client)
    assert event.conversation_id == "c1" and event.tenant_id == "acme" and event.customer_id == "cust-1"
    assert event.payload["reason"] == "supervisor_decision"
    assert event.payload["summary"] == "Customer sounds upset."
    assert event.payload["requested_by"] == "admin-acme-supervisor"


def test_a_repeated_click_publishes_the_same_event(client):
    first = client.post("/conversations/c1/takeover", headers=SUPERVISOR).json()["event_id"]
    second = client.post("/conversations/c1/takeover", headers=SUPERVISOR).json()["event_id"]
    assert first == second  # consumers drop the duplicate by event ID


def test_only_conversations_with_a_virtual_agent_can_be_taken_over(client):
    client.portal.call(partial(client.store.update, "acme", "c1", workflow_state="human_active"))
    response = client.post("/conversations/c1/takeover", headers=SUPERVISOR)
    assert response.status_code == 409
    assert escalations(client) == []


def test_takeover_is_for_supervisors_in_the_same_tenant(client):
    assert client.post("/conversations/c1/takeover", headers=ALICE).status_code == 403
    assert client.post("/conversations/c1/takeover", headers=GLOBEX_SUPERVISOR).status_code == 404
    assert client.post("/conversations/nope/takeover", headers=SUPERVISOR).status_code == 404
    assert escalations(client) == []


def test_overview_lists_every_open_entry_with_agent_names(client):
    set_status(client, ALICE, "available")
    handoff(client, intent="order")
    wait_for(lambda: client.get("/queue/overview", headers=SUPERVISOR).json()["entries"])
    [entry] = client.get("/queue/overview", headers=SUPERVISOR).json()["entries"]
    assert entry["conversation_id"] == "c1"
    assert entry["status"] == "offered" and entry["offered_to_name"] == "Alice Morgan"
    assert client.post("/queue/c1/accept", headers=ALICE).status_code == 200
    [entry] = client.get("/queue/overview", headers=SUPERVISOR).json()["entries"]
    assert entry["status"] == "assigned" and entry["assigned_to_name"] == "Alice Morgan"


def test_overview_is_for_supervisors(client):
    assert client.get("/queue/overview", headers=BOB).status_code == 403
    assert client.get("/queue/overview", headers=GLOBEX_SUPERVISOR).json() == {"entries": []}
