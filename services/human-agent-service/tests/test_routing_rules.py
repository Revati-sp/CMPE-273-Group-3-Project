"""The human-agent routing rules for the Alice and Bob demo (docs/support-portals.md).

Each conversation is offered to one available agent; accepting it makes that agent busy, so
the next conversation goes to the other agent, and when both are busy or unavailable it waits
in the queue. Resolving or transferring frees the agent and the next waiting customer is
offered to them.
"""

import threading

from engagehub_common.events import EventType
from engagehub_common.session.store import SessionState
from engagehub_common.testing import auth_headers
from engagehub_common.topics import AGENT_EVENTS, CHAT_MESSAGES, SESSION_EVENTS

pytest_plugins = ("tests.test_queue",)

from tests.test_queue import ALICE, BOB, CAROL, handoff, queue, set_status, wait_for  # noqa: E402

SUPERVISOR = auth_headers(subject="admin-acme-supervisor", role="admin", name="Support Supervisor")
NAMES = {"agent-acme-alice": ALICE, "agent-acme-bob": BOB}


def conversation(client, conv):
    client.portal.call(
        client.store.create,
        SessionState(conversation_id=conv, session_id=f"s-{conv}", tenant_id="acme", customer_id="cust-1"),
    )


def escalate(client, conv):
    """A conversation the virtual agents could not handle enters the human queue."""
    if conv != "c1":
        conversation(client, conv)
    handoff(client, conv, intent="unknown", reason="unsupported_request")


def agents(client):
    return {a["id"]: a for a in client.get("/agents", headers=SUPERVISOR).json()}


def entries(client):
    return {e["conversation_id"]: e for e in client.get("/queue/overview", headers=SUPERVISOR).json()["entries"]}


def offered_to(client, conv):
    wait_for(lambda: conv in entries(client) and entries(client)[conv]["status"] == "offered")
    return entries(client)[conv]["offered_to"]


def accept(client, conv):
    owner = offered_to(client, conv)
    response = client.post(f"/queue/{conv}/accept", headers=NAMES[owner])
    assert response.status_code == 200, response.text
    return owner


def both_available(client):
    set_status(client, ALICE, "available")
    set_status(client, BOB, "available")


def other(agent_id):
    return "agent-acme-bob" if agent_id == "agent-acme-alice" else "agent-acme-alice"


def test_with_an_empty_queue_both_agents_stay_available(client):
    both_available(client)
    listed = agents(client)
    assert listed["agent-acme-alice"]["status"] == "available"
    assert listed["agent-acme-bob"]["status"] == "available"
    assert entries(client) == {}


def test_a_new_conversation_is_offered_to_one_available_agent_who_must_accept(client):
    both_available(client)
    escalate(client, "c1")
    owner = offered_to(client, "c1")
    assert queue(client, NAMES[owner])["offers"][0]["conversation_id"] == "c1"
    assert queue(client, NAMES[other(owner)])["offers"] == []
    # Not live until accepted: the session is still waiting for a human.
    assert client.portal.call(client.store.get, "acme", "c1").workflow_state == "virtual"
    accept(client, "c1")
    assert agents(client)[owner]["status"] == "busy"
    assert client.portal.call(client.store.get, "acme", "c1").assigned_agent_id == owner


def test_when_one_agent_is_busy_the_next_conversation_goes_to_the_other(client):
    both_available(client)
    escalate(client, "c1")
    first = accept(client, "c1")
    escalate(client, "c2")
    assert offered_to(client, "c2") == other(first)


def test_an_open_offer_also_counts_as_work(client):
    both_available(client)
    escalate(client, "c1")
    escalate(client, "c2")
    assert offered_to(client, "c1") != offered_to(client, "c2")


def test_when_both_agents_are_busy_new_conversations_wait_in_order(client):
    both_available(client)
    escalate(client, "c1")
    accept(client, "c1")
    escalate(client, "c2")
    accept(client, "c2")
    for conv in ("c3", "c4", "c5"):
        # Different conversations go to different Kafka partitions, so their relative order is
        # only defined once each one is in the queue: wait for it before escalating the next.
        escalate(client, conv)
        wait_for(lambda conv=conv: conv in entries(client))
    wait_for(lambda: len(queue(client)["waiting"]) == 3)
    waiting = queue(client)["waiting"]
    assert [e["conversation_id"] for e in waiting] == ["c3", "c4", "c5"]
    assert [e["position"] for e in waiting] == [1, 2, 3]


def test_when_both_agents_are_unavailable_conversations_wait_and_the_customer_is_told(client):
    set_status(client, ALICE, "offline")
    set_status(client, BOB, "offline")
    escalate(client, "c1")
    wait_for(lambda: len(queue(client)["waiting"]) == 1)
    assert entries(client)["c1"]["status"] == "waiting"
    wait_for(lambda: any("in line" in e.payload["text"] for e in client.kafka.events(CHAT_MESSAGES)))


def test_resolving_frees_the_agent_and_the_next_waiting_customer_is_offered(client):
    both_available(client)
    escalate(client, "c1")
    first = accept(client, "c1")
    escalate(client, "c2")
    accept(client, "c2")
    escalate(client, "c3")
    wait_for(lambda: entries(client).get("c3", {}).get("status") == "waiting")
    assert client.post("/conversations/c1/resolve", headers=NAMES[first]).status_code == 200
    assert agents(client)[first]["status"] == "available"
    assert offered_to(client, "c3") == first


def test_transferring_back_to_the_virtual_agents_frees_the_agent(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    response = client.post("/conversations/c1/transfer", json={"target_agent_id": None}, headers=NAMES[owner])
    assert response.status_code == 200
    assert agents(client)[owner]["status"] == "available"


def test_a_transfer_only_goes_to_a_free_agent(client):
    both_available(client)
    escalate(client, "c1")
    first = accept(client, "c1")
    escalate(client, "c2")
    accept(client, "c2")  # the other agent is now busy too
    body = {"target_agent_id": other(first)}
    response = client.post("/conversations/c1/transfer", json=body, headers=NAMES[first])
    assert response.status_code == 409 and "busy" in response.json()["detail"]


def test_an_agent_who_is_chatting_cannot_become_available(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    response = client.put("/agents/me/status", json={"status": "available"}, headers=NAMES[owner])
    assert response.status_code == 409
    assert agents(client)[owner]["status"] == "busy"


def test_two_agents_cannot_accept_the_same_conversation(client):
    set_status(client, ALICE, "offline")
    set_status(client, BOB, "offline")
    escalate(client, "c1")
    wait_for(lambda: len(queue(client)["waiting"]) == 1)
    results = []
    start = threading.Barrier(2)

    def take(headers):
        start.wait()
        results.append(client.post("/queue/c1/accept", headers=headers).status_code)

    threads = [threading.Thread(target=take, args=(h,)) for h in (ALICE, BOB)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(results) == [200, 409]
    [entry] = entries(client).values()
    assert entry["status"] == "assigned" and entry["assigned_to"] in NAMES


def test_an_offer_for_one_agent_cannot_be_taken_by_the_other(client):
    both_available(client)
    escalate(client, "c1")
    owner = offered_to(client, "c1")
    response = client.post("/queue/c1/accept", headers=NAMES[other(owner)])
    assert response.status_code == 409


def test_a_rejected_conversation_is_requeued_and_offered_to_the_other_agent(client):
    both_available(client)
    escalate(client, "c1")
    first = offered_to(client, "c1")
    assert client.post("/queue/c1/reject", headers=NAMES[first]).status_code == 200
    assert offered_to(client, "c1") == other(first)
    requeued = [e for e in client.kafka.events(AGENT_EVENTS) if e.event_type == EventType.CONVERSATION_REQUEUED]
    assert requeued and requeued[0].payload["reason"] == "rejected" and requeued[0].payload["idempotency_key"]


def test_a_redelivered_handoff_does_not_create_a_second_queue_entry(client):
    set_status(client, ALICE, "offline")
    set_status(client, BOB, "offline")
    escalate(client, "c1")
    handoff(client, "c1", intent="unknown")
    wait_for(lambda: len(queue(client)["waiting"]) == 1)
    assert len(entries(client)) == 1


def test_the_workflow_publishes_named_events_with_idempotency_keys(client):
    both_available(client)
    escalate(client, "c1")
    accept(client, "c1")
    events = client.kafka.events(AGENT_EVENTS)
    kinds = {e.event_type for e in events}
    assert {
        EventType.HUMAN_AGENT_ASSIGNED,
        EventType.HUMAN_AGENT_ACCEPTED,
        EventType.HUMAN_AGENT_STATUS_CHANGED,
    } <= kinds
    for event in events:
        assert event.tenant_id == "acme" and event.event_id and event.correlation_id
        assert event.payload["idempotency_key"]


def test_tenant_isolation(client):
    set_status(client, ALICE, "offline")
    set_status(client, BOB, "offline")
    escalate(client, "c1")
    wait_for(lambda: len(queue(client)["waiting"]) == 1)
    assert queue(client, CAROL)["waiting"] == []
    assert client.post("/queue/c1/accept", headers=CAROL).status_code == 404
    globex = auth_headers(subject="admin-globex", role="admin", tenant="globex")
    assert "agent-acme-alice" not in {a["id"] for a in client.get("/agents", headers=globex).json()}


def test_supervisor_adds_edits_and_disables_agents(client):
    created = client.post(
        "/agents", json={"id": "agent-acme-casey", "name": "Casey", "skills": ["orders"]}, headers=SUPERVISOR
    )
    assert created.status_code == 201 and created.json()["status"] == "offline"
    edited = client.patch("/agents/agent-acme-casey", json={"name": "Casey Park"}, headers=SUPERVISOR)
    assert edited.json()["name"] == "Casey Park"
    assert (
        client.post("/agents", json={"id": "agent-acme-casey", "name": "Again"}, headers=SUPERVISOR).status_code == 409
    )
    assert client.post("/agents", json={"id": "x", "name": "X"}, headers=ALICE).status_code == 403
    # A disabled agent is never offered work and cannot make themselves available.
    assert (
        client.patch("/agents/agent-acme-bob", json={"enabled": False}, headers=SUPERVISOR).json()["enabled"] is False
    )
    assert client.put("/agents/me/status", json={"status": "available"}, headers=BOB).status_code == 409
    set_status(client, ALICE, "available")
    escalate(client, "c1")
    assert offered_to(client, "c1") == "agent-acme-alice"


def test_supervisor_cannot_disable_an_agent_in_a_conversation_or_set_their_status(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    response = client.patch(f"/agents/{owner}", json={"enabled": False}, headers=SUPERVISOR)
    assert response.status_code == 409
    client.patch(f"/agents/{owner}", json={"status": "available"}, headers=SUPERVISOR)  # not a field: ignored
    assert agents(client)[owner]["status"] == "busy"


def test_supervisor_sees_each_agents_current_conversation_and_counts(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    listed = agents(client)[owner]
    assert listed["current_conversation"]["conversation_id"] == "c1"
    assert listed["online"] is True and listed["accepted_count"] == 1
    client.post("/conversations/c1/resolve", headers=NAMES[owner])
    listed = agents(client)[owner]
    assert listed["current_conversation"] is None and listed["handled_count"] == 1


def test_supervisor_reassign_moves_the_busy_state(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    target = other(owner)
    response = client.post("/conversations/c1/reassign", json={"target_agent_id": target}, headers=SUPERVISOR)
    assert response.status_code == 200
    listed = agents(client)
    assert listed[target]["status"] == "busy" and listed[owner]["status"] == "available"


# Presence, statuses, idempotency, history (backend-fixes)


def leave(client, agent_id):
    """The agent's dashboard closed: their heartbeat expires."""
    client.portal.call(client.app.state.queue.presence.leave, "acme", agent_id)


def test_an_agent_without_a_heartbeat_is_offline_and_not_offered_work(client):
    both_available(client)
    leave(client, "agent-acme-alice")
    leave(client, "agent-acme-bob")
    listed = agents(client)
    assert listed["agent-acme-alice"]["status"] == "offline" and listed["agent-acme-alice"]["online"] is False
    assert listed["agent-acme-alice"]["chosen_status"] == "available"
    escalate(client, "c1")
    wait_for(lambda: entries(client).get("c1", {}).get("status") == "waiting")
    # Opening the dashboard again (a heartbeat) brings the agent online and dispatches the queue.
    assert client.get("/agents/me", headers=BOB).status_code == 200
    assert offered_to(client, "c1") == "agent-acme-bob"


def test_the_agent_who_logged_in_first_is_offered_first(client):
    set_status(client, BOB, "available")  # Bob logs in first
    set_status(client, ALICE, "available")
    escalate(client, "c1")
    assert offered_to(client, "c1") == "agent-acme-bob"


def test_with_equal_login_times_alice_comes_before_bob(client):
    both_available(client)
    presence = client.app.state.queue.presence
    same = "2026-12-01T09:00:00+00:00"
    for agent_id in ("agent-acme-alice", "agent-acme-bob"):
        client.portal.call(client.app.state.queue.rt.redis.set, presence.key("acme", agent_id), same)
    escalate(client, "c1")
    assert offered_to(client, "c1") == "agent-acme-alice"


def test_unavailable_is_the_agents_choice_and_offline_is_an_alias(client):
    set_status(client, ALICE, "unavailable")
    assert agents(client)["agent-acme-alice"]["status"] == "unavailable"
    set_status(client, ALICE, "offline")  # older clients
    assert agents(client)["agent-acme-alice"]["status"] == "unavailable"
    assert client.put("/agents/me/status", json={"status": "away"}, headers=ALICE).status_code == 422


def test_accept_reject_transfer_and_resolve_are_idempotent(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    again = client.post("/queue/c1/accept", headers=NAMES[owner])
    assert again.status_code == 200 and again.json()["assigned_to"] == owner
    accepted = [e for e in client.kafka.events(AGENT_EVENTS) if e.event_type == EventType.HUMAN_AGENT_ACCEPTED]
    assert len(accepted) == 1  # the repeat published nothing

    target = other(owner)
    body = {"target_agent_id": target}
    assert client.post("/conversations/c1/transfer", json=body, headers=NAMES[owner]).status_code == 200
    assert client.post("/conversations/c1/transfer", json=body, headers=NAMES[owner]).status_code == 200
    transferred = [e for e in client.kafka.events(AGENT_EVENTS) if e.event_type == EventType.CONVERSATION_TRANSFERRED]
    assert len(transferred) == 1

    assert client.post("/queue/c1/reject", headers=NAMES[target]).status_code == 200
    assert client.post("/queue/c1/reject", headers=NAMES[target]).status_code == 200
    rejected = [e for e in client.kafka.events(AGENT_EVENTS) if e.event_type == EventType.HUMAN_AGENT_REJECTED]
    assert len(rejected) == 1

    offered_to(client, "c1")
    final = entries(client)["c1"]["offered_to"]
    assert client.post("/queue/c1/accept", headers=NAMES[final]).status_code == 200
    assert client.post("/conversations/c1/resolve", headers=NAMES[final]).status_code == 200
    assert client.post("/conversations/c1/resolve", headers=NAMES[final]).status_code == 200
    resolved = [e for e in client.kafka.events(SESSION_EVENTS) if e.event_type == EventType.CONVERSATION_RESOLVED]
    assert len(resolved) == 1


def test_a_second_escalation_of_a_queued_conversation_is_not_queued_twice(client):
    set_status(client, ALICE, "unavailable")
    set_status(client, BOB, "unavailable")
    escalate(client, "c1")
    wait_for(lambda: "c1" in entries(client))
    handoff(client, "c1", event_id="handoff-c1-again", intent="unknown")  # a different event, same conversation
    escalate(client, "c2")
    wait_for(lambda: "c2" in entries(client))
    assert [e["conversation_id"] for e in queue(client)["waiting"]] == ["c1", "c2"]


def test_assignments_and_status_changes_are_recorded(client):
    from app.models import AgentAssignment, AgentStatusChange
    from sqlalchemy import select

    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    client.post("/conversations/c1/resolve", headers=NAMES[owner])

    async def rows(model):
        async with client.app.state.queue.db.session() as session:
            return list((await session.scalars(select(model).order_by(model.created_at))).all())

    steps = [(a.action, a.agent_id) for a in client.portal.call(rows, AgentAssignment) if a.conversation_id == "c1"]
    assert steps == [("offered", owner), ("accepted", owner), ("resolved", owner)]
    changes = [
        (c.previous_status, c.status, c.conversation_id)
        for c in client.portal.call(rows, AgentStatusChange)
        if c.agent_id == owner
    ]
    assert ("available", "busy", "c1") in changes and ("busy", "available", None) in changes


def test_the_status_change_event_carries_the_conversation(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    busy = [
        e for e in client.kafka.events(AGENT_EVENTS)
        if e.event_type == EventType.HUMAN_AGENT_STATUS_CHANGED and e.payload["status"] == "busy"
    ]  # fmt: skip
    [event] = busy
    assert event.tenant_id == "acme" and event.conversation_id == "c1" and event.customer_id == "cust-1"
    assert event.payload["agent_id"] == owner and event.payload["timestamp"] and event.payload["idempotency_key"]
    assert event.correlation_id


def test_the_queue_position_is_written_to_the_session_snapshot(client):
    set_status(client, ALICE, "unavailable")
    set_status(client, BOB, "unavailable")
    escalate(client, "c1")
    wait_for(lambda: "c1" in entries(client))
    escalate(client, "c2")
    wait_for(lambda: client.portal.call(client.store.get, "acme", "c2").queue_position == 2)
    state = client.portal.call(client.store.get, "acme", "c1")
    assert (state.queue_state, state.queue_position) == ("waiting", 1)
    set_status(client, ALICE, "available")
    wait_for(lambda: client.portal.call(client.store.get, "acme", "c1").queue_state == "offered")
    assert client.portal.call(client.store.get, "acme", "c2").queue_position == 1


def test_an_agent_lists_their_own_conversations_and_a_supervisor_any(client):
    both_available(client)
    escalate(client, "c1")
    owner = accept(client, "c1")
    mine = client.get(f"/agents/{owner}/conversations", headers=NAMES[owner])
    assert [e["conversation_id"] for e in mine.json()] == ["c1"]
    assert client.get(f"/agents/{owner}/conversations", headers=NAMES[other(owner)]).status_code == 403
    assert client.get(f"/agents/{owner}/conversations", headers=SUPERVISOR).json()[0]["status"] == "assigned"
    client.post("/conversations/c1/resolve", headers=NAMES[owner])
    assert client.get(f"/agents/{owner}/conversations", headers=SUPERVISOR).json() == []
    closed = client.get(f"/agents/{owner}/conversations?include_closed=true", headers=SUPERVISOR).json()
    assert [e["status"] for e in closed] == ["resolved"]
    globex = auth_headers(subject="admin-globex", role="admin", tenant="globex")
    assert client.get(f"/agents/{owner}/conversations", headers=globex).status_code == 404


def test_a_conversations_assignment_history_is_readable(client):
    both_available(client)
    escalate(client, "c1")
    first = offered_to(client, "c1")
    client.post("/queue/c1/reject", headers=NAMES[first])
    second = offered_to(client, "c1")
    client.post("/queue/c1/accept", headers=NAMES[second])
    steps = [
        (s["action"], s["agent_id"]) for s in client.get("/conversations/c1/assignments", headers=SUPERVISOR).json()
    ]
    assert steps == [("offered", first), ("rejected", first), ("offered", second), ("accepted", second)]
    globex = auth_headers(subject="admin-globex", role="admin", tenant="globex")
    assert client.get("/conversations/c1/assignments", headers=globex).json() == []
