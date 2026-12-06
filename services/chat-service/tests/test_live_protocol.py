"""Live-chat WebSocket protocol: /ws/customer/{tenant}/{conversation} and /ws/agent/{tenant}/{conversation}."""

import json

import fakeredis.aioredis
import pytest
from app.main import create_app
from engagehub_common.events import EventEnvelope, EventType, sender
from engagehub_common.session.log import ConversationLog
from engagehub_common.session.store import SessionStore
from engagehub_common.testing import auth_headers, memory_runtime, token
from engagehub_common.topics import CHAT_MESSAGES
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from tests.conftest import KafkaBackedHistory
from tests.test_reply_stream import recv

TENANT = "acme"
DANA = {"subject": "cust-acme-dana", "tenant": TENANT, "name": "Dana"}
VIC = {"subject": "cust-acme-vic", "tenant": TENANT, "name": "Vic"}
ALICE = {"subject": "agent-acme-alice", "tenant": TENANT, "role": "agent", "name": "Alice"}


@pytest.fixture
def client():
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    runtime = memory_runtime("chat-service", redis=redis)
    app = create_app(runtime=runtime, history=KafkaBackedHistory(runtime.kafka, SessionStore(redis)), pod_name="pod-1")
    with TestClient(app) as test_client:
        test_client.kafka = runtime.kafka
        test_client.store = SessionStore(redis)
        test_client.runtime = runtime
        yield test_client


def conversation(client, who=DANA) -> str:
    response = client.post("/conversations", json={}, headers=auth_headers(**who))
    assert response.status_code == 201
    return response.json()["conversation_id"]


def url(endpoint, conv, tenant=TENANT):
    return f"/ws/{endpoint}/{tenant}/{conv}"


def handshake(ws, who=DANA, *, kind="connect", **fields) -> tuple[dict, list[dict]]:
    """Send connect (or reconnect); return the accepted frame and everything up to synchronized."""
    ws.send_json({"type": kind, "token": token(**who), **fields})
    accepted = recv(ws)
    assert accepted["type"] == kind and accepted["status"] == "accepted", accepted
    frames = []
    while True:
        frame = recv(ws)
        frames.append(frame)
        if frame["type"] == kind and frame.get("status") in ("synchronized", "incomplete"):
            return accepted, frames


def send_message(ws, conv, client_message_id, text="hello", **extra):
    ws.send_json({"type": "message", "tenant_id": TENANT, "conversation_id": conv,
                  "client_message_id": client_message_id, "text": text, **extra})  # fmt: skip


def next_of(ws, frame_type):
    while True:
        frame = recv(ws)
        if frame["type"] == frame_type:
            return frame


def assign(client, conv, agent=ALICE):
    async def update():
        await client.store.update(
            TENANT, conv, assigned_agent_type="human", assigned_agent_id=agent["subject"],
            assigned_agent_name=agent["name"], workflow_state="human_active",
        )  # fmt: skip

    client.portal.call(update)


def virtual_reply(client, conv, text, key, customer="cust-acme-dana"):
    log = ConversationLog(client.store, client.runtime.producer, "virtual-agent-service")

    async def append():
        return await log.append(
            tenant_id=TENANT, conversation_id=conv, customer_id=customer, event_type=EventType.AGENT_MESSAGE,
            payload={"text": text, "sender": sender("virtual_agent", "product_advisor", "Product Advisor")},
            idempotency_key=key,
        )  # fmt: skip

    return client.portal.call(append).event


# Connecting


def test_customer_connects_and_receives_history(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        accepted, frames = handshake(ws)
    assert accepted["tenant_id"] == TENANT and accepted["conversation_id"] == conv
    assert accepted["sender_id"] == "cust-acme-dana" and accepted["sender_type"] == "customer"
    assert accepted["protocol_version"] == "1" and accepted["timestamp"].endswith("Z")
    greeting = frames[0]
    assert greeting["type"] == "message" and greeting["sequence_number"] == 1
    assert greeting["sender_type"] == "system" and greeting["replayed"] is True
    assert frames[-1] == {**frames[-1], "type": "connect", "status": "synchronized", "replayed_count": 1,
                          "through_sequence": 1}  # fmt: skip


def test_agent_connects_and_can_send_once_assigned(client):
    conv = conversation(client)
    with client.websocket_connect(url("agent", conv)) as ws:
        accepted, _ = handshake(ws, ALICE)
        assert accepted["sender_type"] == "human_agent" and accepted["sender_id"] == "agent-acme-alice"
        send_message(ws, conv, "agent-msg-0001")
        refused = next_of(ws, "error")
        assert refused["code"] == "not_assigned" and refused["client_message_id"] == "agent-msg-0001"
        assign(client, conv)
        send_message(ws, conv, "agent-msg-0001", "How can I help?")
        delivered = next_of(ws, "delivered")
    assert delivered["sender_type"] == "human_agent" and delivered["sequence_number"] == 2


# Messages


def test_message_is_delivered_once_and_reaches_the_agent(client):
    conv = conversation(client)
    assign(client, conv)
    with client.websocket_connect(url("agent", conv)) as agent, client.websocket_connect(url("customer", conv)) as ws:
        handshake(agent, ALICE)
        handshake(ws)
        send_message(ws, conv, "client-msg-0001", "Where is my order?", sender_id="cust-acme-dana",
                     sender_type="customer", timestamp="2026-12-05T12:00:00Z")  # fmt: skip
        delivered = next_of(ws, "delivered")
        assert delivered["client_message_id"] == "client-msg-0001" and delivered["sequence_number"] == 2
        assert delivered["duplicate"] is False and delivered["sender_id"] == "cust-acme-dana"
        seen_by_agent = next_of(agent, "message")
        assert seen_by_agent["text"] == "Where is my order?" and seen_by_agent["sender_type"] == "customer"
        assert seen_by_agent["client_message_id"] == "client-msg-0001"
        assert seen_by_agent["message_id"] == delivered["message_id"]

        send_message(ws, conv, "client-msg-0001", "Where is my order?")  # a retry after a lost delivered frame
        retry = next_of(ws, "delivered")
    assert retry["duplicate"] is True and retry["message_id"] == delivered["message_id"]
    texts = [e.payload["text"] for e in client.kafka.events(CHAT_MESSAGES) if e.conversation_id == conv]
    assert texts.count("Where is my order?") == 1


def test_messages_are_compatible_with_kafka_and_redis_recovery(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        send_message(ws, conv, "client-msg-0002", "hi")
        next_of(ws, "delivered")
    record = [r for r in client.kafka.records(CHAT_MESSAGES) if r.key == conv.encode()][-1]
    event = EventEnvelope.from_bytes(record.value)
    assert (event.tenant_id, event.conversation_id, event.sequence_number) == (TENANT, conv, 2)
    assert event.payload["client_message_id"] == "client-msg-0002"
    state = client.portal.call(client.store.get, TENANT, conv)
    assert state.seq == 2 and state.last_committed_seq == 2


def test_virtual_agent_replies_arrive_live(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        reply = virtual_reply(client, conv, "Try the Trailhead tent.", "reply-1")
        message = next_of(ws, "message")
    assert message["message_id"] == reply.message_id and message["sender_type"] == "virtual_agent"
    assert message["sender_id"] == "product_advisor" and message["replayed"] is False


# Typing


def test_typing_is_forwarded_both_ways(client):
    conv = conversation(client)
    assign(client, conv)
    with client.websocket_connect(url("agent", conv)) as agent, client.websocket_connect(url("customer", conv)) as ws:
        handshake(agent, ALICE)
        handshake(ws)
        ws.send_json({"type": "typing", "tenant_id": TENANT, "conversation_id": conv, "is_typing": True})
        typing = next_of(agent, "typing")
        assert (typing["sender_id"], typing["sender_type"], typing["is_typing"]) == ("cust-acme-dana", "customer", True)
        agent.send_json({"type": "typing", "tenant_id": TENANT, "conversation_id": conv, "is_typing": False})
        typing = next_of(ws, "typing")
    assert (typing["sender_type"], typing["is_typing"]) == ("human_agent", False)


# Invalid payloads


@pytest.mark.parametrize(
    "payload,code",
    [
        ("not json", "invalid_json"),
        ("[1, 2]", "invalid_json"),
        ('{"type": "shout"}', "unsupported_type"),
        ('{"type": "message", "tenant_id": "acme", "conversation_id": "CONV", "text": "hi"}', "invalid_message"),
        (
            '{"type": "message", "tenant_id": "acme", "conversation_id": "CONV", '
            '"client_message_id": "short", "text": "x"}',
            "invalid_message",
        ),
        (
            '{"type": "message", "tenant_id": "acme", "conversation_id": "CONV", "client_message_id": "client-msg-1",'
            ' "text": ""}',
            "invalid_message",
        ),  # fmt: skip
        (
            '{"type": "typing", "tenant_id": "acme", "conversation_id": "CONV", "is_typing": true, "colour": "red"}',
            "invalid_message",
        ),  # fmt: skip
        (
            '{"type": "message", "tenant_id": "globex", "conversation_id": "CONV", "client_message_id": "client-msg-1",'
            ' "text": "x"}',
            "tenant_mismatch",
        ),  # fmt: skip
        (
            '{"type": "message", "tenant_id": "acme", "conversation_id": "other", "client_message_id": "client-msg-1",'
            ' "text": "x"}',
            "conversation_mismatch",
        ),  # fmt: skip
        (
            '{"type": "message", "tenant_id": "acme", "conversation_id": "CONV", "client_message_id": "client-msg-1",'
            ' "text": "x", "sender_id": "cust-acme-vic"}',
            "sender_mismatch",
        ),  # fmt: skip
        (
            '{"type": "message", "tenant_id": "acme", "conversation_id": "CONV", "client_message_id": "client-msg-1",'
            ' "text": "x", "sender_type": "human_agent"}',
            "sender_mismatch",
        ),  # fmt: skip
        ('{"type": "connect", "token": "TOKEN"}', "already_connected"),
        (
            '{"type": "acknowledged", "tenant_id": "acme", "conversation_id": "CONV", "sequence_number": 99}',
            "invalid_ack",
        ),  # fmt: skip
    ],
)
def test_invalid_frames_get_a_clear_error_and_the_connection_stays_open(client, payload, code):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        ws.send_text(payload.replace("CONV", conv).replace("TOKEN", token(**DANA)))
        error = next_of(ws, "error")
        assert error["code"] == code and error["message"] and error["retryable"] is False
        assert error["tenant_id"] == TENANT and error["conversation_id"] == conv
        if '"client_message_id": "client-msg-1"' in payload:
            assert error["client_message_id"] == "client-msg-1"
        ws.send_json({"type": "ping"})
        assert next_of(ws, "pong")["type"] == "pong"  # still connected


def test_too_long_messages_are_refused(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        send_message(ws, conv, "client-msg-0003", "x" * 4001)
        assert next_of(ws, "error")["code"] == "invalid_message"


@pytest.mark.parametrize(
    "endpoint,who,first,close_code,error",
    [
        ("customer", DANA, {"type": "message", "text": "hi"}, 4400, "invalid_message"),
        ("customer", DANA, {"type": "connect", "token": "garbage"}, 4401, "unauthorized"),
        ("customer", DANA, {"type": "connect"}, 4400, "invalid_message"),
        ("agent", DANA, None, 4403, "forbidden"),  # a customer on the agent endpoint
        ("customer", ALICE, None, 4403, "forbidden"),  # an agent on the customer endpoint
        ("customer", VIC, None, 4404, "conversation_not_found"),  # someone else's conversation
        ("customer", DANA, {"type": "connect", "conversation_id": "other"}, 4400, "conversation_mismatch"),
    ],
)
def test_bad_first_frames_are_explained_then_closed(client, endpoint, who, first, close_code, error):
    conv = conversation(client)
    with client.websocket_connect(url(endpoint, conv)) as ws:
        frame = first if first is not None else {"type": "connect"}
        if frame.get("type") == "connect" and "token" not in frame and first is None:
            frame = {**frame, "token": token(**who)}
        elif frame.get("type") == "connect" and "conversation_id" in frame:
            frame = {**frame, "token": token(**who)}
        ws.send_json(frame)
        explained = recv(ws)
        with pytest.raises(WebSocketDisconnect) as closed:
            recv(ws)
    assert explained["type"] == "error" and explained["code"] == error
    assert closed.value.code == close_code


def test_path_tenant_must_match_the_token(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv, tenant="globex")) as ws:
        ws.send_json({"type": "connect", "token": token(**DANA)})
        assert recv(ws)["code"] == "forbidden"
        with pytest.raises(WebSocketDisconnect) as closed:
            recv(ws)
    assert closed.value.code == 4403


# Many conversations at once


def test_many_conversations_run_independently(client):
    customers = [{"subject": f"cust-acme-{n}", "tenant": TENANT, "name": f"C{n}"} for n in range(4)]
    conversations = [conversation(client, who) for who in customers]
    sockets = [client.websocket_connect(url("customer", c)) for c in conversations]
    opened = [s.__enter__() for s in sockets]
    try:
        for ws, who in zip(opened, customers, strict=True):
            handshake(ws, who)
        for round_ in range(3):
            for n, (ws, conv) in enumerate(zip(opened, conversations, strict=True)):
                send_message(ws, conv, f"client-{n}-{round_:04d}", f"customer {n} message {round_}")
        for ws, conv in zip(opened, conversations, strict=True):
            delivered = [next_of(ws, "delivered") for _ in range(3)]
            assert [d["sequence_number"] for d in delivered] == [2, 3, 4]  # each conversation has its own sequence
            assert all(d["conversation_id"] == conv for d in delivered)
        replies = [virtual_reply(client, conv, f"answer for {n}", f"r-{n}", customer=f"cust-acme-{n}")
                   for n, conv in enumerate(conversations)]  # fmt: skip
        for n, ws in enumerate(opened):
            message = next_of(ws, "message")
            assert message["text"] == f"answer for {n}" and message["message_id"] == replies[n].message_id
    finally:
        for s in sockets:
            s.__exit__(None, None, None)


# Reconnecting


def test_reconnect_replays_only_what_was_missed(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        send_message(ws, conv, "client-msg-0004", "before the drop")
        delivered = next_of(ws, "delivered")
        ws.send_json({"type": "acknowledged", "tenant_id": TENANT, "conversation_id": conv,
                      "sequence_number": 2, "message_id": delivered["message_id"]})  # fmt: skip
        assert next_of(ws, "acknowledged")["status"] == "recorded"
    missed = [virtual_reply(client, conv, f"while away {n}", f"away-{n}") for n in (1, 2)]

    with client.websocket_connect(url("customer", conv)) as ws:
        accepted, frames = handshake(ws, kind="reconnect", last_seen_sequence=2)
    assert accepted["resume_after_sequence"] == 2
    replayed = [f for f in frames if f["type"] == "message"]
    assert [m["sequence_number"] for m in replayed] == [3, 4]
    assert [m["message_id"] for m in replayed] == [m.message_id for m in missed]
    assert all(m["replayed"] for m in replayed)
    assert frames[-1]["status"] == "synchronized" and frames[-1]["replayed_count"] == 2
    assert frames[-1]["through_sequence"] == 4


def test_plain_connect_resumes_from_the_last_acknowledgement(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        ws.send_json({"type": "acknowledged", "tenant_id": TENANT, "conversation_id": conv, "sequence_number": 1})
        next_of(ws, "acknowledged")
    virtual_reply(client, conv, "new", "new-1")
    with client.websocket_connect(url("customer", conv)) as ws:
        accepted, frames = handshake(ws)
    assert accepted["last_acknowledged_sequence"] == 1
    assert [f["sequence_number"] for f in frames if f["type"] == "message"] == [2]


def test_unconfirmed_message_is_resent_after_reconnect_without_duplicating(client):
    """The socket dropped before delivered arrived: the client resends with the same id."""
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        send_message(ws, conv, "client-msg-0005", "did this arrive?")
        first = next_of(ws, "delivered")
    with client.websocket_connect(url("customer", conv)) as ws:
        _, frames = handshake(ws, kind="reconnect", last_seen_sequence=1)
        send_message(ws, conv, "client-msg-0005", "did this arrive?")
        again = next_of(ws, "delivered")
    assert [f["sequence_number"] for f in frames if f["type"] == "message"] == [2]  # it is in the log
    assert again["duplicate"] is True and again["message_id"] == first["message_id"]


def test_reconnect_frame_mid_session_resynchronises(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        ws.send_json({"type": "reconnect", "tenant_id": TENANT, "conversation_id": conv, "last_seen_sequence": 0})
        frames = []
        while True:
            frames.append(recv(ws))
            if frames[-1]["type"] == "reconnect":
                break
    assert [f["sequence_number"] for f in frames if f["type"] == "message"] == [1]
    assert frames[-1]["status"] == "synchronized"


def test_server_shutdown_tells_clients_to_reconnect(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        client.portal.call(client.app.state.core.shutdown)
        notice = recv(ws)
        with pytest.raises(WebSocketDisconnect) as closed:
            recv(ws)
    assert notice["type"] == "reconnect" and notice["status"] == "required"
    assert notice["reason"] == "server_restarting" and closed.value.code == 1012


def test_existing_support_chat_endpoint_still_works(client):
    conv = conversation(client)
    with client.websocket_connect("/ws") as ws:
        ws.send_json({"type": "hello", "token": token(**DANA), "conversation_id": conv, "last_seen_seq": 0})
        assert recv(ws)["type"] == "welcome"


def test_frames_are_plain_json_objects(client):
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        ws.send_json({"type": "connect", "token": token(**DANA)})
        raw = ws.receive_text()
    assert isinstance(json.loads(raw), dict)
