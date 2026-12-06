"""Redis session state for live conversations (app/live_session.py)."""

import asyncio
import random
import time

import fakeredis.aioredis
import pytest
from app.live_protocol import LiveSession
from app.live_session import LiveSessionStore, LiveSessionTracker, LiveSessionUnavailable
from engagehub_common.events import EventEnvelope, EventType
from engagehub_common.testing import token
from engagehub_common.topics import SESSION_EVENTS
from redis.crc import key_slot
from redis.exceptions import ConnectionError as RedisConnectionError
from tests.test_live_protocol import ALICE, DANA, TENANT, client, conversation, handshake, next_of, url  # noqa: F401
from tests.test_reply_stream import wait_for

CONV = "conv-1"


@pytest.fixture
async def redis():
    instance = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield instance
    await instance.aclose()


@pytest.fixture
def store(redis):
    return LiveSessionStore(redis, ttl_seconds=600, closed_ttl_seconds=60, pending_max=3)


async def claim_customer(store, pod="pod-a", connection="c1", tenant=TENANT, conversation_id=CONV):
    return await store.claim(tenant, conversation_id, role="customer", pod=pod, connection_id=connection,
                             participant_id="cust-1")  # fmt: skip


async def deliver(store, generation, *sequences, tenant=TENANT):
    for seq in sequences:
        assert await store.record_delivered(tenant, CONV, generation, seq, f"m{seq}") == "ok"


# Session creation


async def test_customer_claim_creates_the_session(store):
    claim = await claim_customer(store)
    assert (claim.generation, claim.state, claim.existed) == (1, "active", False)
    state = await store.get(TENANT, CONV)
    assert (state.tenant_id, state.conversation_id, state.owner_pod, state.owner_generation) == (
        TENANT,
        CONV,
        "pod-a",
        1,
    )
    assert (state.customer_state, state.customer_id, state.agent_state) == ("connected", "cust-1", "disconnected")
    assert state.last_acknowledged_sequence == state.last_delivered_sequence == 0
    assert state.last_heartbeat == pytest.approx(time.time(), abs=5) and state.created_at


async def test_agent_connection_does_not_take_ownership(store):
    await claim_customer(store)
    claim = await store.claim(TENANT, CONV, role="agent", pod="pod-b", connection_id="a1", participant_id="agent-1")
    state = await store.get(TENANT, CONV)
    assert claim.generation == 1 and state.owner_pod == "pod-a"
    assert (state.agent_state, state.agent_id) == ("connected", "agent-1")


async def test_keys_share_one_cluster_slot_and_carry_a_ttl(store, redis):
    await claim_customer(store)
    await deliver(store, 1, 1)
    await store.buffer(TENANT, CONV, 2, {"message_id": "m2"})
    keys = store.keys(TENANT, CONV)
    assert len({key_slot(k.encode()) for k in keys}) == 1
    ttls = [await redis.ttl(k) for k in keys]
    assert all(0 < ttl <= 600 for ttl in ttls)


# Cursor updates and acknowledgements


async def test_delivery_and_acknowledgement_move_the_cursor(store):
    await claim_customer(store)
    await deliver(store, 1, 1, 2, 3, 4, 5)
    state = await store.get(TENANT, CONV)
    assert state.last_delivered_sequence == 5 and state.unacknowledged_message_ids == ["m1", "m2", "m3", "m4", "m5"]
    result = await store.acknowledge(TENANT, CONV, 1, 3, "m3")
    assert (result.status, result.last_acknowledged_sequence, result.unacknowledged) == ("ok", 3, 2)
    state = await store.get(TENANT, CONV)
    assert state.last_acknowledged_message_id == "m3" and state.unacknowledged_message_ids == ["m4", "m5"]


async def test_duplicate_and_older_acknowledgements_change_nothing(store):
    await claim_customer(store)
    await deliver(store, 1, 1, 2, 3)
    await store.acknowledge(TENANT, CONV, 1, 3)
    again = await store.acknowledge(TENANT, CONV, 1, 3)
    older = await store.acknowledge(TENANT, CONV, 1, 1)
    assert (again.status, older.status) == ("duplicate", "duplicate")
    assert again.last_acknowledged_sequence == older.last_acknowledged_sequence == 3


async def test_acknowledging_something_not_delivered_is_refused(store):
    await claim_customer(store)
    await deliver(store, 1, 1, 2)
    result = await store.acknowledge(TENANT, CONV, 1, 9)
    assert result.status == "beyond" and (await store.get(TENANT, CONV)).last_acknowledged_sequence == 0


async def test_a_superseded_generation_cannot_move_the_cursor(store):
    await claim_customer(store)
    await deliver(store, 1, 1, 2)
    await store.disconnect(TENANT, CONV, role="customer", connection_id="c1", clean=False, generation=1)
    await claim_customer(store, pod="pod-b", connection="c2")  # generation 2
    assert await store.record_delivered(TENANT, CONV, 1, 3, "m3") == "stale"
    assert (await store.acknowledge(TENANT, CONV, 1, 2)).status == "stale"
    assert (await store.acknowledge(TENANT, CONV, 2, 2)).status == "ok"


async def test_delivery_of_an_already_acknowledged_sequence_is_not_unacknowledged(store):
    await claim_customer(store)
    await deliver(store, 1, 1, 2)
    await store.acknowledge(TENANT, CONV, 1, 2)
    await deliver(store, 1, 2)  # a replay resends it
    assert (await store.get(TENANT, CONV)).unacknowledged_message_ids == []


# Concurrency


async def test_concurrent_acknowledgements_end_at_the_highest(store):
    await claim_customer(store)
    await deliver(store, 1, *range(1, 101))
    acks = list(range(1, 101))
    random.Random(3).shuffle(acks)
    results = await asyncio.gather(*(store.acknowledge(TENANT, CONV, 1, seq) for seq in acks))
    state = await store.get(TENANT, CONV)
    assert state.last_acknowledged_sequence == 100 and state.unacknowledged_message_ids == []
    assert {r.status for r in results} <= {"ok", "duplicate"}
    assert any(r.status == "ok" and r.last_acknowledged_sequence == 100 for r in results)


async def test_concurrent_deliveries_and_acks_keep_the_cursor_consistent(store):
    """The client acknowledges each message as soon as it is delivered, while delivery continues."""
    await claim_customer(store)
    delivered = {seq: asyncio.Event() for seq in range(1, 51)}

    async def deliver_all():
        for seq in range(1, 51):
            await store.record_delivered(TENANT, CONV, 1, seq, f"m{seq}")
            delivered[seq].set()

    async def ack_all():
        for seq in range(1, 51):
            await delivered[seq].wait()
            assert (await store.acknowledge(TENANT, CONV, 1, seq)).status == "ok"

    await asyncio.gather(deliver_all(), ack_all())
    state = await store.get(TENANT, CONV)
    assert state.last_delivered_sequence == state.last_acknowledged_sequence == 50
    assert state.unacknowledged_message_ids == []


async def test_concurrent_claims_from_one_pod_get_distinct_generations(store):
    """Reconnects landing on the same pod: each claim fences the one before it."""
    claims = await asyncio.gather(*(claim_customer(store, connection=f"c{n}") for n in range(10)))
    assert sorted(c.generation for c in claims) == list(range(1, 11))
    winner = max(claims, key=lambda c: c.generation)
    assert (await store.get(TENANT, CONV)).owner_generation == winner.generation


# Expiry, heartbeat, disconnect, close, handover


async def test_an_expired_session_is_gone_and_starts_fresh(redis):
    store = LiveSessionStore(redis, ttl_seconds=1)
    await claim_customer(store)
    await asyncio.sleep(1.3)
    assert await store.get(TENANT, CONV) is None
    assert (await store.acknowledge(TENANT, CONV, 1, 1)).status == "missing"
    claim = await claim_customer(store)
    assert claim.existed is False and claim.generation == 1


async def test_heartbeat_refreshes_and_rejects_other_connections(store, redis):
    await claim_customer(store)
    await redis.expire(store.keys(TENANT, CONV)[0], 5)
    assert await store.heartbeat(TENANT, CONV, role="customer", connection_id="c1", generation=1) == "active"
    assert await redis.ttl(store.keys(TENANT, CONV)[0]) > 5
    assert await store.heartbeat(TENANT, CONV, role="customer", connection_id="old") == "stale"
    assert await store.heartbeat(TENANT, "nope", role="customer", connection_id="c1") == "missing"


async def test_unexpected_drop_means_reconnecting_and_clean_close_does_not(store):
    await claim_customer(store)
    assert (
        await store.disconnect(TENANT, CONV, role="customer", connection_id="c1", clean=True, generation=1) == "active"
    )
    await claim_customer(store, connection="c2")
    assert (
        await store.disconnect(TENANT, CONV, role="customer", connection_id="c2", clean=False, generation=2)
        == "reconnecting"
    )
    state = await store.get(TENANT, CONV)
    assert (state.customer_state, state.state) == ("disconnected", "reconnecting")


async def test_disconnect_from_a_superseded_connection_is_ignored(store):
    await claim_customer(store, connection="c1")
    await claim_customer(store, connection="c2")
    assert await store.disconnect(TENANT, CONV, role="customer", connection_id="c1", clean=False) == "stale"
    assert (await store.get(TENANT, CONV)).customer_state == "connected"


async def test_reconnect_to_another_pod_hands_over_then_completes(store):
    await claim_customer(store, pod="pod-a")
    await store.disconnect(TENANT, CONV, role="customer", connection_id="c1", clean=False, generation=1)
    claim = await claim_customer(store, pod="pod-b", connection="c2")
    assert claim.handover and claim.previous_owner_pod == "pod-a" and claim.previous_state == "reconnecting"
    assert claim.reason == "released"
    assert await store.activate(TENANT, CONV, 1) == "stale"
    assert await store.activate(TENANT, CONV, claim.generation) == "handover_completed"


async def test_reconnect_to_the_same_pod_goes_from_reconnecting_to_active(store):
    await claim_customer(store)
    await store.disconnect(TENANT, CONV, role="customer", connection_id="c1", clean=False, generation=1)
    claim = await claim_customer(store, connection="c2")
    assert claim.state == "reconnecting"
    assert await store.activate(TENANT, CONV, claim.generation) == "active"


async def test_closed_session_stays_closed_and_expires_sooner(store, redis):
    await claim_customer(store)
    assert await store.close(TENANT, CONV)
    assert (await claim_customer(store, connection="c2")).state == "closed"
    assert await redis.ttl(store.keys(TENANT, CONV)[0]) <= 600


# Pending buffer


async def test_pending_buffer_keeps_order_caps_size_and_drains(store):
    await claim_customer(store)
    for seq in (4, 5, 6, 7, 8):
        await store.buffer(TENANT, CONV, seq, {"message_id": f"m{seq}"})
    assert (await store.get(TENANT, CONV)).pending_count == 3  # pending_max keeps the newest
    drained = await store.drain(TENANT, CONV)
    assert [seq for seq, _ in drained] == [6, 7, 8] and drained[0][1] == {"message_id": "m6"}
    assert await store.drain(TENANT, CONV) == []


async def test_acknowledgement_clears_buffered_frames_it_covers(store):
    await claim_customer(store)
    await deliver(store, 1, 1, 2, 3)
    for seq in (2, 3):
        await store.buffer(TENANT, CONV, seq, {"message_id": f"m{seq}"})
    await store.acknowledge(TENANT, CONV, 1, 2)
    assert [seq for seq, _ in await store.drain(TENANT, CONV)] == [3]


async def test_buffering_needs_a_session_and_skips_acknowledged_frames(store):
    assert await store.buffer(TENANT, CONV, 1, {}) == -1
    await claim_customer(store)
    await deliver(store, 1, 1)
    await store.acknowledge(TENANT, CONV, 1, 1)
    assert await store.buffer(TENANT, CONV, 1, {}) == -2


async def test_a_failed_send_is_buffered_not_lost(store):
    await claim_customer(store)
    tracker = LiveSessionTracker(store, TENANT, CONV, role="customer", pod="pod-a", connection_id="c1",
                                 participant_id="cust-1")  # fmt: skip
    tracker.generation = 1

    async def broken_socket(frame):
        raise ConnectionResetError("socket gone")

    async def close(**_):
        pass

    from engagehub_common.auth import Principal

    session = LiveSession(Principal("cust-1", TENANT, "customer"), TENANT, CONV, broken_socket, close)
    session.tracker = tracker
    frame = {"type": "message", "message_id": "m7", "sequence_number": 7, "text": "hi", "sender": {},
             "timestamp": "2026-12-05T00:00:00+00:00"}  # fmt: skip
    with pytest.raises(ConnectionResetError):
        await session.from_core(frame)
    drained = await store.drain(TENANT, CONV)
    assert drained[0][0] == 7 and drained[0][1]["message_id"] == "m7"


# Tenant isolation


async def test_tenants_never_see_each_other(store, redis):
    await claim_customer(store, tenant="acme")
    await claim_customer(store, tenant="globex", pod="pod-g")
    await deliver(store, 1, 1, tenant="acme")
    assert set(store.keys("acme", CONV)).isdisjoint(store.keys("globex", CONV))
    globex = await store.get("globex", CONV)
    assert globex.owner_pod == "pod-g" and globex.last_delivered_sequence == 0
    assert await store.get("initech", CONV) is None
    assert (await store.acknowledge("initech", CONV, 1, 1)).status == "missing"


# Redis unavailable


class DownRedis:
    def __getattr__(self, name):
        async def fail(*args, **kwargs):
            raise RedisConnectionError("redis is down")

        return fail


async def test_every_store_operation_reports_redis_unavailable():
    store = LiveSessionStore(DownRedis())
    calls = [
        claim_customer(store),
        store.activate(TENANT, CONV, 1),
        store.complete(TENANT, CONV, 1),
        store.fail(TENANT, CONV, 1, "boom"),
        store.verify(TENANT, CONV, 1),
        store.record_delivered(TENANT, CONV, 1, 1, "m1"),
        store.acknowledge(TENANT, CONV, 1, 1),
        store.buffer(TENANT, CONV, 1, {}),
        store.drain(TENANT, CONV),
        store.heartbeat(TENANT, CONV, role="customer", connection_id="c"),
        store.disconnect(TENANT, CONV, role="customer", connection_id="c", clean=True),
        store.close(TENANT, CONV),
        store.get(TENANT, CONV),
    ]
    for call in calls:
        with pytest.raises(LiveSessionUnavailable):
            await call


async def test_tracker_degrades_instead_of_failing():
    tracker = LiveSessionTracker(LiveSessionStore(DownRedis()), TENANT, CONV, role="customer", pod="p",
                                 connection_id="c", participant_id="cust-1")  # fmt: skip
    assert await tracker.claim() is None
    await tracker.delivered(1, "m1")
    assert await tracker.acknowledge(1, "m1") is None
    await tracker.heartbeat(force=True)
    await tracker.disconnect(clean=False)
    assert await tracker.verify() is True  # ChatCore's epoch still fences when Redis is down
    assert tracker.available is False


# Through the live-chat endpoints


def live_state(client, conv):  # noqa: F811
    return client.portal.call(client.app.state.live_sessions.get, TENANT, conv)


def test_connecting_creates_and_maintains_the_session(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        state = live_state(client, conv)
        assert (state.owner_pod, state.owner_generation, state.state) == ("pod-1", 1, "active")
        assert state.customer_state == "connected" and state.last_delivered_sequence == 1  # the greeting
        assert len(state.unacknowledged_message_ids) == 1
        ws.send_json({"type": "acknowledged", "tenant_id": TENANT, "conversation_id": conv, "sequence_number": 1})
        next_of(ws, "acknowledged")
        state = live_state(client, conv)
        assert state.last_acknowledged_sequence == 1 and state.unacknowledged_message_ids == []
    wait_for(lambda: live_state(client, conv).customer_state == "disconnected")


def test_agent_connection_is_recorded(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("agent", conv)) as ws:
        handshake(ws, ALICE)
        state = live_state(client, conv)
    assert (state.agent_state, state.agent_id) == ("connected", "agent-acme-alice") and state.owner_generation == 0


def test_reconnect_after_a_drop_restores_and_reactivates(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        ws.close(code=1006)
    wait_for(lambda: live_state(client, conv).state == "reconnecting")
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws, kind="reconnect", last_seen_sequence=1)
        state = live_state(client, conv)
    assert (state.state, state.owner_generation, state.customer_state) == ("active", 2, "connected")


def test_session_owned_by_another_pod_is_handed_over(client):  # noqa: F811
    conv = conversation(client)
    store = client.app.state.live_sessions
    client.portal.call(lambda: store.claim(TENANT, conv, role="customer", pod="pod-0", connection_id="old",
                                           participant_id="cust-acme-dana"))  # fmt: skip
    # pod-0 lets go (its customer disconnected), so pod-1 may take over.
    client.portal.call(lambda: store.disconnect(TENANT, conv, role="customer", connection_id="old", clean=False,
                                                generation=1))  # fmt: skip
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        state = live_state(client, conv)
    assert (state.owner_pod, state.previous_owner_pod, state.state) == ("pod-1", "pod-0", "handover_completed")


def test_resolved_conversation_closes_the_session(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        resolved = EventEnvelope(
            event_type=EventType.CONVERSATION_RESOLVED,
            conversation_id=conv,
            tenant_id=TENANT,
            customer_id="cust-acme-dana",
            producer_service="human-agent-service",
            payload={},
        )
        client.kafka.append(SESSION_EVENTS, conv.encode(), resolved.to_bytes())
        wait_for(lambda: live_state(client, conv).state == "closed")


def test_chat_keeps_working_when_session_state_redis_is_down(client):  # noqa: F811
    conv = conversation(client)
    client.app.state.live_sessions.redis = DownRedis()
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        ws.send_json({"type": "message", "tenant_id": TENANT, "conversation_id": conv,
                      "client_message_id": "client-msg-0009", "text": "still works"})  # fmt: skip
        assert next_of(ws, "delivered")["sequence_number"] == 2
        ws.send_json({"type": "acknowledged", "tenant_id": TENANT, "conversation_id": conv, "sequence_number": 1})
        assert next_of(ws, "acknowledged")["status"] == "recorded"


def test_tokens_from_another_tenant_cannot_open_the_session(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv, tenant="globex")) as ws:
        ws.send_json({"type": "connect", "token": token(**DANA)})
        assert next_of(ws, "error")["code"] == "forbidden"
    assert live_state(client, conv) is None
