"""Session ownership handover and fencing (app/live_session.py, docs/session-handover.md).

One pod owns a live conversation at a time, holding a short lease. Another pod may claim
it only after the lease expires or is released, and every write carries the owner
generation, so an old owner is rejected once a newer generation exists.
"""

import asyncio
import os
import time

import fakeredis.aioredis
import pytest
from app.handover_log import HandoverLog
from app.live_session import LiveSessionStore, LiveSessionTracker
from app.replies.models import ReplyBase
from engagehub_common.db import Database, ensure_database
from engagehub_common.testing import token
from engagehub_common.topics import CHAT_MESSAGES
from starlette.websockets import WebSocketDisconnect
from tests.test_live_protocol import DANA, TENANT, client, conversation, handshake, next_of, send_message, url  # noqa: F401
from tests.test_reply_stream import recv

CONV = "conv-h"
POSTGRES = os.environ.get("TEST_POSTGRES_URL")
LEASE = 15.0


class Clock:
    """Time that only moves when a test says so."""

    def __init__(self, start: float = 1_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
async def redis():
    instance = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield instance
    await instance.aclose()


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def store(redis, clock):
    return LiveSessionStore(redis, ttl_seconds=600, lease_seconds=LEASE, clock=clock)


async def claim(store, pod, connection=None):
    return await store.claim(TENANT, CONV, role="customer", pod=pod, connection_id=connection or f"{pod}-conn",
                             participant_id="cust-1")  # fmt: skip


async def deliver(store, generation, *sequences):
    return [await store.record_delivered(TENANT, CONV, generation, seq, f"m{seq}") for seq in sequences]


# Normal ownership claim


async def test_first_claim_takes_ownership_with_a_lease(store, clock):
    result = await claim(store, "pod-a")
    assert (result.status, result.generation, result.state, result.handover) == ("claimed", 1, "active", False)
    state = await store.get(TENANT, CONV)
    assert (state.owner_pod, state.owner_generation, state.state) == ("pod-a", 1, "active")
    assert state.owner_lease_expires_at == clock.now + LEASE
    assert state.handover == {}


async def test_the_owner_may_claim_again_and_fences_its_earlier_connection(store):
    await claim(store, "pod-a", "c1")
    again = await claim(store, "pod-a", "c2")  # the customer reconnected to the same pod
    assert again.claimed and again.generation == 2 and not again.handover
    assert await store.verify(TENANT, CONV, 1) == "stale"
    assert await store.verify(TENANT, CONV, 2) == "ok"


# Lease renewal


async def test_heartbeat_renews_the_lease(store, clock):
    await claim(store, "pod-a")
    clock.advance(10)
    assert await store.heartbeat(TENANT, CONV, role="customer", connection_id="pod-a-conn", generation=1) == "active"
    assert (await store.get(TENANT, CONV)).owner_lease_expires_at == clock.now + LEASE
    clock.advance(10)  # 20 s after the claim: past the first lease, inside the renewed one
    busy = await claim(store, "pod-b")
    assert busy.status == "busy" and busy.retry_after_ms == 5000


async def test_an_old_generation_cannot_renew_the_lease(store, clock):
    await claim(store, "pod-a", "c1")
    await claim(store, "pod-a", "c1")  # generation 2 on the same connection id
    expires = (await store.get(TENANT, CONV)).owner_lease_expires_at
    clock.advance(5)
    assert await store.heartbeat(TENANT, CONV, role="customer", connection_id="c1", generation=1) == "stale"
    assert (await store.get(TENANT, CONV)).owner_lease_expires_at == expires


# Lease expiration


async def test_a_live_lease_refuses_other_pods(store):
    await claim(store, "pod-a")
    busy = await claim(store, "pod-b")
    assert (busy.status, busy.claimed, busy.previous_owner_pod, busy.generation) == ("busy", False, "pod-a", 1)
    assert busy.retry_after_ms == LEASE * 1000
    state = await store.get(TENANT, CONV)
    assert (state.owner_pod, state.owner_generation, state.state) == ("pod-a", 1, "active")


async def test_an_expired_lease_lets_another_pod_claim(store, clock):
    await claim(store, "pod-a")
    clock.advance(LEASE + 0.1)  # pod-a crashed: no heartbeat, no release
    taken = await claim(store, "pod-b")
    assert taken.claimed and taken.generation == 2 and taken.handover and taken.reason == "lease_expired"
    state = await store.get(TENANT, CONV)
    assert (state.owner_pod, state.previous_owner_pod, state.state) == ("pod-b", "pod-a", "handover_started")
    assert state.handover["from_pod"] == "pod-a" and state.handover["to_pod"] == "pod-b"
    assert (state.handover["from_generation"], state.handover["to_generation"]) == ("1", "2")
    assert state.handover["started_at"]


async def test_an_explicit_release_allows_an_immediate_claim(store):
    await claim(store, "pod-a")
    await store.disconnect(TENANT, CONV, role="customer", connection_id="pod-a-conn", clean=False, generation=1)
    taken = await claim(store, "pod-b")
    assert taken.claimed and taken.reason == "released" and taken.previous_state == "reconnecting"


# Successful handover


async def test_successful_handover_completes_and_keeps_the_committed_cursor(store, clock):
    await claim(store, "pod-a")
    await deliver(store, 1, 1, 2, 3, 4)
    await store.acknowledge(TENANT, CONV, 1, 2, "m2")
    await store.buffer(TENANT, CONV, 4, {"message_id": "m4", "sequence_number": 4})
    clock.advance(LEASE + 1)

    taken = await claim(store, "pod-b")
    state = await store.get(TENANT, CONV)
    # Everything pod-a committed is still there for pod-b's replay.
    assert (state.last_acknowledged_sequence, state.last_delivered_sequence) == (2, 4)
    assert state.unacknowledged_message_ids == ["m3", "m4"] and state.pending_count == 1
    assert [seq for seq, _ in await store.drain(TENANT, CONV)] == [4]

    assert await store.complete(TENANT, CONV, taken.generation) == "handover_completed"
    state = await store.get(TENANT, CONV)
    assert state.state == "handover_completed" and state.handover["completed_at"]
    assert await deliver(store, 2, 5) == ["ok"]
    assert (await store.acknowledge(TENANT, CONV, 2, 5, "m5")).status == "ok"
    # The next reconnect to the new owner is an ordinary one.
    assert (await claim(store, "pod-b", "c3")).state == "active"


async def test_a_failed_recovery_releases_the_lease_for_a_retry(store, clock):
    await claim(store, "pod-a")
    clock.advance(LEASE + 1)
    taken = await claim(store, "pod-b")
    assert await store.fail(TENANT, CONV, taken.generation, "replay failed") == "recovery_failed"
    state = await store.get(TENANT, CONV)
    assert (state.state, state.owner_lease_expires_at, state.handover["error"]) == (
        "recovery_failed",
        0,
        "replay failed",
    )
    retry = await claim(store, "pod-c")  # no need to wait for a lease
    assert retry.claimed and retry.reason == "recovery_retry" and retry.generation == 3
    assert await store.complete(TENANT, CONV, retry.generation) == "handover_completed"
    assert "error" not in (await store.get(TENANT, CONV)).handover


# Stale owner rejection


async def test_every_write_from_a_fenced_owner_is_rejected(store, clock):
    await claim(store, "pod-a")
    await deliver(store, 1, 1, 2)
    clock.advance(LEASE + 1)
    await claim(store, "pod-b")
    before = await store.get(TENANT, CONV)

    assert await store.verify(TENANT, CONV, 1) == "stale"
    assert await deliver(store, 1, 3) == ["stale"]
    assert (await store.acknowledge(TENANT, CONV, 1, 2)).status == "stale"
    assert await store.complete(TENANT, CONV, 1) == "stale"
    assert await store.fail(TENANT, CONV, 1, "late") == "stale"
    assert await store.heartbeat(TENANT, CONV, role="customer", connection_id="pod-a-conn", generation=1) == "stale"
    assert (
        await store.disconnect(TENANT, CONV, role="customer", connection_id="pod-a-conn", clean=False, generation=1)
        == "stale"
    )
    assert await store.get(TENANT, CONV) == before


async def test_a_fenced_tracker_stops_writing(store, clock):
    old = LiveSessionTracker(store, TENANT, CONV, role="customer", pod="pod-a", connection_id="c1",
                             participant_id="cust-1")  # fmt: skip
    await old.claim()
    assert await old.verify()
    clock.advance(LEASE + 1)
    await claim(store, "pod-b")
    assert await old.verify() is False and old.superseded and not old.owns_cursor
    await old.delivered(9, "m9")  # ignored without touching Redis
    await old.disconnect(clean=False)
    state = await store.get(TENANT, CONV)
    assert (state.owner_pod, state.last_delivered_sequence, state.state) == ("pod-b", 0, "handover_started")


# Concurrent claim attempts (split brain)


async def test_concurrent_claims_from_many_pods_have_exactly_one_winner(store, clock):
    results = await asyncio.gather(*(claim(store, f"pod-{n}") for n in range(20)))
    winners = [r for r in results if r.claimed]
    assert len(winners) == 1
    assert all(r.status == "busy" and r.generation == 1 for r in results if not r.claimed)
    owner = (await store.get(TENANT, CONV)).owner_pod
    assert all(r.previous_owner_pod == owner for r in results if not r.claimed)

    clock.advance(LEASE + 1)  # the winner dies; the race starts again
    results = await asyncio.gather(*(claim(store, f"pod-{n}") for n in range(20, 40)))
    winners = [r for r in results if r.claimed]
    assert len(winners) == 1 and winners[0].generation == 2 and winners[0].handover


# Network delay between the old and the new owner


async def test_delayed_writes_from_a_partitioned_owner_cannot_split_the_brain(store, clock):
    """pod-a is cut off long enough for its lease to expire; pod-b takes over. When pod-a's
    delayed requests finally reach Redis they change nothing, including the lease."""
    await claim(store, "pod-a")
    await deliver(store, 1, 1, 2, 3)
    await store.acknowledge(TENANT, CONV, 1, 2)
    clock.advance(LEASE + 5)  # partition

    taken = await claim(store, "pod-b")
    await store.complete(TENANT, CONV, taken.generation)
    await deliver(store, 2, 4)
    lease_b = (await store.get(TENANT, CONV)).owner_lease_expires_at

    # pod-a's queued requests arrive now, in any order.
    delayed = await asyncio.gather(
        store.heartbeat(TENANT, CONV, role="customer", connection_id="pod-a-conn", generation=1),
        store.record_delivered(TENANT, CONV, 1, 5, "m5"),
        store.acknowledge(TENANT, CONV, 1, 3),
        store.disconnect(TENANT, CONV, role="customer", connection_id="pod-a-conn", clean=True, generation=1),
    )
    assert delayed[0] == delayed[1] == delayed[3] == "stale" and delayed[2].status == "stale"
    state = await store.get(TENANT, CONV)
    assert (state.owner_pod, state.owner_generation, state.owner_lease_expires_at) == ("pod-b", 2, lease_b)
    assert (state.last_acknowledged_sequence, state.last_delivered_sequence) == (2, 4)
    # pod-a cannot take the conversation back while pod-b's lease is live.
    assert (await claim(store, "pod-a")).status == "busy"


# PostgreSQL handover log


BACKENDS = ["sqlite", pytest.param("postgres", marks=pytest.mark.skipif(not POSTGRES, reason="TEST_POSTGRES_URL"))]


@pytest.fixture(params=BACKENDS)
async def db(request):
    if request.param == "sqlite":
        database = Database("sqlite+aiosqlite:///:memory:")
    else:
        await ensure_database(POSTGRES)
        database = Database(POSTGRES)
        async with database.engine.begin() as conn:
            await conn.run_sync(ReplyBase.metadata.drop_all)
            # The schema is rebuilt by the migrations, which skip versions already recorded.
            await conn.exec_driver_sql("DROP TABLE IF EXISTS schema_migrations")
    await database.create_schema(ReplyBase)
    yield database
    await database.dispose()


async def test_handover_log_records_start_completion_and_failure(db):
    handovers = HandoverLog(db)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    clock = Clock()
    store = LiveSessionStore(redis, lease_seconds=LEASE, clock=clock)
    await claim(store, "pod-a")
    clock.advance(LEASE + 1)
    first = await claim(store, "pod-b")
    await handovers.started(TENANT, CONV, "pod-b", first)
    await handovers.started(TENANT, CONV, "pod-b", first)  # recorded once per generation
    await store.fail(TENANT, CONV, first.generation, "replay failed")
    await handovers.failed(CONV, first.generation, "replay failed")
    second = await claim(store, "pod-c")
    await handovers.started(TENANT, CONV, "pod-c", second)
    await handovers.completed(CONV, second.generation, replayed_count=7)

    rows = await handovers.history(CONV)
    assert [(r.from_pod, r.to_pod, r.from_generation, r.to_generation, r.reason, r.state) for r in rows] == [
        ("pod-a", "pod-b", 1, 2, "lease_expired", "recovery_failed"),
        ("pod-b", "pod-c", 2, 3, "recovery_retry", "handover_completed"),
    ]
    assert rows[0].error == "replay failed" and rows[1].replayed_count == 7 and rows[1].completed_at
    await redis.aclose()


# Through the live-chat endpoint


def live_state(client, conv):  # noqa: F811
    return client.portal.call(client.app.state.live_sessions.get, TENANT, conv)


def expire_leases(client, seconds=60.0):  # noqa: F811
    """Move the Redis lease clock forward, as if the owner stopped renewing."""
    client.app.state.live_sessions.clock = lambda: time.time() + seconds


def chat_texts(client, conv):  # noqa: F811
    return [e.payload["text"] for e in client.kafka.events(CHAT_MESSAGES) if e.conversation_id == conv]


def test_a_conversation_owned_by_a_live_pod_is_refused_with_a_retryable_error(client):  # noqa: F811
    conv = conversation(client)
    store = client.app.state.live_sessions
    client.portal.call(lambda: store.claim(TENANT, conv, role="customer", pod="pod-0", connection_id="c0",
                                           participant_id="cust-acme-dana"))  # fmt: skip
    with client.websocket_connect(url("customer", conv)) as ws:
        ws.send_json({"type": "connect", "token": token(**DANA)})
        error = next_of(ws, "error")
        assert (error["code"], error["retryable"], error["owner_pod"]) == ("ownership_busy", True, "pod-0")
        assert 0 < error["retry_after_ms"] <= 15000
        with pytest.raises(WebSocketDisconnect) as closed:
            recv(ws)
        assert closed.value.code == 1013
    state = live_state(client, conv)
    assert (state.owner_pod, state.owner_generation) == ("pod-0", 1)


def test_a_stale_owner_cannot_commit_a_message(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        # pod-1 stops renewing (for example a long GC pause) and pod-2 takes over.
        expire_leases(client)
        store = client.app.state.live_sessions
        taken = client.portal.call(lambda: store.claim(TENANT, conv, role="customer", pod="pod-2", connection_id="c2",
                                                       participant_id="cust-acme-dana"))  # fmt: skip
        assert taken.claimed and taken.handover

        send_message(ws, conv, "client-msg-late", "written by the old owner")
        error = next_of(ws, "error")
        assert (error["code"], error["retryable"], error["client_message_id"]) == (
            "stale_owner",
            True,
            "client-msg-late",
        )
        with pytest.raises(WebSocketDisconnect) as closed:
            recv(ws)
        assert closed.value.code == 4409
    assert "written by the old owner" not in chat_texts(client, conv)
    assert client.portal.call(client.store.get, TENANT, conv).seq == 1  # only the greeting
    assert live_state(client, conv).owner_pod == "pod-2"


def test_handover_to_a_new_pod_replays_without_duplicate_commits(client):  # noqa: F811
    """pod-1 commits a message, then stops renewing its lease. The customer reconnects and the
    request reaches pod-2 (this app, renamed). pod-2 claims with generation 2, replays the
    committed message once, and the client's retry of it is recognised as a duplicate."""
    conv = conversation(client)
    core = client.app.state.core
    with client.websocket_connect(url("customer", conv)) as old:
        handshake(old)
        send_message(old, conv, "client-msg-0001", "before the handover")
        assert next_of(old, "delivered")["sequence_number"] == 2

        expire_leases(client)
        core.pod = "pod-2"
        with client.websocket_connect(url("customer", conv)) as new:
            accepted, frames = handshake(new, kind="reconnect", last_seen_sequence=1)
            assert accepted["pod"] == "pod-2"
            assert [f["sequence_number"] for f in frames if f["type"] == "message"] == [2]
            state = live_state(client, conv)
            assert (state.owner_pod, state.owner_generation, state.state) == ("pod-2", 2, "handover_completed")
            assert (state.handover["from_pod"], state.handover["reason"]) == ("pod-1", "lease_expired")

            send_message(new, conv, "client-msg-0001", "before the handover")  # the client's retry
            retry = next_of(new, "delivered")
            assert retry["duplicate"] is True and retry["sequence_number"] == 2
            send_message(new, conv, "client-msg-0002", "after the handover")
            assert next_of(new, "delivered")["sequence_number"] == 3

            # The old socket is fenced: ChatCore's takeover closes it (and the owner
            # generation would reject its writes, see test_a_stale_owner_cannot_commit_a_message).
            errors = []
            with pytest.raises(WebSocketDisconnect) as closed:
                while True:
                    frame = recv(old)
                    if frame["type"] == "error":
                        errors.append(frame["code"])
            assert closed.value.code == 4409 and errors[-1] in ("superseded", "stale_owner")

    assert chat_texts(client, conv).count("before the handover") == 1
    assert client.portal.call(client.store.get, TENANT, conv).seq == 3
    rows = client.portal.call(client.app.state.handover_log.history, conv)
    assert [(r.from_pod, r.to_pod, r.from_generation, r.to_generation, r.state, r.replayed_count) for r in rows] == [
        ("pod-1", "pod-2", 1, 2, "handover_completed", 1)
    ]
