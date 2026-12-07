"""Kafka replay and idempotent recovery for live chat (app/conversation_events.py, app/live_snapshots.py).

chat.conversation-events -> ConversationEventConsumer (group chat-conversation-events, manual
commit, Redis dedupe, retries, dead-letter topic) -> chat_conversation_events -> replay.
"""

import json
import os
from datetime import UTC, datetime, timedelta

import fakeredis.aioredis
import pytest
from app.conversation_events import (
    CONSUMER_GROUP,
    ConversationEventConsumer,
    ConversationEventStore,
    KafkaReplay,
    contiguous,
)
from app.live_session import LiveSessionStore
from app.live_snapshots import LiveSessionSnapshot, LiveSnapshotTable
from app.replies.consumer import TRANSIENT_ERRORS
from app.replies.models import ReplyBase
from engagehub_common.conversation_events import ConversationEvent
from engagehub_common.db import Database, ensure_database
from engagehub_common.events import EventEnvelope, EventType, sender
from engagehub_common.messaging.bus import PublishError
from engagehub_common.messaging.consumer import ConsumerRunner, RedisDedupe
from engagehub_common.messaging.memory import InMemoryKafka
from engagehub_common.session.log import ConversationLog
from engagehub_common.session.store import SessionState, SessionStore
from engagehub_common.topics import (
    CHAT_MESSAGES,
    CONVERSATION_EVENTS,
    CONVERSATION_EVENTS_DLQ,
    LIVE_SESSION_STATE,
    TOPIC_SPECS,
)
from sqlalchemy.exc import OperationalError
from tests.test_live_protocol import TENANT, client, conversation, handshake, next_of, send_message, url  # noqa: F401
from tests.test_reply_stream import wait_for

CONV = "conv-k"
T0 = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)


def make_event(seq, *, message_id=None, event_id=None, conv=CONV, tenant=TENANT, text=None):
    return ConversationEvent(
        event_id=event_id or f"evt-{conv}-{seq}",
        event_type=EventType.CUSTOMER_MESSAGE,
        tenant_id=tenant,
        conversation_id=conv,
        customer_id="cust-1",
        message_id=message_id or f"msg-{conv}-{seq}",
        client_message_id=f"client-{seq:04d}",
        sequence_number=seq,
        producer_id="pod-1",
        producer_service="chat-service",
        correlation_id=f"corr-{seq}",
        timestamp=T0 + timedelta(seconds=seq),
        payload={"text": text or f"message {seq}", "sender": sender("customer", "cust-1", "Dana"),
                 "client_message_id": f"client-{seq:04d}"},
    )  # fmt: skip


def publish(kafka, *events):
    for event in events:
        kafka.append(CONVERSATION_EVENTS, event.key, event.to_bytes())


POSTGRES = os.environ.get("TEST_POSTGRES_URL")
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


@pytest.fixture
def event_store(db):
    return ConversationEventStore(db)


@pytest.fixture
async def redis():
    instance = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield instance
    await instance.aclose()


class Flaky:
    """Wraps the consumer handler: fails the first ``failures`` calls with ``error``."""

    def __init__(self, handler, failures, error):
        self.handler, self.failures, self.error, self.calls = handler, failures, error, 0

    async def __call__(self, event, record):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.error
        await self.handler(event, record)


async def make_runner(kafka, handler, redis=None, *, max_attempts=3):
    runner = ConsumerRunner(
        kafka.consumer([CONVERSATION_EVENTS], CONSUMER_GROUP),
        handler,
        group=CONSUMER_GROUP,
        producer=kafka.producer(),
        dedupe=RedisDedupe(redis, CONSUMER_GROUP) if redis is not None else None,
        max_attempts=max_attempts,
        retry_base_seconds=0.001,
        parser=ConversationEvent.parse,
        dead_letter_topic=CONVERSATION_EVENTS_DLQ,
        transient_errors=TRANSIENT_ERRORS,
    )
    await runner.consumer.start()
    runner.started = True
    return runner


async def drain(runner):
    while await runner.process_once(timeout_ms=0):
        pass


def committed(kafka):
    return sum(offset for (group, _), offset in kafka.committed.items() if group == CONSUMER_GROUP)


async def sequences(event_store, after=0, conv=CONV):
    return [e.sequence_number for e in await event_store.after(TENANT, conv, after)]


def dead_letters(kafka):
    return [json.loads(r.value) for r in kafka.records(CONVERSATION_EVENTS_DLQ)]


# Event publication


async def test_an_accepted_message_is_published_with_the_full_contract(redis):
    kafka = InMemoryKafka()
    store = SessionStore(redis)
    await store.restore(SessionState(conversation_id=CONV, session_id="s", tenant_id=TENANT, customer_id="cust-1"))
    log = ConversationLog(store, kafka.producer(), "chat-service", producer_id="pod-7")
    result = await log.append(
        tenant_id=TENANT, conversation_id=CONV, customer_id="cust-1", event_type=EventType.CUSTOMER_MESSAGE,
        payload={"text": "hi", "sender": sender("customer", "cust-1", "Dana"), "client_message_id": "client-0001"},
        idempotency_key="client:cust-1:client-0001",
    )  # fmt: skip

    [record] = kafka.records(CONVERSATION_EVENTS)
    event = ConversationEvent.parse(record.value)
    assert record.key == f"{TENANT}:{CONV}".encode()
    assert (event.tenant_id, event.conversation_id, event.sequence_number) == (TENANT, CONV, 1)
    assert (event.event_id, event.message_id) == (result.event.event_id, result.event.message_id)
    assert (event.client_message_id, event.producer_id, event.event_type) == (
        "client-0001",
        "pod-7",
        EventType.CUSTOMER_MESSAGE,
    )
    assert event.timestamp == result.event.timestamp and event.idempotency_key == f"{TENANT}:{CONV}:1"
    # Same logical event as on chat.messages.
    assert EventEnvelope.from_bytes(kafka.records(CHAT_MESSAGES)[0].value).event_id == event.event_id
    assert event.to_envelope() == result.event


async def test_a_failed_publish_is_retried_with_the_same_identity(redis):
    kafka = InMemoryKafka()
    store = SessionStore(redis)
    await store.restore(SessionState(conversation_id=CONV, session_id="s", tenant_id=TENANT, customer_id="cust-1"))
    log = ConversationLog(store, kafka.producer(), "chat-service", producer_id="pod-7")
    append = dict(tenant_id=TENANT, conversation_id=CONV, customer_id="cust-1", event_type=EventType.CUSTOMER_MESSAGE,
                  payload={"text": "hi", "client_message_id": "client-0001"}, idempotency_key="k-1")  # fmt: skip

    original_publish_raw = kafka.producer().publish_raw

    class FailConversationTopicOnce:
        failed = False

        async def publish(self, topic, event):
            return await kafka.producer().publish(topic, event)

        async def publish_raw(self, topic, key, value, headers=()):
            if topic == CONVERSATION_EVENTS and not self.failed:
                self.failed = True
                raise PublishError("down")
            return await original_publish_raw(topic, key, value, headers)

    log.producer = FailConversationTopicOnce()
    with pytest.raises(PublishError, match="down"):
        await log.append(**append)  # the caller is not acknowledged
    retry = await log.append(**append)  # the client retries with the same key
    events = [ConversationEvent.parse(r.value) for r in kafka.records(CONVERSATION_EVENTS)]
    assert [(e.event_id, e.sequence_number) for e in events] == [(retry.event.event_id, 1)]


def test_topics_are_provisioned_with_the_right_policies():
    specs = {spec.name: spec for spec in TOPIC_SPECS}
    assert specs[CONVERSATION_EVENTS].configs(2)["cleanup.policy"] == "delete"
    assert specs[CONVERSATION_EVENTS].partitions == 12
    assert specs[CONVERSATION_EVENTS_DLQ].configs(2)["cleanup.policy"] == "delete"
    assert specs[LIVE_SESSION_STATE].configs(2)["cleanup.policy"] == "compact"


# Consumer processing


async def test_the_consumer_stores_events_and_commits_after_processing(event_store, redis):
    kafka = InMemoryKafka()
    publish(kafka, *(make_event(seq) for seq in (1, 2, 3)))
    runner = await make_runner(kafka, ConversationEventConsumer(event_store).handle, redis)
    await drain(runner)
    assert await sequences(event_store) == [1, 2, 3]
    assert committed(kafka) == 3
    stored = (await event_store.after(TENANT, CONV, 0))[0]
    assert stored == make_event(1)


async def test_nothing_is_committed_before_processing_succeeds(event_store):
    """Manual acknowledgement: a handler that keeps failing on an outage holds the offset."""
    kafka = InMemoryKafka()
    publish(kafka, make_event(1))
    calls = 0

    async def database_down(event, record):
        nonlocal calls
        calls += 1
        if calls == 3:
            runner._stopping.set()  # the pod is asked to shut down during the outage
        raise OperationalError("db", {}, OSError())

    runner = await make_runner(kafka, database_down)
    runner.transient_backoff_cap_seconds = 0.001
    with pytest.raises(Exception) as stopped:  # the runner gives up the batch without committing
        await runner.process_once(timeout_ms=0)
    assert type(stopped.value).__name__ == "_StopRequested" and calls == 3
    assert committed(kafka) == 0 and await sequences(event_store) == []


# Replay after a cursor


async def test_replay_after_the_redis_cursor_returns_missing_events_in_order(event_store, redis):
    live = LiveSessionStore(redis)
    await live.claim(TENANT, CONV, role="customer", pod="pod-1", connection_id="c1", participant_id="cust-1")
    for seq in (1, 2, 3, 4, 5):
        await live.record_delivered(TENANT, CONV, 1, seq, f"msg-{CONV}-{seq}")
    await live.acknowledge(TENANT, CONV, 1, 2)
    for seq in (5, 3, 1, 4, 2):
        await event_store.add(make_event(seq))

    cursor, events = await KafkaReplay(event_store, live).replay(TENANT, CONV)
    assert (cursor.sequence, cursor.source) == (2, "redis")
    assert [e.sequence_number for e in events] == [3, 4, 5]


async def test_replay_cursor_falls_back_to_the_compacted_snapshot(event_store, redis):
    live = LiveSessionStore(redis)  # Redis lost the live session
    snapshots = LiveSnapshotTable()
    snapshots.apply(snapshot(ack=4))
    for seq in range(1, 7):
        await event_store.add(make_event(seq))
    cursor, events = await KafkaReplay(event_store, live, snapshots).replay(TENANT, CONV)
    assert (cursor.sequence, cursor.source) == (4, "kafka_snapshot")
    assert [e.sequence_number for e in events] == [5, 6]
    no_cursor, everything = await KafkaReplay(event_store, live).replay(TENANT, CONV)
    assert (no_cursor.source, len(everything)) == ("none", 6)


# Duplicate event delivery


async def test_duplicate_records_are_stored_once(event_store, redis):
    kafka = InMemoryKafka()
    publish(kafka, make_event(1), make_event(2), make_event(1), make_event(2), make_event(3))
    runner = await make_runner(kafka, ConversationEventConsumer(event_store).handle, redis)
    await drain(runner)
    assert await sequences(event_store) == [1, 2, 3]
    assert committed(kafka) == 5 and dead_letters(kafka) == []


async def test_duplicates_are_harmless_without_redis_dedupe(event_store):
    """The idempotency key (tenant, conversation, sequence) is enforced by the table too."""
    assert await event_store.add(make_event(1)) == "stored"
    assert await event_store.add(make_event(1)) == "duplicate"
    kafka = InMemoryKafka()
    publish(kafka, make_event(1), make_event(1))
    runner = await make_runner(kafka, ConversationEventConsumer(event_store).handle, redis=None)
    await drain(runner)
    assert await sequences(event_store) == [1] and dead_letters(kafka) == []


# Consumer restart


async def test_a_restarted_consumer_resumes_from_the_committed_offset(event_store, redis):
    kafka = InMemoryKafka()
    publish(kafka, make_event(1), make_event(2))
    handler = Flaky(ConversationEventConsumer(event_store).handle, 0, None)
    first = await make_runner(kafka, handler, redis)
    await drain(first)
    await first.consumer.stop()

    publish(kafka, make_event(3))
    second = await make_runner(kafka, handler, redis)
    await drain(second)
    assert handler.calls == 3  # 1 and 2 were not read again
    assert await sequences(event_store) == [1, 2, 3]


async def test_a_crash_before_commit_redelivers_without_duplicates(event_store, redis):
    kafka = InMemoryKafka()
    publish(kafka, make_event(1), make_event(2))
    first = await make_runner(kafka, ConversationEventConsumer(event_store).handle, redis)
    for record in await first.consumer.poll():
        await first._process(record)  # processed and stored ...
    first.consumer.crash()  # ... but the pod died before committing
    assert committed(kafka) == 0

    redis_lost = await make_runner(kafka, ConversationEventConsumer(event_store).handle, redis=None)
    await drain(redis_lost)  # redelivered; even without the Redis dedupe nothing is stored twice
    assert await sequences(event_store) == [1, 2] and committed(kafka) == 2


# Retry handling


async def test_transient_database_errors_are_retried_until_stored(event_store):
    kafka = InMemoryKafka()
    publish(kafka, make_event(1))
    handler = Flaky(ConversationEventConsumer(event_store).handle, 5, OperationalError("db", {}, OSError()))
    runner = await make_runner(kafka, handler, max_attempts=2)
    runner.transient_backoff_cap_seconds = 0.001
    await drain(runner)
    assert handler.calls == 6 and await sequences(event_store) == [1] and dead_letters(kafka) == []


async def test_other_failures_are_retried_with_backoff(event_store):
    kafka = InMemoryKafka()
    publish(kafka, make_event(1))
    handler = Flaky(ConversationEventConsumer(event_store).handle, 2, RuntimeError("flaky"))
    runner = await make_runner(kafka, handler, max_attempts=3)
    await drain(runner)
    assert handler.calls == 3 and await sequences(event_store) == [1] and dead_letters(kafka) == []


# Dead-letter handling


async def test_a_permanently_failing_event_is_dead_lettered_and_the_partition_moves_on(event_store):
    kafka = InMemoryKafka(partitions=1)
    publish(kafka, make_event(1), make_event(2))
    store_handler = ConversationEventConsumer(event_store).handle

    async def poison_first(event, record):
        if event.sequence_number == 1:
            raise RuntimeError("cannot process")
        await store_handler(event, record)

    runner = await make_runner(kafka, poison_first, max_attempts=3)
    await drain(runner)
    [letter] = dead_letters(kafka)
    assert letter["event_type"] == "dead_letter" and letter["tenant_id"] == TENANT
    assert letter["conversation_id"] == CONV and letter["payload"]["source_topic"] == CONVERSATION_EVENTS
    assert (
        letter["payload"]["reason"].startswith("handler_failed")
        and letter["payload"]["consumer_group"] == CONSUMER_GROUP
    )
    assert letter["payload"]["original"]["message_id"] == f"msg-{CONV}-1"
    assert await sequences(event_store) == [2] and committed(kafka) == 2


async def test_invalid_records_and_sequence_conflicts_are_dead_lettered(event_store):
    kafka = InMemoryKafka()
    kafka.append(CONVERSATION_EVENTS, b"acme:conv-k", b'{"not": "an event"}')
    publish(kafka, make_event(1), make_event(1, message_id="someone-else", event_id="evt-other"))
    runner = await make_runner(kafka, ConversationEventConsumer(event_store).handle)
    await drain(runner)
    reasons = sorted(letter["payload"]["reason"].split(":")[0] for letter in dead_letters(kafka))
    assert reasons == ["non_retryable", "schema_validation"]
    stored = await event_store.after(TENANT, CONV, 0)
    assert [e.message_id for e in stored] == [f"msg-{CONV}-1"]  # never overwritten


# Out-of-order event protection


async def test_out_of_order_events_replay_in_sequence_order(event_store):
    kafka = InMemoryKafka()
    publish(kafka, make_event(3), make_event(1), make_event(2))
    runner = await make_runner(kafka, ConversationEventConsumer(event_store).handle)
    await drain(runner)
    replay = KafkaReplay(event_store)
    assert [e.sequence_number for e in await replay.missing_after(TENANT, CONV, 0)] == [1, 2, 3]


async def test_replay_stops_at_a_gap_until_it_is_filled(event_store):
    replay = KafkaReplay(event_store)
    for seq in (1, 2, 4, 5):
        await event_store.add(make_event(seq))
    assert [e.sequence_number for e in await replay.missing_after(TENANT, CONV, 0)] == [1, 2]
    await event_store.add(make_event(3))  # the late record arrives
    assert [e.sequence_number for e in await replay.missing_after(TENANT, CONV, 0)] == [1, 2, 3, 4, 5]
    assert [e.sequence_number for e in contiguous([make_event(2), make_event(1)], 0)] == [1, 2]


def snapshot(ack, delivered=None, seconds=0, state="active"):
    return LiveSessionSnapshot(
        tenant_id=TENANT, conversation_id=CONV, state=state, owner_pod="pod-1", owner_generation=1,
        last_acknowledged_sequence=ack, last_delivered_sequence=delivered if delivered is not None else ack,
        producer_id="pod-1", timestamp=T0 + timedelta(seconds=seconds),
    )  # fmt: skip


def test_an_older_snapshot_never_moves_the_cursor_back():
    table = LiveSnapshotTable()
    assert table.apply(snapshot(ack=5, seconds=10))
    assert not table.apply(snapshot(ack=3, seconds=20))  # reordered or redelivered
    assert not table.apply(snapshot(ack=5, seconds=10))  # exact duplicate
    assert table.apply(snapshot(ack=5, delivered=7, seconds=30))
    assert table.get(TENANT, CONV).last_delivered_sequence == 7
    assert table.get("globex", CONV) is None


# Through the live-chat endpoint


def stored(client, conv):  # noqa: F811
    return client.portal.call(client.app.state.kafka_replay.store.after, TENANT, conv, 0)


def test_live_messages_reach_the_replay_store_once(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        send_message(ws, conv, "client-msg-0001", "first")
        next_of(ws, "delivered")
        send_message(ws, conv, "client-msg-0001", "first")  # client retry
        assert next_of(ws, "delivered")["duplicate"] is True
        send_message(ws, conv, "client-msg-0002", "second")
        next_of(ws, "delivered")
    wait_for(lambda: len(stored(client, conv)) == 3)
    events = stored(client, conv)
    assert [(e.sequence_number, e.client_message_id) for e in events] == [
        (1, None),  # the greeting
        (2, "client-msg-0001"),
        (3, "client-msg-0002"),
    ]
    assert {e.producer_id for e in events} == {"pod-1"}


def test_reconnect_replays_from_kafka_without_duplicate_frames(client):  # noqa: F811
    """Redis lost the hot message buffer and session-service is down: the reconnect is served
    from the store fed by chat.conversation-events. Redelivered records add nothing."""
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        for n in (1, 2, 3):
            send_message(ws, conv, f"client-msg-000{n}", f"text {n}")
            next_of(ws, "delivered")
    wait_for(lambda: len(stored(client, conv)) == 4)

    # Kafka redelivers every record; the consumer ignores the copies.
    for record in list(client.kafka.records(CONVERSATION_EVENTS)):
        client.kafka.append(CONVERSATION_EVENTS, record.key, record.value)
    total = len(client.kafka.records(CONVERSATION_EVENTS))
    wait_for(lambda: committed(client.kafka) == total)  # the copies were consumed and acknowledged
    client.portal.call(client.runtime.redis.delete, f"eh:{{{TENANT}:{conv}}}:log")
    client.app.state.core.history.available = False

    with client.websocket_connect(url("customer", conv)) as ws:
        _, frames = handshake(ws, kind="reconnect", last_seen_sequence=1)
    replayed = [f["sequence_number"] for f in frames if f["type"] == "message"]
    assert replayed == [2, 3, 4]
    assert frames[-1]["status"] == "synchronized" and frames[-1]["replayed_count"] == 3
    assert len(stored(client, conv)) == 4


def test_acknowledgements_publish_the_live_session_snapshot(client):  # noqa: F811
    conv = conversation(client)
    with client.websocket_connect(url("customer", conv)) as ws:
        handshake(ws)
        ws.send_json({"type": "acknowledged", "tenant_id": TENANT, "conversation_id": conv, "sequence_number": 1})
        next_of(ws, "acknowledged")
    snapshots = [LiveSessionSnapshot.parse(r.value) for r in client.kafka.records(LIVE_SESSION_STATE)]
    assert snapshots and all(r.key == f"{TENANT}:{conv}".encode() for r in client.kafka.records(LIVE_SESSION_STATE))
    assert max(s.last_acknowledged_sequence for s in snapshots) == 1
    cursor = client.portal.call(client.app.state.kafka_replay.cursor, TENANT, conv)
    assert cursor.sequence == 1
