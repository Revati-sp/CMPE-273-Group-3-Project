"""The durable, sequenced conversation log (chat_messages) and its repository, MessageLog.

Every test runs on SQLite. With TEST_POSTGRES_URL set, each also runs on PostgreSQL,
where the concurrency tests use separate connection pools as two Chat Service
replicas would, so the row lock is really contended.
"""

import asyncio
import os
import random
from datetime import UTC, datetime

import pytest
from app.replies.log import InvalidMessage, LogEntry, MessageIdConflict, MessageLog, UnknownConversation
from app.replies.models import ChatConversation, ChatMessage, ReplyBase
from engagehub_common.db import Database, ensure_database
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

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
    database.url = POSTGRES if request.param == "postgres" else None
    yield database
    await database.dispose()


@pytest.fixture
async def log(db):
    message_log = MessageLog(db)
    await message_log.register("conv-a", "acme", "cust-1")
    await message_log.register("conv-b", "acme", "cust-2")
    await message_log.register("conv-g", "globex", "cust-9")
    return message_log


def append(log, conversation, n, *, client_id="auto", message_id=None, sender_type="customer", event_type=None):
    return log.append(
        conversation_id=conversation,
        message_id=message_id or f"{conversation}-message-{n}",
        sender_type=sender_type,
        sender_id="cust-1" if sender_type == "customer" else "product_advisor",
        sender_name="",
        content=f"text {n}",
        timestamp=datetime.now(UTC),
        correlation_id=f"corr-{n}",
        client_message_id=f"{conversation}-client-{n}" if client_id == "auto" else client_id,
        event_type=event_type,
    )


async def rows(db, conversation):
    async with db.session() as session:
        return list(
            (
                await session.scalars(
                    select(ChatMessage)
                    .where(ChatMessage.conversation_id == conversation)
                    .order_by(ChatMessage.sequence_number)
                )
            ).all()
        )


# Sequential messages


async def test_sequential_messages_get_increasing_numbers_and_every_field_is_stored(log, db):
    results = [await append(log, "conv-a", n) for n in range(1, 6)]
    assert [r.message.sequence_number for r in results] == [1, 2, 3, 4, 5]
    assert not any(r.duplicate for r in results)
    entry = (await log.messages_after("acme", "conv-a", 0))[0]
    assert isinstance(entry, LogEntry)
    assert (entry.tenant_id, entry.conversation_id, entry.sequence_number) == ("acme", "conv-a", 1)
    assert (entry.message_id, entry.client_message_id) == ("conv-a-message-1", "conv-a-client-1")
    assert (entry.sender_id, entry.sender_type, entry.event_type) == ("cust-1", "customer", "customer_message")
    assert entry.message_text == "text 1" and entry.created_at is not None
    async with db.session() as session:
        counter = await session.get(ChatConversation, "conv-a")
    assert counter.last_sequence == 5


async def test_event_type_defaults_from_the_sender(log):
    agent = await append(log, "conv-a", 1, sender_type="virtual_agent", client_id=None)
    human = await append(log, "conv-a", 2, sender_type="human_agent", client_id=None)
    entries = await log.messages_after("acme", "conv-a", 0)
    assert [e.event_type for e in entries] == ["agent_message", "human_message"]
    assert agent.message.sequence_number == 1 and human.message.sequence_number == 2


# Concurrent writes


async def test_concurrent_writers_never_share_or_skip_a_sequence_number(log, db):
    results = await asyncio.gather(*(append(log, "conv-a", n) for n in range(1, 61)))
    numbers = sorted(r.message.sequence_number for r in results)
    assert numbers == list(range(1, 61))
    stored = await rows(db, "conv-a")
    assert [r.sequence_number for r in stored] == list(range(1, 61))
    assert len({r.message_id for r in stored}) == 60


async def test_each_writer_keeps_its_own_order_when_writers_interleave(log):
    """Five workers each write ten messages in order, all at once."""

    async def worker(w):
        for i in range(10):
            await append(log, "conv-a", f"w{w}-{i}")
            await asyncio.sleep(random.uniform(0, 0.002))

    await asyncio.gather(*(worker(w) for w in range(5)))
    entries = await log.messages_after("acme", "conv-a", 0)
    assert [e.sequence_number for e in entries] == list(range(1, 51))
    for w in range(5):
        mine = [e.sequence_number for e in entries if e.message_id.startswith(f"conv-a-message-w{w}-")]
        indexes = [
            int(e.message_id.rsplit("-", 1)[1]) for e in entries if e.message_id.startswith(f"conv-a-message-w{w}-")
        ]
        assert indexes == list(range(10)) and mine == sorted(mine)


@pytest.mark.skipif(not POSTGRES, reason="needs TEST_POSTGRES_URL: two connection pools, like two replicas")
async def test_two_replicas_writing_concurrently_cannot_create_conflicting_numbers(db):
    if db.url is None:
        pytest.skip("PostgreSQL only")
    replica_1, replica_2 = MessageLog(Database(POSTGRES)), MessageLog(Database(POSTGRES))
    await replica_1.register("conv-a", "acme", "cust-1")
    try:
        results = await asyncio.gather(
            *(append(replica_1, "conv-a", f"r1-{n}") for n in range(40)),
            *(append(replica_2, "conv-a", f"r2-{n}") for n in range(40)),
            *(append(replica_2, "conv-a", f"r1-{n}") for n in range(10)),  # replica 2 retries replica 1's messages
        )
        fresh = sorted(r.message.sequence_number for r in results if not r.duplicate)
        assert fresh == list(range(1, 81))
        assert sum(r.duplicate for r in results) == 10
    finally:
        await replica_1.db.dispose()
        await replica_2.db.dispose()


# Idempotency


async def test_duplicate_client_message_is_stored_once(log, db):
    first = await append(log, "conv-a", 1, client_id="client-retry-0001")
    retry = await append(log, "conv-a", 1, client_id="client-retry-0001", message_id="a-fresh-server-id")
    assert first.duplicate is False and retry.duplicate is True
    assert retry.message.message_id == first.message.message_id
    assert retry.message.sequence_number == first.message.sequence_number == 1
    assert len(await rows(db, "conv-a")) == 1
    nxt = await append(log, "conv-a", 2)
    assert nxt.message.sequence_number == 2  # the retry did not consume a number


async def test_concurrent_duplicates_store_one_row(log, db):
    results = await asyncio.gather(
        *(append(log, "conv-a", 1, client_id="client-race-0001", message_id=f"attempt-{i}") for i in range(10))
    )
    assert sum(not r.duplicate for r in results) == 1
    assert len({r.message.message_id for r in results}) == 1
    assert len(await rows(db, "conv-a")) == 1


async def test_same_client_message_id_in_two_conversations_is_two_messages(log):
    a = await append(log, "conv-a", 1, client_id="client-shared-0001")
    b = await append(log, "conv-b", 1, client_id="client-shared-0001")
    assert not a.duplicate and not b.duplicate
    assert a.message.sequence_number == b.message.sequence_number == 1


async def test_messages_without_client_ids_do_not_collide(log, db):
    for n in range(3):
        await append(log, "conv-a", n, client_id=None, sender_type="virtual_agent")
    stored = await rows(db, "conv-a")
    assert len(stored) == 3 and all(r.client_message_id is None for r in stored)


# Replay after a sequence number


async def test_messages_after_a_sequence_number_are_replayed_in_order(log):
    for n in range(1, 11):
        await append(log, "conv-a", n)
    assert [e.sequence_number for e in await log.messages_after("acme", "conv-a", 6)] == [7, 8, 9, 10]
    assert [e.sequence_number for e in await log.messages_after("acme", "conv-a", 0, limit=3)] == [1, 2, 3]
    assert await log.messages_after("acme", "conv-a", 10) == []
    assert [m.sequence_number for m in await log.after("conv-a", 8)] == [9, 10]


async def test_replay_is_scoped_to_the_tenant(log):
    await append(log, "conv-g", 1)
    assert await log.messages_after("acme", "conv-g", 0) == []
    assert len(await log.messages_after("globex", "conv-g", 0)) == 1


# Independent conversations


async def test_conversations_have_independent_sequences_even_when_written_together(log):
    results = await asyncio.gather(
        *(append(log, conversation, n) for n in range(1, 21) for conversation in ("conv-a", "conv-b"))
    )
    for conversation in ("conv-a", "conv-b"):
        numbers = sorted(r.message.sequence_number for r in results if r.message.conversation_id == conversation)
        assert numbers == list(range(1, 21))


# Constraint failures


async def _insert(db, **overrides):
    values = dict(
        message_id="raw-1", client_message_id=None, conversation_id="conv-a", tenant_id="acme", customer_id="cust-1",
        event_type="customer_message", sequence_number=1, sender_type="customer", sender_id="cust-1",
        sender_name="", content="x", correlation_id="", timestamp=datetime.now(UTC),
    )  # fmt: skip
    async with db.session() as session:
        session.add(ChatMessage(**{**values, **overrides}))


async def test_database_rejects_a_second_row_with_the_same_sequence_number(db, log):
    await _insert(db)
    with pytest.raises(IntegrityError):
        await _insert(db, message_id="raw-2")


async def test_database_rejects_a_reused_client_message_id_in_one_conversation(db, log):
    await _insert(db, client_message_id="client-raw-0001")
    with pytest.raises(IntegrityError):
        await _insert(db, message_id="raw-2", sequence_number=2, client_message_id="client-raw-0001")


async def test_database_rejects_a_reused_message_id(db, log):
    await _insert(db)
    with pytest.raises(IntegrityError):
        await _insert(db, conversation_id="conv-b", sequence_number=1)


async def test_repository_rejects_bad_input_without_storing_anything(log, db):
    with pytest.raises(UnknownConversation):
        await append(log, "never-registered", 1)
    with pytest.raises(InvalidMessage):
        await append(log, "conv-a", 1, event_type="shout")
    with pytest.raises(InvalidMessage):
        await append(log, "conv-a", 1, client_id="x" * 65)
    await append(log, "conv-a", 1, message_id="shared-message")
    with pytest.raises(MessageIdConflict):
        await append(log, "conv-b", 1, message_id="shared-message")
    assert len(await rows(db, "conv-a")) == 1 and await rows(db, "conv-b") == []
