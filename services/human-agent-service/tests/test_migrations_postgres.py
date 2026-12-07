"""The versioned migrations on real PostgreSQL (skipped without TEST_POSTGRES_URL).

TEST_POSTGRES_URL=postgresql+asyncpg://user@127.0.0.1:55491/eh_test python -m pytest tests
"""

import os
from pathlib import Path

import pytest
from app.models import Base
from engagehub_common.db import Database
from engagehub_common.migrations import apply_migrations
from sqlalchemy import inspect, text

URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not URL, reason="set TEST_POSTGRES_URL to run against PostgreSQL")
MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
TABLES = (
    "agent_assignments",
    "agent_status_changes",
    "queue_entries",
    "internal_notes",
    "human_agents",
    "schema_migrations",
)


@pytest.fixture
async def db():
    database = Database(URL)
    async with database.engine.begin() as conn:
        for table in TABLES:
            await conn.execute(text(f"DROP TABLE IF EXISTS {table} CASCADE"))
    yield database
    await database.dispose()


def schema(sync_conn) -> dict:
    inspector = inspect(sync_conn)
    return {
        table: {
            "columns": {c["name"] for c in inspector.get_columns(table)},
            "indexes": {i["name"] for i in inspector.get_indexes(table)},
            "foreign_keys": {
                (tuple(f["constrained_columns"]), f["referred_table"]) for f in inspector.get_foreign_keys(table)
            },
        }
        for table in inspector.get_table_names()
    }


async def test_a_new_database_gets_exactly_the_models_schema(db):
    assert await apply_migrations(db.engine, MIGRATIONS) == ["0001", "0002"]
    assert await apply_migrations(db.engine, MIGRATIONS) == []  # nothing left on the second start
    async with db.engine.connect() as conn:
        actual = await conn.run_sync(schema)
    for table in Base.metadata.sorted_tables:
        assert {c.name for c in table.columns} == actual[table.name]["columns"], table.name
        assert {i.name for i in table.indexes} <= actual[table.name]["indexes"], table.name
        expected_fks = {
            (tuple(c.name for c in fk.columns), fk.referred_table.name) for fk in table.foreign_key_constraints
        }
        assert expected_fks == actual[table.name]["foreign_keys"], table.name


async def test_a_database_from_an_older_build_is_upgraded_in_place(db):
    async with db.engine.begin() as conn:
        await conn.execute(text(
            "CREATE TABLE human_agents (id VARCHAR(128) PRIMARY KEY, tenant_id VARCHAR(64) NOT NULL, "
            "name VARCHAR(128) NOT NULL, status VARCHAR(16) NOT NULL, languages JSON NOT NULL, skills JSON NOT NULL, "
            "max_concurrent INTEGER NOT NULL, last_assigned_at TIMESTAMPTZ)"
        ))  # fmt: skip
        await conn.execute(text(
            "CREATE TABLE queue_entries (id VARCHAR(64) PRIMARY KEY, tenant_id VARCHAR(64) NOT NULL, "
            "conversation_id VARCHAR(64) NOT NULL, customer_id VARCHAR(128) NOT NULL, "
            "source_event_id VARCHAR(64) NOT NULL UNIQUE, status VARCHAR(16) NOT NULL, priority INTEGER NOT NULL, "
            "reason VARCHAR(128) NOT NULL, intent VARCHAR(32) NOT NULL, language VARCHAR(8) NOT NULL, "
            "sentiment FLOAT NOT NULL, tier VARCHAR(16) NOT NULL, summary TEXT NOT NULL, offered_to VARCHAR(128), "
            "offered_at TIMESTAMPTZ, assigned_to VARCHAR(128), rejected_by JSON NOT NULL, "
            "enqueued_at TIMESTAMPTZ NOT NULL, "
            "assigned_at TIMESTAMPTZ, resolved_at TIMESTAMPTZ, assignment_count INTEGER NOT NULL)"
        ))  # fmt: skip
        await conn.execute(text(
            "INSERT INTO human_agents VALUES ('agent-acme-alice', 'acme', 'Alice', 'offline', '[]', '[]', 3, NULL)"
        ))  # fmt: skip
        for entry_id, minute, assigned in (("old", 1, "agent-acme-gone"), ("new", 2, None)):
            await conn.execute(text(
                "INSERT INTO queue_entries VALUES (:id, 'acme', 'c1', 'cust-1', :id, 'waiting', 1, '', "
                "'unknown', 'en', "
                "0, 'standard', '', NULL, NULL, :assigned, '[]', now() + make_interval(mins => :minute), NULL, NULL, 0)"
            ), {"id": entry_id, "minute": minute, "assigned": assigned})  # fmt: skip

    assert await apply_migrations(db.engine, MIGRATIONS) == ["0001", "0002"]
    async with db.engine.connect() as conn:
        agent = (await conn.execute(text("SELECT status, enabled, assignment_order FROM human_agents"))).one()
        assert tuple(agent) == ("unavailable", True, 100)
        statuses = dict((await conn.execute(text("SELECT id, status FROM queue_entries"))).all())
        assert statuses == {"old": "released", "new": "waiting"}  # one open entry per conversation
        actual = await conn.run_sync(schema)
    assert "uq_queue_open_conversation" in actual["queue_entries"]["indexes"]
    assert {"agent_assignments", "agent_status_changes"} <= set(actual)
    # The foreign key exists (NOT VALID keeps the legacy row) and is enforced for new rows.
    with pytest.raises(Exception, match="foreign key"):
        async with db.engine.begin() as conn:
            await conn.execute(text("UPDATE queue_entries SET assigned_to = 'nobody' WHERE id = 'new'"))
    # A second open entry for the same conversation is refused by the database itself.
    with pytest.raises(Exception, match="uq_queue_open_conversation"):
        async with db.engine.begin() as conn:
            await conn.execute(text("UPDATE queue_entries SET status = 'waiting' WHERE id = 'old'"))


async def test_replicas_starting_together_apply_each_migration_once(db):
    import asyncio

    replicas = [Database(URL) for _ in range(3)]
    try:
        results = await asyncio.gather(*(apply_migrations(r.engine, MIGRATIONS) for r in replicas))
    finally:
        for replica in replicas:
            await replica.dispose()
    assert sorted(len(r) for r in results) == [0, 0, 2]
