"""The versioned migrations on real PostgreSQL (skipped without TEST_POSTGRES_URL).

TEST_POSTGRES_URL=postgresql+asyncpg://user@127.0.0.1:55491/eh_test python -m pytest tests
"""

import asyncio
import os
from pathlib import Path

import pytest
from app.main import Base
from engagehub_common.db import Database
from engagehub_common.migrations import apply_migrations
from sqlalchemy import inspect, text

URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not URL, reason="set TEST_POSTGRES_URL to run against PostgreSQL")
MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
TABLES = ("products", "processed_events", "schema_migrations")


@pytest.fixture
async def db():
    database = Database(URL)
    async with database.engine.begin() as conn:
        for table in TABLES:
            await conn.execute(text(f"DROP TABLE IF EXISTS {table} CASCADE"))
    yield database
    async with database.engine.begin() as conn:
        for table in TABLES:
            await conn.execute(text(f"DROP TABLE IF EXISTS {table} CASCADE"))
    await database.dispose()


def schema(sync_conn) -> dict:
    inspector = inspect(sync_conn)
    return {
        table: {
            "columns": {c["name"] for c in inspector.get_columns(table)},
            "indexes": {i["name"] for i in inspector.get_indexes(table)},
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


async def test_a_database_without_the_visible_column_is_upgraded_and_keeps_its_products(db):
    """The failure that kept product-service restarting: create_all never added products.visible."""
    async with db.engine.begin() as conn:
        await conn.execute(text(
            "CREATE TABLE products (id VARCHAR(64) PRIMARY KEY, tenant_id VARCHAR(64) NOT NULL, "
            "name VARCHAR(128) NOT NULL, category VARCHAR(64) NOT NULL, price FLOAT NOT NULL, "
            "stock INTEGER NOT NULL, rating FLOAT NOT NULL, description VARCHAR(512) NOT NULL)"
        ))  # fmt: skip
        await conn.execute(text("CREATE INDEX ix_products_tenant_id ON products (tenant_id)"))
        await conn.execute(text(
            "INSERT INTO products VALUES ('acme-tent-2p', 'acme', 'Trailhead 2-Person Tent', 'camping', "
            "189.0, 14, 4.6, 'Lightweight three-season tent.'), "
            "('globex-hub', 'globex', 'Smart Home Hub', 'smart-home', 99.0, 9, 4.1, 'Controls lights.')"
        ))  # fmt: skip

    assert await apply_migrations(db.engine, MIGRATIONS) == ["0001", "0002"]

    async with db.engine.connect() as conn:
        query = text("SELECT id, tenant_id, name, price, stock, visible FROM products ORDER BY id")
        rows = (await conn.execute(query)).all()
        assert [tuple(r) for r in rows] == [
            ("acme-tent-2p", "acme", "Trailhead 2-Person Tent", 189.0, 14, True),  # data kept, now visible
            ("globex-hub", "globex", "Smart Home Hub", 99.0, 9, True),
        ]
        actual = await conn.run_sync(schema)
        assert {"visible", "tenant_id"} <= actual["products"]["columns"]
        assert "ix_products_tenant_id" in actual["products"]["indexes"]
        assert "processed_events" in actual

    # The column default matches an upgraded table to a new one: a row without the value is visible.
    async with db.engine.begin() as conn:
        await conn.execute(text(
            "INSERT INTO products (id, tenant_id, name, category, price, stock, rating, description) "
            "VALUES ('acme-new', 'acme', 'New', 'camping', 1.0, 1, 1.0, 'd')"
        ))  # fmt: skip
        assert (await conn.execute(text("SELECT visible FROM products WHERE id = 'acme-new'"))).scalar_one() is True
    assert await apply_migrations(db.engine, MIGRATIONS) == []  # idempotent on the next start


async def test_replicas_starting_together_apply_each_migration_once(db):
    replicas = [Database(URL) for _ in range(3)]
    try:
        results = await asyncio.gather(*(apply_migrations(r.engine, MIGRATIONS) for r in replicas))
    finally:
        for replica in replicas:
            await replica.dispose()
    assert sorted(len(r) for r in results) == [0, 0, 2]
