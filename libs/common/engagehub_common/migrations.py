"""Versioned SQL migrations for PostgreSQL.

A service keeps its migrations as ``migrations/NNNN_name.sql`` files. On start-up
:func:`apply_migrations` applies, in version order, every file not yet recorded in the
``schema_migrations`` table, and records each with a checksum. All pending migrations run in
one transaction: an upgrade is applied completely or not at all.

- Replicas may start together: a transaction-scoped advisory lock lets one migrate while the
  others wait, then find nothing left to do.
- A file may contain several statements, including ``DO $$ ... $$`` blocks.
- A file that changes after it was applied is reported (its checksum differs) and not run
  again: write a new migration instead.

Unit tests run on SQLite, where :meth:`Database.migrate` creates the schema from the models.
A PostgreSQL test (``TEST_POSTGRES_URL``) checks that the migrations produce that same schema.
"""

from __future__ import annotations

import hashlib
import logging
import re
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import text

log = logging.getLogger(__name__)

_FILE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")
_LOCK_ID = 7_219_101  # one migration run at a time per database

_TABLE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version VARCHAR(16) PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
)
"""


@dataclass(frozen=True)
class Migration:
    version: str
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode()).hexdigest()


def load(directory: Path) -> list[Migration]:
    """The migrations in ``directory``, in version order. Version numbers must be unique."""
    found: dict[str, Migration] = {}
    for path in sorted(directory.glob("*.sql")):
        match = _FILE.match(path.name)
        if not match:
            raise ValueError(f"migration file name must be NNNN_name.sql: {path.name}")
        version, name = match.groups()
        if version in found:
            raise ValueError(f"two migrations with version {version}")
        found[version] = Migration(version, name, path.read_text())
    return [found[v] for v in sorted(found)]


async def apply_migrations(engine, directory: Path) -> list[str]:
    """Apply the pending migrations. Returns the versions applied by this call."""
    migrations = load(directory)
    applied_now: list[str] = []
    async with engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(:id)"), {"id": _LOCK_ID})
        await conn.execute(text(_TABLE))
        rows = await conn.execute(text("SELECT version, checksum FROM schema_migrations"))
        done = {version: checksum for version, checksum in rows}
        for migration in migrations:
            if migration.version in done:
                if done[migration.version] != migration.checksum:
                    log.error(
                        "applied migration changed on disk; write a new migration instead",
                        extra={"version": migration.version, "migration": migration.name},
                    )
                continue
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(migration.sql)  # asyncpg: several statements allowed
            await conn.execute(
                text("INSERT INTO schema_migrations (version, name, checksum) VALUES (:v, :n, :c)"),
                {"v": migration.version, "n": migration.name, "c": migration.checksum},
            )
            applied_now.append(migration.version)
            log.info("migration applied", extra={"version": migration.version, "migration": migration.name})
    return applied_now
