"""Print PostgreSQL DDL for a service's SQLAlchemy models, for a baseline migration.

    cd services/human-agent-service && python ../../scripts/db/render_baseline.py app.models:Base

Tables only, each with IF NOT EXISTS: the baseline creates every table (with its constraints and
foreign keys) on a new database and leaves the tables of a database created by an older build
alone. Indexes are printed by ``--indexes``; they belong in the upgrade migration that runs after
missing columns have been added, because an older table may not have the columns they cover.
"""

import importlib
import sys

from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex, CreateTable


def render(target: str, indexes: bool = False) -> str:
    module, _, name = target.partition(":")
    base = getattr(importlib.import_module(module), name)
    dialect = postgresql.dialect()
    out = [f"-- Generated from {target} by scripts/db/render_baseline.py{' --indexes' if indexes else ''}.", ""]
    for table in base.metadata.sorted_tables:
        if indexes:
            for index in sorted(table.indexes, key=lambda i: i.name):
                out.append(str(CreateIndex(index, if_not_exists=True).compile(dialect=dialect)).strip() + ";")
        else:
            out.append(str(CreateTable(table, if_not_exists=True).compile(dialect=dialect)).strip() + ";")
            out.append("")
    return "\n".join(out).rstrip() + "\n"


if __name__ == "__main__":
    sys.path.insert(0, ".")
    print(render(sys.argv[1], indexes="--indexes" in sys.argv[2:]), end="")
