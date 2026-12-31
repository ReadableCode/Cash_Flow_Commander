# %%
"""Upsert for tax_returns.

One row per income tax return, keyed on the tax year and who filed. Every
capture of the tab restates every return, so re-parsing is idempotent and a
corrected cell overwrites the row it belongs to.
"""

# %%
# Imports #

from typing import Any

from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import Insert as SqliteInsert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Engine

try:
    import db
except ImportError:  # pragma: no cover - fallback for `import src.tax_store`
    from src import db  # type: ignore[no-redef]


# %%
# Constants #

# Natural key of one return; upserts conflict on these.
TAX_RETURNS_NATURAL_KEY = ["tax_year", "filer"]


# %%
# Helpers #


def _dialect_insert(engine: Engine) -> SqliteInsert | PgInsert:
    """Return a dialect-specific INSERT, so on_conflict_do_update is available."""
    dialect_name = engine.dialect.name
    if dialect_name == "sqlite":
        return sqlite_insert(db.tax_returns)
    if dialect_name == "postgresql":
        return pg_insert(db.tax_returns)
    raise ValueError(f"tax_store only supports sqlite and postgresql, got dialect {dialect_name!r}")


# %%
# Functions #


def upsert_tax_returns(engine: Engine, rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Upsert return rows on (tax_year, filer). Returns {'upserted': <rows sent>}.

    All rows in one call must share the same key set. Every other column is
    overwritten, so a cell blanked in the tab becomes NULL here too.
    """
    if not rows:
        return {"upserted": 0}
    insert_stmt = _dialect_insert(engine)
    update_columns = [name for name in rows[0] if name not in TAX_RETURNS_NATURAL_KEY]
    upsert_stmt = insert_stmt.on_conflict_do_update(
        index_elements=TAX_RETURNS_NATURAL_KEY,
        set_={name: insert_stmt.excluded[name] for name in update_columns},
    )
    with engine.begin() as conn:
        conn.execute(upsert_stmt, rows)
    return {"upserted": len(rows)}


# %%
