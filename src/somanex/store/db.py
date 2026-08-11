"""SQLite connection management and migration runner.

Conventions (ADR-0001, ADR-0003, ADR-0004):

- The Store lives at ``<workspace>/somanex.db`` where the workspace *is*
  the current working directory. No flags, no search, no relocation.
- Connections use WAL journal mode for concurrent read during writes.
- All timestamps are stored as ISO-8601 UTC strings (Q16); the workspace
  ``timezone`` (in ``somanex.toml``) drives display and cross-source
  alignment.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

DB_FILENAME = "somanex.db"


def connect(cwd: Path | None = None) -> sqlite3.Connection:
    """Open a SQLite connection to the workspace Store, enabling WAL.

    Args:
        cwd: Workspace directory. Defaults to the current working directory
            (ADR-0003).

    Returns:
        A ``sqlite3.Connection`` with ``PRAGMA journal_mode=WAL`` set and
        ``row_factory`` configured for dict-like rows.
    """
    db_path = (cwd or Path.cwd()) / DB_FILENAME
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def apply_migrations(conn: sqlite3.Connection) -> None:
    """Apply all pending SQL migrations in order (ADR-0004).

    Migrations live in :mod:`somanex.store.migrations` as ``NNNN_*.sql``,
    are forward-only, and are tracked in a ``schema_migrations`` table.
    """
    _ensure_migrations_table(conn)
    applied = _applied_migration_ids(conn)
    for migration in _load_migrations():
        if migration["id"] in applied:
            continue
        _run_migration(conn, migration)
        applied.add(migration["id"])


# --- internals -------------------------------------------------------------- #


def _ensure_migrations_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        "  id TEXT PRIMARY KEY,"
        "  applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))"
        ")"
    )
    conn.commit()


def _applied_migration_ids(conn: sqlite3.Connection) -> set[str]:
    rows: list[sqlite3.Row] = conn.execute("SELECT id FROM schema_migrations").fetchall()
    return {row["id"] for row in rows}


def _load_migrations() -> list[dict[str, Any]]:
    """Discover migration ``.sql`` files bundled with the package."""
    import importlib.resources as resources

    migrations: list[dict[str, Any]] = []
    files = resources.files("somanex.store.migrations")
    for entry in sorted(files.iterdir(), key=lambda e: e.name):
        name = entry.name
        if not name.endswith(".sql"):
            continue
        mid = name[:4]  # "0001"
        migrations.append({"id": mid, "name": name, "sql": entry.read_text()})
    return migrations


def _run_migration(conn: sqlite3.Connection, migration: dict[str, Any]) -> None:
    with conn:  # transaction
        conn.executescript(migration["sql"])
        conn.execute("INSERT INTO schema_migrations (id) VALUES (?)", (migration["id"],))
