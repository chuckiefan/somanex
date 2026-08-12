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


def _split_sql(sql: str) -> list[str]:
    """Split a migration script into individual ``;``-terminated statements.

    A small scanner that recognizes the three SQL constructs which can hide a
    ``;`` so it is **not** mistaken for a statement terminator:

    * ``--`` line comments (run to end of line),
    * ``/* ... */`` block comments,
    * ``'...'`` string literals (with ``''`` escapes).

    A ``;`` outside those constructs ends a statement.

    NOTE: This is still not a full SQL parser — it does not understand
    procedural bodies (e.g. ``BEGIN ... END;`` in triggers), where an
    *inner* ``;`` is a real terminator that this scanner would split on.
    That is acceptable here because the project's migrations are simple
    ``CREATE TABLE`` / ``CREATE INDEX`` DDL (ADR-0004). If a future
    migration needs procedural SQL, split it into ``;``-free steps or
    migrate to Alembic (per ADR-0004's evolution triggers).
    """
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        # Line comment: -- ... end of line.
        if ch == "-" and nxt == "-":
            j = sql.find("\n", i)
            if j == -1:
                buf.append(sql[i:])
                i = n
            else:
                buf.append(sql[i : j + 1])
                i = j + 1
            continue

        # Block comment: /* ... */ (no nesting in SQLite).
        if ch == "/" and nxt == "*":
            j = sql.find("*/", i + 2)
            end = (j + 2) if j != -1 else n
            buf.append(sql[i:end])
            i = end
            continue

        # String literal: '...' with '' as an escaped quote.
        if ch == "'":
            buf.append(ch)
            i += 1
            while i < n:
                buf.append(sql[i])
                if sql[i] == "'" and i + 1 < n and sql[i + 1] == "'":
                    buf.append(sql[i + 1])
                    i += 2
                    continue
                i += 1
                if i > 0 and sql[i - 1] == "'":
                    break
            continue

        # Statement terminator.
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def _run_migration(conn: sqlite3.Connection, migration: dict[str, Any]) -> None:
    """Apply one migration's DDL and record it in ``schema_migrations``.

    The DDL and the tracking ``INSERT`` run in a single transaction so they
    commit or roll back together (ADR-0004: "applies all pending migrations
    in order, in a transaction").

    Two subtleties force a hand-managed transaction rather than the obvious
    ``with conn: conn.executescript(...)`` shape:

    * ``conn.executescript`` issues an implicit ``COMMIT`` before running,
      which commits the DDL immediately and leaves the tracking ``INSERT``
      in its own transaction. A failed INSERT (disk full, PK collision)
      would then leave the schema change applied but untracked, so the next
      ``apply_migrations`` would re-apply the migration.
    * Python's ``sqlite3`` legacy transaction handling (the default
      ``isolation_level``) auto-opens a transaction only before DML
      (``INSERT``/``UPDATE``/``DELETE``), **not** before DDL. So even
      ``conn.execute("CREATE TABLE ...")`` inside a ``with conn:`` block
      would auto-commit the DDL and defeat the rollback.

    We therefore issue an explicit ``BEGIN`` up front, run each statement
    via ``conn.execute``, then the tracking ``INSERT``, and ``COMMIT`` once.
    Any exception triggers ``ROLLBACK`` and re-raises.
    """
    conn.execute("BEGIN")
    try:
        for stmt in _split_sql(migration["sql"]):
            conn.execute(stmt)
        conn.execute("INSERT INTO schema_migrations (id) VALUES (?)", (migration["id"],))
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
