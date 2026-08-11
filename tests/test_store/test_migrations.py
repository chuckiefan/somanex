"""Smoke test: the migration runner creates the expected schema.

This is the one non-stub test in the initial scaffold — it proves the
Store layer actually wires up: the bundled ``0001_init.sql`` applies
cleanly and produces the ``source_files`` table.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from somanex.store.db import DB_FILENAME, apply_migrations, connect


def test_apply_migrations_creates_schema(tmp_path: Path) -> None:
    # A workspace is just a directory (ADR-0003). ``tmp_path`` stands in.
    (tmp_path / "somanex.toml").write_text("# workspace marker\n")

    conn = connect(cwd=tmp_path)
    apply_migrations(conn)

    # The migrations tracker should record exactly one applied migration.
    applied = conn.execute("SELECT id FROM schema_migrations").fetchall()
    assert [row["id"] for row in applied] == ["0001"]

    # And the init migration should have created the cross-source backbone.
    tables = _table_names(conn)
    assert "source_files" in tables
    assert "activities" in tables
    assert "streams" in tables
    assert "stream_summaries" in tables

    conn.close()


def test_apply_migrations_is_idempotent(tmp_path: Path) -> None:
    # Re-running the runner on an already-migrated DB must be a no-op.
    conn = connect(cwd=tmp_path)
    apply_migrations(conn)
    apply_migrations(conn)  # second run must not error or duplicate rows
    applied = conn.execute("SELECT COUNT(*) AS n FROM schema_migrations").fetchone()
    assert applied["n"] == 1
    conn.close()


def test_connect_uses_workspace_db(tmp_path: Path) -> None:
    conn = connect(cwd=tmp_path)
    conn.close()
    assert (tmp_path / DB_FILENAME).exists()


def test_connect_enables_wal(tmp_path: Path) -> None:
    conn = connect(cwd=tmp_path)
    mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    assert mode == "wal"
    conn.close()


def _table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {row["name"] for row in rows}
