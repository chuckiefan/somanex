"""Smoke test: the migration runner creates the expected schema.

This is the one non-stub test in the initial scaffold — it proves the
Store layer actually wires up: the bundled ``0001_init.sql`` applies
cleanly and produces the ``source_files`` table.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from somanex.store.db import (
    DB_FILENAME,
    _run_migration,
    apply_migrations,
    connect,
)


def test_apply_migrations_creates_schema(tmp_path: Path) -> None:
    # A workspace is just a directory (ADR-0003). ``tmp_path`` stands in.
    (tmp_path / "somanex.toml").write_text("# workspace marker\n")

    conn = connect(cwd=tmp_path)
    apply_migrations(conn)

    # The init migration must be among the applied migrations. We don't pin the
    # full applied list here — later per-source migrations (0003+) from sibling
    # plans must not re-break this test. The backbone-table checks below carry
    # the real intent: the init migration applied and built the cross-source
    # backbone.
    applied = conn.execute("SELECT id FROM schema_migrations").fetchall()
    applied_ids = [row["id"] for row in applied]
    assert "0001" in applied_ids

    # And the init migration should have created the cross-source backbone.
    tables = _table_names(conn)
    assert "source_files" in tables
    assert "activities" in tables
    assert "streams" in tables
    assert "stream_summaries" in tables

    conn.close()


def test_apply_migrations_is_idempotent(tmp_path: Path) -> None:
    # Re-running the runner on an already-migrated DB must be a no-op: the
    # second run applies nothing. We compare counts rather than pinning a
    # total, so per-source migrations (0002+) from sibling plans don't
    # re-break this test.
    conn = connect(cwd=tmp_path)
    apply_migrations(conn)
    first = conn.execute("SELECT COUNT(*) AS n FROM schema_migrations").fetchone()["n"]
    apply_migrations(conn)  # second run must not error or duplicate rows
    second = conn.execute("SELECT COUNT(*) AS n FROM schema_migrations").fetchone()["n"]
    assert first > 0
    assert second == first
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


def test_run_migration_is_atomic_on_tracking_insert_failure(tmp_path: Path) -> None:
    # Regression test for the non-atomic migration runner (ADR-0004).
    #
    # ``conn.executescript`` issues an implicit COMMIT before running, which
    # used to leave the DDL committed while the ``schema_migrations`` INSERT
    # ran in a separate transaction. If that INSERT failed, the schema change
    # was applied but untracked, so the next ``apply_migrations`` re-applied
    # the migration.
    #
    # Here we force the tracking INSERT to fail by pre-inserting a colliding
    # id (the PK is ``schema_migrations.id``), then run a migration. Its DDL
    # (``CREATE TABLE atomicity_probe``) must be rolled back along with the
    # INSERT: the table must NOT exist afterwards.
    conn = connect(cwd=tmp_path)
    conn.execute(
        "CREATE TABLE schema_migrations ("
        "  id TEXT PRIMARY KEY,"
        "  applied_at TEXT NOT NULL"
        "  DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))"
        ")"
    )
    conn.commit()
    # Pre-claim the id that ``_run_migration`` will try to insert.
    conn.execute("INSERT INTO schema_migrations (id) VALUES ('0099')")
    conn.commit()

    migration = {
        "id": "0099",
        "name": "0099_probe.sql",
        "sql": "CREATE TABLE atomicity_probe (x INTEGER)",
    }

    raised = False
    try:
        _run_migration(conn, migration)
    except sqlite3.IntegrityError:
        raised = True
    conn.commit()  # drop out of any aborted state so reads are clean

    # The tracking INSERT must have failed on the PK collision.
    assert raised, "expected the tracking INSERT to fail on PK collision"

    # The DDL must have been rolled back atomically with the failed INSERT.
    assert "atomicity_probe" not in _table_names(conn), (
        "migration DDL survived a failed tracking INSERT — the runner is "
        "non-atomic and violates ADR-0004"
    )
    conn.close()
