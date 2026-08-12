"""Tests for the cpap_sessions migration (ADR-0010)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from somanex.store.db import apply_migrations, connect


@pytest.fixture
def db(tmp_path: Path) -> sqlite3.Connection:
    conn = connect(tmp_path)
    apply_migrations(conn)
    return conn


def test_migration_creates_cpap_sessions_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='cpap_sessions'"
    ).fetchall()
    assert len(rows) == 1


def test_migration_creates_cpap_session_sources_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='cpap_session_sources'"
    ).fetchall()
    assert len(rows) == 1


def test_session_date_is_unique(db: sqlite3.Connection) -> None:
    db.execute("INSERT INTO cpap_sessions (session_date) VALUES ('2026-08-12')")
    with pytest.raises(sqlite3.IntegrityError):
        db.execute("INSERT INTO cpap_sessions (session_date) VALUES ('2026-08-12')")


def test_provenance_cascade_delete(db: sqlite3.Connection) -> None:
    # Insert a source_file + session + provenance row, then delete the session.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('cpap', 'sources/cpap/2026/x.edf', 'abc')"
    )
    db.execute("INSERT INTO cpap_sessions (session_date) VALUES ('2026-08-12')")
    db.execute("INSERT INTO cpap_session_sources (session_id, source_file_id) VALUES (1, 1)")
    db.execute("DELETE FROM cpap_sessions WHERE id = 1")
    db.commit()
    rows = db.execute("SELECT * FROM cpap_session_sources WHERE session_id = 1").fetchall()
    assert rows == []  # cascade removed the provenance row


def test_index_exists(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_cpap_sessions_date'"
    ).fetchall()
    assert len(rows) == 1
