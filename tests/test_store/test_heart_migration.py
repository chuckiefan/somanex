"""Tests for the heart_rate_sessions migration (ADR-0006)."""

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


def test_migration_creates_heart_rate_sessions_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='heart_rate_sessions'"
    ).fetchall()
    assert len(rows) == 1


def test_migration_creates_heart_rate_session_sources_table(
    db: sqlite3.Connection,
) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='heart_rate_session_sources'"
    ).fetchall()
    assert len(rows) == 1


def test_started_at_is_unique(db: sqlite3.Connection) -> None:
    # Re-ingest identity: two sessions cannot share an earliest-sample timestamp.
    db.execute(
        "INSERT INTO heart_rate_sessions "
        "(started_at, ended_at, local_date, blob, sample_count) "
        "VALUES ('2026-08-11T22:00:00.000Z', '2026-08-12T06:00:00.000Z', "
        "'2026-08-11', x'00', 1)"
    )
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO heart_rate_sessions "
            "(started_at, ended_at, local_date, blob, sample_count) "
            "VALUES ('2026-08-11T22:00:00.000Z', '2026-08-12T06:00:00.000Z', "
            "'2026-08-11', x'00', 1)"
        )


def test_provenance_composite_pk(db: sqlite3.Connection) -> None:
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('heart', 'sources/heart/2026/a.csv', 'aaa')"
    )
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('heart', 'sources/heart/2026/b.csv', 'bbb')"
    )
    db.execute(
        "INSERT INTO heart_rate_sessions "
        "(started_at, ended_at, local_date, blob, sample_count) "
        "VALUES ('2026-08-11T22:00:00.000Z', '2026-08-12T06:00:00.000Z', "
        "'2026-08-11', x'00', 1)"
    )
    db.execute(
        "INSERT INTO heart_rate_session_sources (session_id, source_file_id, sample_count) "
        "VALUES (1, 1, 5)"
    )
    # Same (session_id, source_file_id) pair must be rejected.
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO heart_rate_session_sources "
            "(session_id, source_file_id, sample_count) VALUES (1, 1, 99)"
        )
    # A different source_file_id for the same session is allowed (many-to-many).
    db.execute(
        "INSERT INTO heart_rate_session_sources (session_id, source_file_id, sample_count) "
        "VALUES (1, 2, 3)"
    )


def test_index_exists(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='index' "
        "AND name='idx_heart_rate_sessions_started_at'"
    ).fetchall()
    assert len(rows) == 1
