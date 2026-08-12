"""Tests for the sleep_sessions migration (ADR-0008)."""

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


def test_migration_creates_sleep_sessions_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='sleep_sessions'"
    ).fetchall()
    assert len(rows) == 1


def test_migration_creates_sleep_session_sources_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='sleep_session_sources'"
    ).fetchall()
    assert len(rows) == 1


def test_night_id_is_unique(db: sqlite3.Connection) -> None:
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
            "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
        )


def test_rem_and_deep_are_nullable(db: sqlite3.Connection) -> None:
    # A night exported before Sleep Stages was enabled has NULL rem/deep (ADR-0008 §1).
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time, rem_duration_s, "
        "deep_duration_s, sleep_hrv, spo2_mean) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z', "
        "NULL, NULL, NULL, NULL)"
    )
    row = db.execute(
        "SELECT rem_duration_s FROM sleep_sessions WHERE night_id='2026-08-11'"
    ).fetchone()
    assert row["rem_duration_s"] is None


def test_provenance_fk_blocks_session_delete_while_linked(db: sqlite3.Connection) -> None:
    # ADR-0008's schema declares `session_id ... REFERENCES sleep_sessions(id)`
    # with NO ON DELETE CASCADE clause. So deleting a session that still has a
    # provenance link raises IntegrityError (FK violation), rather than cascading.
    # The ingest path never deletes sessions, so this does not block normal use;
    # the test documents the schema contract. PRAGMA foreign_keys=ON is set by
    # store.db.connect(), so this constraint is enforced.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('sleep', 'sources/sleep/2026/x.csv', 'abc')"
    )
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
    )
    db.execute("INSERT INTO sleep_session_sources (session_id, source_file_id) VALUES (1, 1)")
    with pytest.raises(sqlite3.IntegrityError):
        db.execute("DELETE FROM sleep_sessions WHERE id = 1")


def test_provenance_primary_key_blocks_duplicate_link(db: sqlite3.Connection) -> None:
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('sleep', 'sources/sleep/2026/x.csv', 'abc')"
    )
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
    )
    db.execute("INSERT INTO sleep_session_sources (session_id, source_file_id) VALUES (1, 1)")
    # Re-linking the same (session, source_file) pair must violate the PK.
    with pytest.raises(sqlite3.IntegrityError):
        db.execute("INSERT INTO sleep_session_sources (session_id, source_file_id) VALUES (1, 1)")
