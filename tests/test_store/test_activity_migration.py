"""Tests for the activities extension migration (ADR-0009)."""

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


def _column_info(conn: sqlite3.Connection, table: str, col: str) -> sqlite3.Row | None:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return next((r for r in rows if r["name"] == col), None)


@pytest.mark.parametrize(
    "column",
    [
        "total_ascent_m",
        "total_descent_m",
        "total_calories",
        "avg_heart_rate",
        "max_heart_rate",
        "avg_speed_ms",
        "max_speed_ms",
        "total_moving_time_s",
        "avg_cadence_rpm",
        "max_cadence_rpm",
    ],
)
def test_migration_adds_column_to_activities(db: sqlite3.Connection, column: str) -> None:
    assert _column_info(db, "activities", column) is not None


@pytest.mark.parametrize(
    "column",
    [
        "total_ascent_m",
        "total_descent_m",
        "total_calories",
        "avg_cadence_rpm",
        "max_cadence_rpm",
    ],
)
def test_new_columns_are_nullable(db: sqlite3.Connection, column: str) -> None:
    # Insert a source_file + activities row with only the NOT NULL columns.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('fit', 'sources/fit/2026/x.fit', 'abc')"
    )
    # activities requires: source_file_id, started_at (NOT NULL from 0001).
    db.execute(
        "INSERT INTO activities (source_file_id, started_at) VALUES (1, '2026-08-12T10:00:00.000Z')"
    )
    db.commit()
    row = db.execute("SELECT * FROM activities WHERE id = 1").fetchone()
    assert row[column] is None  # no NOT NULL violation, column default is NULL


def test_migration_preserves_existing_activities_row(db: sqlite3.Connection) -> None:
    # An activities row written with only the 0001 columns survives the 0004 ALTER.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('fit', 'sources/fit/2026/y.fit', 'def')"
    )
    db.execute(
        "INSERT INTO activities (source_file_id, sport, started_at, duration_s, total_distance_m) "
        "VALUES (1, 'cycling', '2026-08-12T10:00:00.000Z', 3600, 25000.0)"
    )
    db.commit()
    row = db.execute("SELECT * FROM activities WHERE id = 1").fetchone()
    assert row["sport"] == "cycling"
    assert row["duration_s"] == 3600
    assert row["total_distance_m"] == 25000.0
    # New columns are NULL for this pre-existing row.
    assert row["total_calories"] is None
    assert row["avg_cadence_rpm"] is None


def test_migration_does_not_touch_streams_tables(db: sqlite3.Connection) -> None:
    # streams / stream_summaries schema is unchanged by 0004.
    s_cols = {r["name"] for r in db.execute("PRAGMA table_info(streams)").fetchall()}
    ss_cols = {r["name"] for r in db.execute("PRAGMA table_info(stream_summaries)").fetchall()}
    assert s_cols == {"id", "activity_id", "field", "blob"}
    assert ss_cols == {"id", "stream_id", "value_mean", "value_max", "value_min", "sample_count"}
