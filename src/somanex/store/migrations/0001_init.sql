-- somanex schema, migration 0001: init
--
-- Establishes the cross-source backbone: sources, source files, and the
-- activity/stream tables that the .fit ingest path writes into. Per-source
-- tables for sleep / cpap / body will land in their own later migrations
-- as those ingest paths are implemented.
--
-- Conventions:
--   * Timestamps are ISO-8601 UTC strings (Q16).
--   * High-frequency Streams are stored as MessagePack BLOBs plus a
--     Stream Summary for fast queries (Q12).
--   * Source File paths are stored relative to the workspace (ADR-0003).

-- Registry of every ingested Source File. Idempotency key is sha256 (ADR-0001).
CREATE TABLE IF NOT EXISTS source_files (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    source_type   TEXT    NOT NULL,           -- 'fit' | 'heart' | 'sleep' | 'cpap' | 'body' | ...
    path          TEXT    NOT NULL,           -- relative to workspace
    sha256        TEXT    NOT NULL UNIQUE,    -- content hash; idempotency key
    ingested_at   TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

-- One recorded Activity from a .fit file (ride / run / walk).
CREATE TABLE IF NOT EXISTS activities (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    source_file_id INTEGER NOT NULL REFERENCES source_files(id),
    sport         TEXT,                       -- 'cycling' | 'running' | 'walking' | ...
    started_at    TEXT    NOT NULL,           -- ISO-8601 UTC
    duration_s    INTEGER,                    -- total elapsed seconds
    total_distance_m REAL
);

-- A single high-frequency Stream within an Activity (GPS / power / HR / cadence).
CREATE TABLE IF NOT EXISTS streams (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    activity_id   INTEGER NOT NULL REFERENCES activities(id),
    field         TEXT    NOT NULL,           -- 'gps' | 'power' | 'heart_rate' | 'cadence' | ...
    blob          BLOB    NOT NULL            -- MessagePack-encoded (ts, value) samples (Q12)
);

-- Pre-aggregated, query-friendly view of a Stream (Q12).
CREATE TABLE IF NOT EXISTS stream_summaries (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    stream_id     INTEGER NOT NULL UNIQUE REFERENCES streams(id),
    -- Common statistics; nullable where not applicable (e.g. GPS has no mean "value").
    value_mean    REAL,
    value_max     REAL,
    value_min     REAL,
    sample_count  INTEGER
);
