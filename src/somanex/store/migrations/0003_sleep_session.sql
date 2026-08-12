-- Sleep Session storage (ADR-0008).
-- Migration numbering follows ADR order: 0006->0002, 0008->0003,
-- 0009->0004, 0010->0005 (see ADR-0008 Schema section).
--
-- Two tables:
--   sleep_sessions            — one row per night, night_id UNIQUE (last-write-wins).
--   sleep_session_sources     — many-to-many provenance (session, source_file, ingested_at).

CREATE TABLE IF NOT EXISTS sleep_sessions (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    night_id            TEXT    NOT NULL UNIQUE,
    bedtime             TEXT    NOT NULL,
    wake_time           TEXT    NOT NULL,
    sleep_duration_s    INTEGER,
    awake_duration_s    INTEGER,
    sleep_latency_s     INTEGER,
    efficiency_pct      REAL,
    rem_duration_s      INTEGER,
    deep_duration_s     INTEGER,
    sleep_hr_mean       REAL,
    waking_hr           REAL,
    daytime_hr_mean     REAL,
    hrv                 INTEGER,
    sleep_hrv           INTEGER,
    spo2_mean           REAL,
    spo2_min            REAL,
    spo2_max            REAL,
    resp_rate_mean      REAL,
    resp_rate_min       REAL,
    resp_rate_max       REAL,
    updated_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS sleep_session_sources (
    session_id      INTEGER NOT NULL REFERENCES sleep_sessions(id),
    source_file_id  INTEGER NOT NULL REFERENCES source_files(id),
    ingested_at     TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    PRIMARY KEY (session_id, source_file_id)
);
