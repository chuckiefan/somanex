-- CPAP Session storage (ADR-0010).
-- One row per natural day (workspace timezone, Q16), assembled by merging all
-- PLD and EVE segments from that night's YYYYMMDD/ SD-card directory.
-- Idempotent via source_files.sha256; last-write-wins per ADR-0008 precedent.

CREATE TABLE IF NOT EXISTS cpap_sessions (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,

    -- Night identity and timing
    session_date        TEXT    NOT NULL,          -- 'YYYY-MM-DD', local tz (Q16)
    started_at          TEXT,                       -- ISO-8601 UTC, earliest segment start
    ended_at            TEXT,                       -- ISO-8601 UTC, latest segment end
    usage_minutes       INTEGER,                    -- sum of segment durations, device-on-mask time

    -- Apnea events (computed from EVE annotations across all segments)
    ahi                 REAL,                       -- events/hour = total_event_count / (usage_minutes/60)
    obstructive_count   INTEGER,
    central_count       INTEGER,
    hypopnea_count      INTEGER,
    total_event_count   INTEGER,                    -- obstructive + central + hypopnea

    -- Pressure (from PLD MaskPress.2s and Press.2s, in cmH2O)
    pressure_set        REAL,                       -- device-set baseline (mode of MaskPress)
    pressure_p95        REAL,                       -- 95th percentile of MaskPress
    pressure_max        REAL,
    epr_pressure        REAL,                       -- median of EprPress.2s

    -- Leak (from PLD Leak.2s, in L/s)
    leak_median         REAL,
    leak_p95            REAL,
    leak_max            REAL,

    -- Respiratory context (from PLD, used by analyze for corroborating signals)
    resp_rate_median    REAL,                       -- breaths/min
    tidal_vol_median    REAL,                       -- L
    minute_vent_median  REAL,                       -- L/min
    snore_count         INTEGER,                    -- PLD samples where Snore.2s > threshold
    flow_limit_p95      REAL,                       -- 95th percentile of FlowLim.2s

    updated_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),

    UNIQUE(session_date)                            -- one row per natural day
);

CREATE TABLE IF NOT EXISTS cpap_session_sources (
    session_id      INTEGER NOT NULL REFERENCES cpap_sessions(id) ON DELETE CASCADE,
    source_file_id  INTEGER NOT NULL REFERENCES source_files(id),
    ingested_at     TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    PRIMARY KEY (session_id, source_file_id)
);

CREATE INDEX IF NOT EXISTS idx_cpap_sessions_date ON cpap_sessions(session_date);
