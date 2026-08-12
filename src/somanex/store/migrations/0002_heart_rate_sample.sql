-- Heart Rate Sample storage (ADR-0006).
--
-- Heart Rate Samples come from HeartWatch CSV exports (Apple Watch continuous
-- HR). They are NOT the per-Activity `heart_rate` Stream from .fit files
-- (CONTEXT.md "Heart Rate Sample").
--
-- Model (ADR-0006 Decision §1-§4):
--   * One session = maximal run of samples with every adjacent pair ≤ 15 min
--     apart. Sessions are NOT split by calendar day (cross-midnight stays one).
--   * The BLOB column holds MessagePack [(ts_iso_utc, bpm, category), ...];
--     summary stats live inline in the same row (single-channel source, unlike
--     Activity's 1:N streams/stream_summaries).
--   * Samples dedup by ISO timestamp across files (last-write-wins).
--   * Provenance is many-to-many: a session's samples may come from several
--     source files. `sample_count` is samples kept from THIS file after dedup.

CREATE TABLE IF NOT EXISTS heart_rate_sessions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at      TEXT NOT NULL,    -- ISO-8601 UTC, earliest sample in segment
    ended_at        TEXT NOT NULL,    -- ISO-8601 UTC, latest sample in segment
    local_date      TEXT NOT NULL,    -- 'YYYY-MM-DD' in workspace timezone,
                                      --   derived from started_at; lets queries
                                      --   filter by local calendar day cheaply.
                                      --   Intentionally NOT UTC.
    blob            BLOB NOT NULL,    -- MessagePack: [(ts_iso, bpm, category), ...]
    sample_count    INTEGER NOT NULL,
    bpm_mean        REAL,
    bpm_min         REAL,
    bpm_max         REAL
);

-- Re-ingest identity: the same physical wear segment (earliest-sample instant)
-- always lands in the same row, so cross-file dedup can UPSERT deterministically.
CREATE UNIQUE INDEX IF NOT EXISTS idx_heart_rate_sessions_started_at
    ON heart_rate_sessions (started_at);

CREATE TABLE IF NOT EXISTS heart_rate_session_sources (
    session_id      INTEGER NOT NULL REFERENCES heart_rate_sessions(id),
    source_file_id  INTEGER NOT NULL REFERENCES source_files(id),
    sample_count    INTEGER NOT NULL,  -- samples kept from this file after dedup
    PRIMARY KEY (session_id, source_file_id)
);
