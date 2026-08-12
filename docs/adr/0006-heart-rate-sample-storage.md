# 0006 — Heart Rate Sample storage model

## Status

Accepted

## Context

Heart Rate Sample is the sixth Source type (see CONTEXT.md): continuous Apple
Watch heart rate exported via HeartWatch, covering daily-wear, sleep-period, and
ambulatory readings — distinct from the `heart_rate` Stream embedded in a `.fit`
Activity (bike-computer recorded). ADR-0005 names sleep-period HR and morning
resting HR as corroborating signals for CPAP analysis, so this source must be
queryable by time range and category.

Real HeartWatch CSV exports (analyzed from `sample_datas/heart/`) show:

- 11-column CSV: ISO timestamp with `+08:00` tz, bpm, four boolean category flags
  (睡眠/静息/步行/锻炼), a `类型` label with 7 distinct values
  (提高的 / 高静息心率 / 静息心率 / 脂肪燃烧 / 热身·健康 / 健身 / 低心率),
  and two columns unused in our sample.
- Non-periodic sampling: 95% of inter-sample gaps are ≤ 15 minutes; < 1% exceed
  15 minutes. The 15-minute boundary cleanly separates normal wear from
  charge/off-wear gaps.
- The same calendar date appears across multiple CSV files (daily exports plus
  occasional multi-day or multi-month exports). Different files have different
  SHA256 but overlapping timestamps.

## Decision

Heart Rate Sample gets its own table, `heart_rate_sessions`, following the
per-source-table convention (CONTEXT.md "Extensibility"). The model has four
pillars:

### 1. One session = one continuous wear segment (≤ 15 min gap)

A Heart Rate Sample **session** is a maximal run of samples where every adjacent
pair is ≤ 15 minutes apart. Sampling gaps > 15 minutes break the session. This
threshold is empirical: 95% of real gaps fall under it, and it aligns with the
physical boundary between "wearing" and "charging / off-wrist".

Sessions are **not** split by calendar day. A sleep segment crossing midnight
stays in one session. "Which calendar day does this belong to?" is a question
for the analyze layer, not the store layer — see ADR-0005 on layer separation.

### 2. MessagePack BLOB + inline summary, same as Activity Streams

Per CONTEXT.md "Stream Sample", high-frequency signals are stored as a
MessagePack BLOB per session, not one row per sample. The BLOB holds
`[(ts_iso_utc, bpm, category), ...]`. Summary statistics (mean/min/max bpm,
sample count) live in the **same row** rather than a separate summary table,
because Heart Rate Sample has a single channel (bpm) — a 1:1 split into two
tables would be over-engineering. This differs from Activity's
`streams` / `stream_summaries` 1:N relationship, where one activity has
multiple channels (GPS / power / HR / cadence).

### 3. Cross-file dedup by timestamp

Multiple HeartWatch CSVs frequently cover overlapping date ranges. SHA256
dedup (ADR-0001) only catches re-ingesting the *same* file; it cannot catch
*different* files with overlapping content. Therefore samples are deduplicated
by timestamp at ingest time: if the same `(ISO timestamp)` appears across
multiple ingested files, only one copy is kept in any session's BLOB
(last-write-wins by ingest order). This means a single session's samples may
originate from multiple source files.

### 4. Provenance via many-to-many link table

Because of cross-file dedup, a session cannot point at a single `source_file_id`
the way `activities` does. Instead, `heart_rate_session_sources` records which
source files contributed samples (and how many) to each session. This preserves
full traceability — the original CSVs remain on disk and re-parseable
(ADR-0001) — without forcing a false 1:1 relationship.

## Schema (migration `0002_heart_rate_sample.sql`)

Note: the migration filename `0002_heart_rate_sample.sql` is reserved by this
ADR per the convention that migration numbers follow ADR design order
(0006→0002, 0008→0003, 0009→0004, 0010→0005). The `.sql` file itself is created
when this source is implemented; it does not yet exist on disk.

```sql
CREATE TABLE heart_rate_sessions (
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

CREATE TABLE heart_rate_session_sources (
    session_id      INTEGER NOT NULL REFERENCES heart_rate_sessions(id),
    source_file_id  INTEGER NOT NULL REFERENCES source_files(id),
    sample_count    INTEGER NOT NULL,  -- samples kept from this file after dedup
    PRIMARY KEY (session_id, source_file_id)
);
```

## Considered Options

- **One row per sample** (`heart_rate_samples(ts, bpm, ...)`). Rejected: directly
  violates CONTEXT.md "Stream Sample" — high-frequency HR must use BLOB.
- **Reuse the `streams` table** (activity-bound, with nullable `activity_id`).
  Rejected: pollutes Activity's semantics and mixes two Source types in one
  table, breaking the per-source-table convention.
- **Natural-day session split** (one session per local calendar day). Rejected:
  physically splits cross-midnight sleep into two sessions, forcing the store
  layer to take a position on "which day does this sleep belong to" — a medical
  convention that belongs in analyze, not store. The `local_date` column gives
  the cheap day-filtering benefit without the split.
- **Keep `source_file_id` NOT NULL on the session.** Rejected under cross-file
  dedup: a session's samples legitimately come from multiple files, and picking
  one as "primary" would misrepresent provenance.
- **Separate `heart_rate_session_summaries` table.** Rejected: 1:1 with the
  session row, so folding summary into the session row is simpler with no loss.

## Consequences

- Heart Rate Sample is queryable both by time range (cross-source alignment,
  ADR-0005 corroborating signals) and by local calendar day (`local_date`).
- The 15-minute threshold is tunable in `ingest/heart.py` if future data shows
  it mis-splits; changing it triggers a re-ingest, not a schema change.
- Cross-file dedup means re-ingesting a freshly exported CSV that overlaps
  existing data will update existing sessions (not create duplicates). This is
  the intended behavior — HeartWatch exports are not append-only.
- This is the first source with a many-to-many provenance table. Future sources
  whose exports overlap (AutoSleep multi-day exports, ResMed batch exports) may
  adopt the same pattern; that decision is deferred to each source's design.
