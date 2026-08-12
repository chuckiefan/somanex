# 0008 — Sleep Session storage model

## Status

Accepted

## Context

Sleep Session is the second Source type designed after Heart Rate Sample
(ADR-0006). AutoSleep's History CSV export — analyzed from
`sample_datas/sleep/` — has a fundamentally different shape from HeartWatch:

- **One row per night** (not high-frequency samples). A year of data is ~365
  rows, not tens of thousands.
- **36 columns**: timing (bedtime / wake), durations, efficiency, REM / deep
  sleep (when Sleep Stages mode is enabled), heart rate metrics, HRV, SpO₂,
  respiration rate, plus AutoSleep-computed "7-day average" rolling statistics
  and metadata columns.
- **Same cross-file overlap as HeartWatch**: 252 rows across 70 CSVs collapse
  to 127 unique nights; 43 nights appear in ≥ 3 files. But unlike HeartWatch's
  deterministic sensor readings, AutoSleep's analysis is **not idempotent**: the
  same night exported from different files shows drifting values (e.g.
  `深度睡眠` differing by 5+ minutes between a single-day and a multi-day
  export of the same night).

The `睡眠呼吸暂停` column is empty in all observed exports (old and new);
AutoSleep does not measure apnea itself — that signal comes from the ResMed
CPAP source.

## Decision

Sleep Session gets its own `sleep_sessions` table, one row per night. The model
has three pillars:

### 1. Night-level summary, not stage sequence

The table stores AutoSleep's nightly aggregate metrics — durations, efficiency,
REM / deep sleep totals, heart rate, HRV, SpO₂, respiration. It does **not**
model per-stage intervals (`02:14–02:47 deep`, etc.) because the CSV does not
provide them. The raw actigraphy signal and stage breakdowns live only in the
AutoSleep app's UI, behind a password-protected research export not available
to individual users. Designing a `sleep_stages` sub-table for data we cannot
ingest would be speculative (CONTEXT.md "Extensibility": do not design for
future sources concretely).

REM and deep-sleep columns are nullable: exports produced before enabling Sleep
Stages mode lack these values.

### 2. Store raw measurements only; drop AutoSleep's derived statistics

All nine "7-day average" columns (`7日平均睡眠时间`, `7日平均效率`, etc.) are
**not stored**. These are AutoSleep's own rolling-window computations; storing
them would duplicate what the `analyze/` layer computes (ADR-0005: "Statistical
layers compare against the user's own baseline") and risk conflicting
definitions of the 7-day window. Derived statistics are computed at query
time, never persisted from the source.

Similarly dropped: the redundant Chinese date columns (derivable from
`bedtime`), the `时间段` / `选项卡` / `备注` metadata columns (empty in all
observed samples), and `睡眠呼吸暂停` (empty — AutoSleep does not measure it).

### 3. Cross-file dedup by night + provenance link table

The same night appears across multiple CSVs (single-day, multi-day, and
large-range exports). Dedup key is the `ISO8601` column — AutoSleep's
per-night identifier.

**Unlike Heart Rate Sample's timestamp-level dedup, Sleep Session dedup faces
value drift**: the same night's metrics differ across files because AutoSleep's
analysis is non-idempotent. Strategy:

- `sleep_sessions` keeps **one row per night**, with **last-write-wins**
  semantics on re-ingest: re-ingesting a night from a newer CSV overwrites the
  stored row.
- `sleep_session_sources(session_id, source_file_id, ingested_at)` records
  every source file that has ever contributed a given night, preserving full
  provenance. If a later ingest overwrites the main row, the prior source's
  record stays in the link table, and the original CSV remains verbatim in
  `sources/` (ADR-0007) for re-parsing.

This mirrors ADR-0006's `heart_rate_session_sources` pattern, but without
`sample_count` — Sleep Session dedup is night-level (whole-row replace), not
sample-level (merge).

## Schema (migration `0003_sleep_session.sql`)

Note: migration `0003_sleep_session.sql` is reserved by this ADR (migration
numbers follow ADR order: 0006→0002, 0008→0003, 0009→0004, 0010→0005). The
`.sql` file is created when this source is implemented; it does not yet exist
on disk.

```sql
CREATE TABLE sleep_sessions (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    night_id            TEXT    NOT NULL UNIQUE,  -- AutoSleep ISO8601 value
    bedtime             TEXT    NOT NULL,         -- ISO-8601 UTC
    wake_time           TEXT    NOT NULL,         -- ISO-8601 UTC
    sleep_duration_s    INTEGER,                  -- seconds (was 睡眠时间)
    awake_duration_s    INTEGER,                  -- seconds (was 清醒时间)
    sleep_latency_s     INTEGER,                  -- seconds (was 入睡时间)
    efficiency_pct      REAL,                     -- was 效率
    rem_duration_s      INTEGER,                  -- seconds, nullable (was 快速动眼)
    deep_duration_s     INTEGER,                  -- seconds, nullable (was 深度睡眠)
    sleep_hr_mean       REAL,                     -- bpm (was 睡眠心跳数)
    waking_hr           REAL,                     -- bpm (was 起床心跳数)
    daytime_hr_mean     REAL,                     -- bpm (was 日心跳数)
    hrv                 INTEGER,                  -- ms (was 心率变异)
    sleep_hrv           INTEGER,                  -- ms, nullable (was 睡眠心率变异)
    spo2_mean           REAL,                     -- %, nullable (was 平均血氧饱和度)
    spo2_min            REAL,                     -- %, nullable
    spo2_max            REAL,                     -- %, nullable
    resp_rate_mean      REAL,                     -- breaths/min, nullable (was 平均呼吸)
    resp_rate_min       REAL,                     -- nullable
    resp_rate_max       REAL,                     -- nullable
    updated_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE sleep_session_sources (
    session_id      INTEGER NOT NULL REFERENCES sleep_sessions(id),
    source_file_id  INTEGER NOT NULL REFERENCES source_files(id),
    ingested_at     TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    PRIMARY KEY (session_id, source_file_id)
);
```

## Considered Options

- **Per-stage interval storage** (`sleep_stages` sub-table). Rejected: AutoSleep
  History CSV provides only night-level totals, not stage intervals. Designing
  for unavailable data violates "do not design future sources concretely"
  (CONTEXT.md).
- **Store AutoSleep's 7-day averages.** Rejected: duplicates `analyze/` layer
  responsibility (ADR-0005); risks conflicting window definitions; derived
  statistics should be computed, not persisted.
- **Keep all versions of a night (multi-row, `ingested_at`-versioned).**
  Rejected: breaks the clean one-row-per-night model; every query would need a
  `WHERE ingested_at = MAX(...)` filter. The provenance link table preserves
  history without polluting the main row.
- **First-write-wins** (ignore re-ingests). Rejected: would miss corrected
  values when the user re-exports after enabling Sleep Stages (REM / deep
  sleep appearing where they were previously null).

## Consequences

- `sleep_sessions` is queryable as a flat one-row-per-night table — no version
  filtering needed for normal reads.
- Sleep Sessions written before Sleep Stages was enabled have null
  `rem_duration_s` / `deep_duration_s`; queries must tolerate this.
- Cross-file value drift is absorbed by last-write-wins; the provenance table
  guarantees traceability if a bad overwrite needs investigation.
- No `apnea` field is stored — CPAP analysis will pull apnea / AHI from the
  ResMed source via time-range alignment (ADR-0005 corroborating signals),
  not from AutoSleep.
- This is the second source adopting the many-to-many provenance pattern
  (after Heart Rate Sample, ADR-0006). The pattern is emerging as the standard
  for sources whose exports overlap across files.
