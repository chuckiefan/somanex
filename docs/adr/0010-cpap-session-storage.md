# 0010 — CPAP Session storage model

## Status

Accepted

## Context

CPAP Session is the fourth Source type designed, after Heart Rate Sample
(ADR-0006), Source File archive layout (ADR-0007), Sleep Session (ADR-0008),
and Activity (ADR-0009). The data — analyzed from `sample_datas/cpap/` — has a
shape unlike any of the prior sources: **one night is split across multiple
small binary EDF files**, not a single CSV/JSON export.

### The ResMed AirSense 10 SD-card export

Each `YYYYMMDD/` directory contains up to five EDF file types, paired with
`.crc` checksum sidecars, all sharing a `YYYYMMDD_HHMMSS_<CODE>` filename
prefix where `<CODE>` identifies the file's role:

| Code | EDF variant | pyedflib reads? | Carries |
|------|-------------|-----------------|---------|
| **PLD** | EDF C (continuous) | ✅ | 0.5 Hz derived signals: `MaskPress`, `Press`, `EprPress`, `Leak`, `RespRate`, `TidVol`, `MinVent`, `Snore`, `FlowLim` |
| **BRP** | EDF C | ✅ | 25 Hz raw waveforms: `Flow`, `Press` (large; ~1–2 MB/night) |
| **SAD** | EDF C | ✅ (but uninteresting) | 1 Hz `Pulse` + `SpO2` placeholders |
| **EVE** | EDF+D (discontinuous) | ❌ — pyedflib refuses | Time-stamped apnea event annotations (EDF+ TAL format) |
| **CSL** | EDF+D | ❌ | Compliance/settings annotations (sparse in observed samples) |

Empirical findings from the observed 216-night corpus (2025-12 → 2026-08):

- **AHI is not stored as a scalar anywhere on the SD card.** It must be
  computed from EVE event annotations (`Obstructive Apnea`, `Central Apnea`,
  `Hypopnea`) divided by device usage hours.
- **Usage minutes, pressure, and leak all live in PLD's 0.5 Hz derived
  signals** — not in SAD (which is the misleadingly named "Summary" file). The
  real per-night summary is *derived* from PLD at ingest time.
- **SAD is effectively empty on this device** — `Pulse` and `SpO2` are all
  `-1` (no pulse oximeter attached). The data would become meaningful only if
  the user adds a ResMed PulseOx accessory; until then SAD carries no
  parseable signal beyond CRC.
- **A "night" is not always one EDF file**. A single `YYYYMMDD/` directory can
  contain multiple record segments — e.g. `20260811/` has segments starting
  at 22:26, 23:33, 01:57 (next day), and 11:50, representing an evening nap,
  the main overnight session, and a morning machine report. These segments
  must be merged into one logical CPAP Session per CONTEXT.md's "one night's
  use of the device" definition.
- **EVE and CSL are EDF+D** (the EDF+ discontinuous variant). `pyedflib`
  refuses them with `OSError: The file is discontinuous and cannot be read`.
  EVE's payload is the standard EDF+ Time-stamped Annotation List (TAL):
  `+<onset_sec>.<duration_sec>.<event_text>` records, parseable with a small
  hand-written regex (~30 lines).
- **The 8-minute files in `20251223/` are an artifact of first device
  power-on** (factory placeholder); they are not representative. Real nightly
  PLD files range from 4 KB to 174 KB and cover 0.25–5.3 hours per segment.

This source's overlap characteristics mirror Heart Rate (ADR-0006) and Sleep
(ADR-0008): re-copying the SD card re-exports the same historical files, so
ingest must be idempotent by SHA256 and tolerate re-ingestion of the same
night. The provenance link-table pattern established by those ADRs applies
directly.

## Decision

CPAP Session gets its own `cpap_sessions` table, **one row per natural day**
(defined by the workspace timezone, Q16), assembled by merging all PLD and
EVE segments from that day's `YYYYMMDD/` directory. The model has four
pillars:

### 1. Per-source table, one row per natural day

A single `cpap_sessions` row holds the merged nightly summary — timing,
usage, apnea events, pressure, leak, and respiratory context — across all of
that night's record segments. The natural-day key (`session_date`,
`'YYYY-MM-DD'` in workspace local time) is `UNIQUE`: re-ingesting the same
night overwrites the existing row (last-write-wins, per ADR-0008 precedent).

The choice of *natural day* (rather than *sleep night*, e.g. noon-to-noon)
follows from how the SD card organizes files into `YYYYMMDD/` directories:
the directory date already reflects the calendar day the device attributes
the session to. A session spanning midnight keeps the date of its earliest
segment's local timestamp, which matches the device's own labeling.

### 2. Parse PLD via pyedflib; parse EVE via a hand-written TAL reader

PLD files are EDF C and read cleanly with `pyedflib`. The nine derived signals
(`MaskPress.2s`, `Press.2s`, `EprPress.2s`, `Leak.2s`, `RespRate.2s`,
`TidVol.2s`, `MinVent.2s`, `Snore.2s`, `FlowLim.2s`) are pooled across all of
the night's PLD segments and reduced to medians / 95th percentiles / maxima
at ingest time.

EVE and CSL files are EDF+D and refused by `pyedflib`. They are read by a
small hand-written parser that skips the EDF header (256 + N×256 bytes) and
extracts EDF+ TAL records from the data region with a regex of the form
`\+(\d+)\.(\d+)\.([^\x14\x00]+)`. Only event types recognized by CONTEXT.md
(Obstructive Apnea, Central Apnea, Hypopnea) count toward `total_event_count`
and AHI; Snore is tracked separately as a count (see pillar 3).

BRP, SAD, and CSL are **archived verbatim** (per ADR-0001/0007) but **not
parsed**: BRP's 25 Hz raw waveforms carry no information beyond what PLD's
derived signals already provide for nightly summary; SAD's Pulse/SpO2 are
empty placeholders on this device; CSL is sparse. Keeping the parser narrow
reduces complexity and avoids speculative generalization (CONTEXT.md
"Extensibility").

### 3. Store raw measurements and computed AHI; do not store re-derivable statistics

The table stores:

- **Per-segment-pooled measurements** from PLD (pressure, leak, respiratory
  rates, tidal volume, minute ventilation, flow limitation), reduced to
  distributional summaries (median / 95th percentile / max / mode).
- **Event counts** from EVE: `obstructive_count`, `central_count`,
  `hypopnea_count`, `total_event_count`.
- **AHI** = `total_event_count / (usage_minutes / 60)`, computed once at
  ingest time. AHI is stored as a scalar rather than recomputed at query time
  because it is an *event-derived fact* (events are explicit annotations, not
  inferred), not a *statistical inference* about the user's baseline. The
  `analyze/` layer (ADR-0005) takes the AHI time series and computes trends
  (30-day median, change-point detection), never recomputing AHI from events.

`snore_count` is stored as the number of PLD samples where `Snore.2s` exceeds
a fixed threshold (implementation-defined, initially `> 0.1` per ResMed's own
reporting convention). Snore is a continuous magnitude in PLD, not an
annotated event in EVE, so it is *not* included in `total_event_count` or
AHI. This keeps AHI semantically aligned with the apnea–hypopnea events the
clinician's report names.

### 4. Cross-file idempotency via SHA256, last-write-wins via provenance link table

File-level idempotency is provided by `source_files.sha256` (ADR-0001):
re-archiving an unchanged EDF is a no-op. Night-level idempotency is provided
by `INSERT … ON CONFLICT(session_date) DO UPDATE` on `cpap_sessions`
(last-write-wins, matching ADR-0008). A `cpap_session_sources` link table —
identical in shape to `sleep_session_sources` — records which `source_files`
contributed to each night, so any overwriting ingest remains traceable.

The provenance rows use `INSERT … ON CONFLICT(session_id, source_file_id) DO
NOTHING` rather than `DELETE`-then-`INSERT`: each source-file→night link keeps
its original `ingested_at` across re-ingests (better traceability), and a file
that no longer appears in the directory retains its historical link rather than
being erased. `cpap_session_sources` is therefore an append-only history of
every file that ever contributed to a night, not strictly the current
directory's set; downstream `query`/`analyze` consumers must read it
accordingly. This matches the ADR-0008 (Sleep) implementation, which made the
same choice for the same reason.

## Schema (migration `0005_cpap_sessions.sql`)

```sql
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
```

The migration is forward-only and uses `CREATE TABLE IF NOT EXISTS` per
ADR-0004. It is numbered `0005` following the convention that migration numbers
track ADR design order — ADR-0006 → `0002_heart_rate_sample.sql`,
ADR-0008 → `0003_sleep_session.sql`, ADR-0009 → `0004_activity_extensions.sql`,
and this ADR-0010 → `0005_cpap_sessions.sql`. The `.sql` file itself is created
at implementation time and does not yet exist on disk; the number is reserved
here so per-source migrations land in a stable, predictable sequence.

## Considered Options

- **Storing raw BRP waveforms as MessagePack BLOBs** (the `streams` /
  `stream_summaries` pattern from ADR-0001/Q12, used by Activity in
  ADR-0009). Rejected: BRP's 25 Hz `Flow` and `Press` signals carry no
  information beyond PLD's derived signals for nightly-summary purposes, and
  the volume (~1–2 MB/night × 216 nights ≈ 0.5 GB) is not justified by any
  current analyze need. CONTEXT.md's CPAP Session definition names only
  "usage minutes, events (AHI, leaks), and settings (pressure)" — all of
  which are available without BRP. A future `cpap_streams` table can be added
  if detailed event-replay analysis becomes a real requirement (YAGNI).
- **Segment-per-row storage** (one `cpap_segments` row per EDF record segment,
  with a SQL view aggregating to a night). Rejected: violates CONTEXT.md's
  "one night = one CPAP Session" definition and pushes aggregation complexity
  into every `query/` and `analyze/` consumer. Segment-level detail is
  recoverable from the archived source files if ever needed.
- **Recomputing AHI in `analyze/`** by storing raw event rows and computing
  `events/hour` at query time. Rejected: the events are explicit EDF+
  annotations (a fact), not inferred signal classifications; AHI is therefore
  an ingest-time computation, not statistical reasoning about a baseline.
  Storing it as a scalar aligns with `query/cpap.py`'s
  `get_cpap_session(date: str)` signature and lets `analyze/` treat the AHI
  sequence as an input time series. A separate `cpap_events` sub-table would
  also violate "store raw measurements only" by persisting per-event rows the
  clinician's report does not name individually.
- **Single-table design with a `raw_meta` JSON column.** Rejected: breaks the
  provenance link-table pattern that ADR-0006 and ADR-0008 established for
  cross-file-overlapping sources, and makes historical overwrites
  un-investigable.
- **Pure hand-written EDF parser** (no `pyedflib` dependency). Rejected:
  PLD's nine scaled signals require correct `physical_min/max` /
  `digital_min/max` scaling per the EDF spec; `pyedflib` already handles this
  correctly for EDF C. A hand-written parser for PLD would duplicate
  well-tested logic. The hand-written code is limited to EDF+ TAL parsing,
  which `pyedflib` cannot do at all (discontinuous files), keeping the new
  code minimal and focused.

## Consequences

- `cpap_sessions` is queryable as a flat one-row-per-night table — no version
  filtering needed for normal reads, matching the pattern of Sleep Session
  (ADR-0008).
- All metric columns are nullable: a night with PLD but no EVE produces NULL
  `ahi` / event counts; a night with only BRP/SAD (no parseable signals)
  produces no `cpap_sessions` row at all, though its source files are still
  archived.
- BRP, SAD, and CSL raw files remain on disk under
  `sources/cpap/<YYYY>/<original_filename>` (ADR-0007). Any future need for
  raw-waveform analysis, pulse-oximetry support, or device-setting history
  can be met by extending the parser and adding columns via a new migration
  (ADR-0004), without rewriting this one.
- AHI is computed once at ingest and stored as a scalar. The `analyze/` layer
  (ADR-0005) treats the AHI sequence as an input time series and computes
  trends, never recomputing AHI from events.
- Cross-source analysis (ADR-0005 corroborating signals) works by aligning
  `cpap_sessions.session_date` with `sleep_sessions.night_id` and Heart Rate
  by timestamp range — all keyed off the workspace timezone (Q16).
- This is the third source (after ADR-0006 and ADR-0008) to adopt the
  many-to-many provenance link-table pattern, reinforcing it as the standard
  for sources whose exports overlap across files.

## Open questions (deferred to implementation)

- **Snore threshold.** `snore_count` counts PLD `Snore.2s` samples exceeding
  a fixed cutoff; the cutoff is initially `0.1` (ResMed's reporting
  convention) and will be revisited once real distributions are observed.
- **`pressure_set` derivation.** Defined as the mode of `MaskPress.2s`;
  implementation may fall back to the device's set pressure from the EDF
  header if mode computation is unstable.
- **Two-digit EDF year.** EDF headers encode year as two digits
  (`'25'`/`'26'`); the parser assumes the 2000s (`'20' + yy`) and does not
  handle 1900s dates, which do not occur in this corpus.
- **`analyze/cpap.py`, `query/cpap.py`, and MCP tool wiring.** Explicitly out
  of scope for this ADR; they are the subject of future work and consume the
  schema defined here.
