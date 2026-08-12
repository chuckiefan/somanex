# 0009 — Activity ingest and Stream model

## Status

Accepted

## Context

Activity is the third Source type designed (after Heart Rate Sample, ADR-0006,
and Sleep Session, ADR-0008). Unlike the first two, its core tables —
`activities`, `streams`, `stream_summaries` — already exist in `0001_init.sql`.
This ADR records the ingest design decisions driven by analyzing 53 real `.fit`
files from two device classes.

**Two device classes, analyzed from `sample_datas/fit/`:**

| | Apple Watch (via Strava) | Magene C606Pro |
| --- | --- | --- |
| Files | 46 (`*_hike.fit`, `*_ride.fit`) | 7 (`MAGENE_C606Pro_*.fit`) |
| manufacturer | `strava` | `magene` |
| sports | cycling, running, walking | cycling |
| record fields (9) | timestamp, heart_rate, position_lat/long, distance, speed/enhanced_speed, altitude/enhanced_altitude, gps_accuracy | — |
| record fields (13) | — | all Apple Watch fields + cadence, temperature, grade, calories |
| per-record power | absent | absent (power only at lap-level `avg_power`/`max_power`) |

**No cross-file overlap.** Each `.fit` is generated once by the device; SHA256
dedup (ADR-0001) handles re-ingesting the same file. The user records with one
device at a time (no watch + bike-computer double-recording), so the existing
`activities.source_file_id NOT NULL` 1:1 relationship holds — no provenance
link table needed (unlike ADR-0006 / ADR-0008).

## Decision

### 1. Stream granularity: one row per field, GPS as a single stream

Each Activity produces multiple `streams` rows, one per field. The existing
`streams(activity_id, field, blob)` schema is retained as-is. GPS is stored as
a single `field='gps'` stream with `(ts, lat, lon)` tuples in the BLOB — not
split into `position_lat` / `position_long` streams, because lat/lon are an
atomic pair at each timestamp and splitting them risks temporal desync.

### 2. Which record fields become Streams

Seven fields become Streams; three do not:

| record field | Stream? | reasoning |
| --- | --- | --- |
| `heart_rate` | ✅ | core high-frequency signal |
| `position_lat` + `position_long` | ✅ `gps` | core, merged |
| `speed` / `enhanced_speed` | ✅ | high-frequency |
| `altitude` / `enhanced_altitude` | ✅ | high-frequency |
| `cadence` | ✅ (Magene only) | high-frequency, nullable for Apple Watch |
| `temperature` | ✅ (Magene only) | high-frequency, nullable |
| `grade` | ✅ (Magene only) | high-frequency, nullable |
| `distance` | ❌ | monotonic cumulative; derivable from GPS + time |
| `calories` | ❌ | cumulative; use `session.total_calories` instead |
| `gps_accuracy` | ❌ | metadata, not a measurement signal |

Streams that only exist for one device class (cadence, temperature, grade) are
simply absent for Activities from the other class — no null-placeholder rows.

### 3. `enhanced_*` fields preferred

FIT 2.0 widened-precision fields (`enhanced_speed`, `enhanced_altitude`) are
preferred when present; ingest falls back to the non-enhanced variant
(`speed`, `altitude`) otherwise. Both are never stored for the same physical
quantity.

### 4. `activities` table extended with session-level aggregates (migration `0004`)

The `.fit` `session` message carries aggregate metrics that are *primary
measurements* (not cross-session derived statistics like the 7-day averages
rejected in ADR-0008). These belong on the `activities` row:

```sql
-- migration 0004_activity_extensions.sql
ALTER TABLE activities ADD COLUMN total_ascent_m       REAL;
ALTER TABLE activities ADD COLUMN total_descent_m      REAL;
ALTER TABLE activities ADD COLUMN total_calories       INTEGER;
ALTER TABLE activities ADD COLUMN avg_heart_rate       INTEGER;
ALTER TABLE activities ADD COLUMN max_heart_rate       INTEGER;
ALTER TABLE activities ADD COLUMN avg_speed_ms         REAL;
ALTER TABLE activities ADD COLUMN max_speed_ms         REAL;
ALTER TABLE activities ADD COLUMN total_moving_time_s  INTEGER;
ALTER TABLE activities ADD COLUMN avg_cadence_rpm      INTEGER;  -- Magene only
ALTER TABLE activities ADD COLUMN max_cadence_rpm      INTEGER;  -- Magene only
```

All nullable: Apple Watch exports lack cadence and calories, so those columns
are null for Apple Watch Activities. This mirrors ADR-0008's principle —
*source-native aggregates are stored; cross-session derived statistics are not*.

## Schema (migration `0004_activity_extensions.sql`)

Note: migration `0004_activity_extensions.sql` is reserved by this ADR
(migration numbers follow ADR order: 0006→0002, 0008→0003, 0009→0004,
0010→0005). The `.sql` file is created when this source is implemented; it does
not yet exist on disk.

The `ALTER TABLE` statements above. The existing `activities` / `streams` /
`stream_summaries` tables from `0001_init.sql` are otherwise unchanged.

## Considered Options

- **Store `distance` and `calories` as Streams.** Rejected: both are
  monotonically cumulative within an Activity; storing per-second values wastes
  space and duplicates what GPS-derived distance and session-level calories
  already provide.
- **Split GPS into `position_lat` / `position_long` streams.** Rejected: lat/lon
  are atomic at each timestamp; separate streams risk desync and complicate
  route reconstruction.
- **Add a provenance link table** (`activity_sources`). Rejected: `.fit` files
  are generated once per device with no re-export drift (unlike HeartWatch /
  AutoSleep CSVs); SHA256 dedup suffices, and 1:1 `source_file_id` is correct.
- **Store `gps_accuracy` as a Stream.** Rejected: it is metadata about signal
  quality, not a measurement signal; if needed for drift analysis
  (CONTEXT.md "GPS drift"), it can be aggregated to the Activity level at
  ingest time.
- **Wait for a device that records per-second power before designing the
  `power` Stream.** Confirmed: neither observed device class has per-record
  power. The `streams.field` TEXT column can accept `'power'` in the future
  with no schema change.

## Consequences

- `ingest/fit.py` will produce 4–7 Streams per Activity depending on device
  class (Apple Watch: heart_rate, gps, speed, altitude; Magene: those +
  cadence, temperature, grade).
- Activities from Apple Watch will have null `avg_cadence_rpm` /
  `max_cadence_rpm` / `total_calories`; queries must tolerate this.
- `stream_summaries` rows for GPS will have null `value_mean/min/max` (no
  meaningful average latitude) but a populated `sample_count`.
- The per-second power question is deferred: if a future device (e.g. Garmin
  Edge with power meter) records per-record power, ingest adds a `field='power'`
  stream with no schema migration needed — the `field` column is open-ended
  TEXT.
- Migration `0001` (init) already created the Activity tables; migration
  `0004` only adds nullable columns, so existing data (if any) survives
  untouched.
