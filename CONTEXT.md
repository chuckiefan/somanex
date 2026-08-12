# somanex

A local-first system for ingesting personal health and exercise data from
multiple sources, storing it in a structured queryable form, and exposing it
to large language models (via MCP) for integrated analysis — training-load
insights, CPAP titration guidance, and more.

## Language

**Activity**:
A single recorded exercise session from a `.fit` file — ride, run, or hike/walk. In this workspace, Activities come from two device classes: Apple Watch (exported via Strava, sports: cycling / running / walking, no external sensors) and Magene C606Pro bike computer (cycling only, with cadence / temperature / grade sensors). One Activity produces one or more Streams. One `.fit` file = one Activity (1:1); there is no cross-file overlap.
_Avoid_: workout, session, record, exercise

**Stream**:
A single high-frequency channel of measurements sampled over the duration of an Activity (e.g. GPS track, heart rate, speed, altitude, cadence, temperature, grade). Each Stream is stored as a MessagePack BLOB of `(timestamp, value)` samples under `streams.blob`, with a parallel `stream_summaries` row for fast queries. GPS is stored as one Stream with `(ts, lat, lon)` tuples, not split into separate lat/lon streams. Per-record *power* is absent from both observed device classes (Magene aggregates power at the lap level only, not in records), so `power` is not a current Stream field — it would be added if a future device records per-second power.
_Avoid_: channel, series, signal, track

**Sleep Session**:
One night's sleep as exported from AutoSleep's History CSV, comprising timing (bedtime / wake time), nightly aggregate metrics (efficiency, REM / deep-sleep duration, sleeping / waking heart rate, HRV, SpO₂, respiration rate), and provenance. A *night-level summary* — one row per night — not a stage-by-stage sequence. The raw actigraphy signal and per-stage intervals are not in this export; if needed they'd be a separate future ingest path.
_Avoid_: night, sleep record, sleep entry

**CPAP Session**:
One night's use of the ResMed AirSense 10 device, comprising usage minutes, events (AHI, leaks), and settings (pressure).
_Avoid_: breathing session, machine record

**Body Measurement**:
A point-in-time measurement of body composition / dimensions (weight, body fat, circumference), originally exported from 薄荷健康 (Boohee) as images and requiring OCR to become structured.
_Avoid_: body stat, measurement, metric

**Heart Rate Sample**:
A point-in-time heart rate reading from continuous Apple Watch monitoring, exported via HeartWatch, *not* tied to any Activity. Covers daily-wear resting heart rate, sleep-period heart rate, and other ambulatory readings. Distinct from the `heart_rate` Stream embedded in a `.fit` Activity (which is recorded by the bike computer from a chest strap / AW during exercise).
_Avoid_: heart rate record, HR point, heart data

**Source File**:
The original imported artifact on disk (`.fit`, `.json`, image) kept verbatim for re-parsing and migration. Source Files are never mutated after ingest.
_Avoid_: raw file, input file, original

**Ingest**:
The act of reading a Source File, parsing it, and writing the structured result into the store. Ingest is idempotent — re-ingesting the same Source File yields the same stored state.
_Avoid_: import, load, parse (parsing is a step within ingest)

**Store**:
The local structured database (currently SQLite) plus the on-disk Source File archive. The single source of truth for all queryable data.
_Avoid_: database, db, storage

**Analysis**:
A derived computation over the Store that produces insight rather than raw data — e.g. training-load trends, CPAP tuning recommendations, cross-source correlations.
_Avoid_: report, query (a query returns data; an Analysis returns interpretation)

**MCP Server**:
The Python process that exposes the Store and Analysis to LLM clients via the Model Context Protocol. It is a "thick" server: it owns the Store connection and embeds the ingest/query/analyze layers as internal modules.
_Avoid_: service, backend, api

**MCP Client**:
An LLM host application that connects to the MCP Server — currently ZCode; planned support for Codex, Claude Desktop, and others.
_Avoid_: host, app, frontend

**Workspace**:
A single directory that holds one complete dataset — its `somanex.toml` config, `sources/` archive, `somanex.db`, and `logs/`. The current working directory *is* the workspace; there is no flag, no search, no relocation. One workspace = one isolated dataset; multiple workspaces are just multiple directories.
_Avoid_: project, data dir, instance, profile

**Migration**:
A forward-only, sequentially-numbered SQL file under `store/migrations/` that transforms the Store schema from one version to the next. Applied in order and recorded in the `schema_migrations` table.
_Avoid_: schema change, ddl script, alembic revision

**Stream Sample**:
A single `(timestamp, value)` measurement within a Stream. High-frequency Streams (GPS, power, HR, cadence) are stored compressed as a MessagePack BLOB per Stream, not as one row per sample.
_Avoid_: point, record, tick

**Stream Summary**:
A pre-aggregated, query-friendly representation of a Stream (lap-level or fixed-window statistics: mean, max, distribution). Summaries are what most queries and analyses read; the BLOB is read only when full-resolution data is explicitly requested.
_Avoid_: aggregate, rollup, stats

**Query Tool**:
An MCP tool that returns raw or lightly-processed data from a single Source domain — e.g. `get_activity`, `get_sleep_session`. Fine-grained.
_Avoid_: read tool, getter

**Analysis Tool**:
An MCP tool that returns an interpreted result — indicators plus recommendations — computed deterministically by the `analyze/` layer, not by the LLM. Coarse-grained; returns text/structured conclusions for the LLM to narrate.
_Avoid_: insight tool, report tool

**OCR**:
The act of turning a Body Measurement image (薄荷健康 / Boohee export) into structured data. OCR is a *separate* step from ingest: ingest only archives the original image; `somanex ocr` runs recognition, allows re-runs and human review, and only its verified result enters the Store.
_Avoid_: recognition, image parse

## Known constraints

**GPS drift / track offset**: Some bike computers record GPS tracks with positional drift — city canyons, tunnels, signal loss produce samples that do not lie on the real path. Raw Streams preserve these samples verbatim (idempotent ingest, no silent correction), but the `analyze/`/`query/` layers must account for drift when computing distance/speed/route. This is an open implementation problem to solve (e.g. smoothing, map-matching, outlier filtering) — recorded here so it is not forgotten.

**Extensibility for future Source types**: Diet, medication, and other Source types are explicitly in scope for the future but deliberately *not* designed yet. The Source plug-in convention (each source = an `ingest/<name>.py` module + its own migration + table) is the reserved extension point; concrete interfaces will be decided when the first such source is implemented. Do not build a generic "measurements" catch-all table in anticipation.

**Documentation languages**: README must ship in both English and Chinese (中文) from day one to cover the expected user base. Other languages may be added later.
