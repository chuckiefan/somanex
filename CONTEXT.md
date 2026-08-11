# somanex

A local-first system for ingesting personal health and exercise data from
multiple sources, storing it in a structured queryable form, and exposing it
to large language models (via MCP) for integrated analysis — training-load
insights, CPAP titration guidance, and more.

## Language

**Activity**:
A single recorded exercise session from a bike computer or Strava export (ride, run, walk), originally captured as a `.fit` file. One Activity produces one or more Streams.
_Avoid_: workout, session, record, exercise

**Stream**:
A single high-frequency channel of measurements sampled over the duration of an Activity (e.g. GPS track, power, heart rate, cadence). Streams are the raw material for analysis.
_Avoid_: channel, series, signal, track

**Sleep Session**:
One night's sleep as exported from AutoSleep, comprising timing, stages, and quality metrics.
_Avoid_: night, sleep record, sleep entry

**CPAP Session**:
One night's use of the ResMed AirSense 10 device, comprising usage minutes, events (AHI, leaks), and settings (pressure).
_Avoid_: breathing session, machine record

**Body Measurement**:
A point-in-time measurement of body composition / dimensions (weight, body fat, circumference), originally exported from 薄荷健康 (Boohee) as images and requiring OCR to become structured.
_Avoid_: body stat, measurement, metric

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
