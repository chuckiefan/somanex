# 0001 — SQLite as the Store, with external Source Files

## Status

Accepted

## Context

somanex is single-user, local-first, and ingests multiple data sources
(cycling/running `.fit` files, AutoSleep CSV, HeartWatch exports, ResMed
CPAP data, Boohee images). We need a store that is zero-admin, ships inside
a single Python process, and can hold several years of multi-source data
without operational burden.

Estimated volume per user over a few years: roughly 1–10 GB, dominated by
high-frequency Activity Streams (GPS/HR at 1 Hz). SQLite handles this
comfortably — its practical ceiling is well above tens of GB and billions of
rows per table. The real risks are write concurrency (not an issue here:
single MCP Server process) and heavy analytical queries over long time
ranges (acceptable; can be addressed by pre-aggregation or DuckDB later).

## Decision

- Use **SQLite (WAL mode)** as the Store for all structured, queryable data.
- Keep **Source Files** (`.fit`, `.json`, images) on the local filesystem,
  verbatim. Only the structured parse result is written to SQLite.
- Ingest is idempotent: the same Source File re-ingested reproduces the same
  stored state.

## Considered Options

- **DuckDB** — columnar, strong OLAP, also single-file. Rejected for now
  because write transactions and simple single-row lookups (the common MCP
  query path) are SQLite's strength; revisit if analytical load grows.
- **Postgres** — rejected for a local-first single-user system; mismatched
  operational cost.

## Consequences

- Zero install/admin friction — one file, one process.
- Migration path is clear if we outgrow SQLite: swap to **DuckDB** for
  analysis-heavy workloads, or **Postgres** if the system ever becomes
  multi-user / service-oriented.
- High-frequency raw Streams are stored as MessagePack BLOBs in SQLite, but
  the original Source Files remain on disk, so a full re-parse is always
  possible without data loss.
