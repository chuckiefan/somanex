# AGENTS.md

Workspace instructions for ZCode agents working on **somanex** — a local-first
personal health & exercise data analysis system exposed to LLMs via MCP.

## Read first

Before any non-trivial change, read:

- [`CONTEXT.md`](CONTEXT.md) — the domain glossary. All code, docs, and PRs use
  these terms (Activity, Stream, CPAP Session, Workspace, OCR, etc.). Do not
  use synonyms; if you need a new term, add it here.
- [`docs/adr/`](docs/adr) — architectural decisions and their rationale. ADRs
  0001–0005 cover the architecture (Store, server shape, workspace model,
  migrations, analysis/LLM boundary); ADRs 0006–0010 cover per-source storage
  (Heart Rate, archive layout, Sleep, Activity, CPAP). Cite the relevant ADR
  when a change touches its area.

## What this project is

Python package that ingests personal health data (`.fit` cycling/running files,
AutoSleep, HeartWatch, ResMed CPAP, 薄荷健康 body images) into a local SQLite
store, then exposes it to LLM clients (ZCode today; Codex / Claude Desktop
planned) through the Model Context Protocol. Local-first: data never leaves the
user's machine. Apache 2.0.

**Status: pre-alpha.** The Store layer (`store/db.py`, migration runner) and the
Heart Rate Sample (`ingest/heart.py`), Sleep Session (`ingest/sleep.py`),
Activity/.fit (`ingest/fit.py`, `ingest/_fit_frames.py`), and CPAP Session
(`ingest/cpap.py`, `ingest/_edf.py`) ingest layers — plus the shared
`ingest/_archive.py` and `ingest/dispatch.py` — are implemented; other sources
(Body/OCR) and the `analyze`/`query`/`mcp` layers remain documented stubs.

## Commands

```bash
uv sync --group dev          # install runtime + dev deps (Python 3.11 pinned)
uv run somanex --help        # the CLI: init | init-db | ingest | ocr | mcp
uv run ruff check .          # lint
uv run ruff format --check . # format check (run `ruff format .` to fix)
uv run mypy                  # type check (src/ only; strict=false)
uv run pytest                # tests + coverage
```

CI (`.github/workflows/ci.yml`) runs all four checks on push/PR — they must stay
green.

## Architecture — layer rules (ADR-0002)

Strictly downward-only layers, plus two outward-facing packages. ``ingest`` and
``ocr`` are side-feeders that write into ``store``:

```
cli / mcp  ← entry points (protocol / user boundary)
    ↓
analyze    ← deterministic health reasoning, theme-organized, cross-source
    ↓
query      ← thin reads over the Store, one module per Source domain
    ↓
store      ← SQLite (WAL) + Source File archive; the only writers are ingest/ocr
    ↑           ↑
ingest        ocr   ← parse Source Files / OCR results → Store
```

- **Layers depend only downward.** Never import `analyze` from `query`, never
  reach into `store` internals from `mcp`, etc.
- **`mcp` tool handlers are thin** — they delegate to `query` or `analyze`. No
  business logic in the protocol layer.
- **`analyze` is deterministic** (ADR-0005). Rules and statistics only. The LLM
  narrates results; it never reasons about raw measurements or makes health
  judgments. Every analyze-tool result carries `DISCLAIMER` from
  `analyze/__init__.py`.
- **ingest is idempotent** (ADR-0001): SHA256 is the dedup key. Source Files are
  archived verbatim on disk and never mutated.
- **`ocr` is a separate-step writer** (Q18): it runs via `somanex ocr` after
  `ingest` has archived an image, and writes reviewed structured results into
  the Store. Like `ingest`, it depends on `store` only — never on `query` or
  `analyze`.
- **Adding a new Source type** = a new `ingest/<name>.py` module + its own SQL
  migration + table. Do not build a generic `measurements` catch-all table
  (CONTEXT.md "Extensibility for future Source types").

## Workspace model (ADR-0003)

The current working directory **is** the workspace — no flags, no search, no
relocation. A workspace contains `somanex.toml`, `sources/`, `somanex.db`,
`logs/`. The Store path is `<cwd>/somanex.db`; `store/db.connect()` defaults to
`Path.cwd()`. Never add workspace-discovery logic or a `--workspace` flag.

## Conventions

- **Timestamps**: stored as ISO-8601 UTC strings. The workspace `timezone` (in
  `somanex.toml`) drives display and cross-source alignment (Q16).
- **High-frequency Streams** (GPS, power, HR): stored as MessagePack BLOBs in
  `streams.blob` + a parallel row in `stream_summaries` for fast queries. Do not
  expand to one row per sample (Q12).
- **Migrations** (ADR-0004): forward-only, sequentially numbered SQL files in
  `src/somanex/store/migrations/NNNN_*.sql`, tracked in `schema_migrations`.
  Never edit an applied migration — add a new one. ADR-0004 lists the four
  triggers for migrating to Alembic; until then, no ORM.
- **Style**: ruff (lint + format, line-length 100, target py311) + mypy
  (non-strict). Match the existing docstring density — modules and public
  functions have docstrings; stubs cite the relevant ADR/Q.

## Privacy — critical

Never commit real health data. `.gitignore` covers `somanex.db`, `sources/`,
`logs/`, `somanex.toml`, `*.fit`. Test fixtures (`tests/fixtures/`) must be
small, sanitized, synthetic samples.

## Known gotchas / open problems

- **GPS drift** (CONTEXT.md): bike-computer tracks have positional drift (urban
  canyons, tunnels). Raw Streams preserve samples verbatim; drift handling
  (smoothing / map-matching) belongs in `analyze`/`query`, never in ingest.
- **OCR is a separate step** (Q18): `ingest/body.py` only archives images; OCR
  runs via `somanex ocr` and writes reviewed results to the Store. Engine
  selection (Vision API vs PaddleOCR) is undecided.
- **MCP SDK wiring** (`mcp/server.py`) is a stub — `run()` raises
  `NotImplementedError`. Tool/resource registrations live in `mcp/tools.py` and
  `mcp/resources.py` as commented-out signatures awaiting the SDK integration.
