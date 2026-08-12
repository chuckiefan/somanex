# Open design questions (Q-list)

This file is the canonical index of "Q-numbered" design decisions referenced
across `CONTEXT.md`, `AGENTS.md`, the ADRs, and the source code. Each entry
records the question, the answer somanex has adopted, and where the answer is
*authoritatively* encoded (usually an ADR or a CONTEXT.md term).

The Q-list originated as an informal design Q&A. It is preserved as a stable
citation shorthand: `Q16` is more compact than "the workspace-timezone
decision encoded in ADR-0003 and CONTEXT.md" and stays stable even when ADR
numbers shift. When citing, prefer the Q shorthand for cross-cutting
conventions and the ADR number for a specific architectural decision.

## Active decisions

### Q7 — Single CLI executable with subcommands
**Question:** How is somanex invoked — one command with subcommands, or several
binaries (one per concern)?
**Decision:** One executable (`somanex`) with subcommands for every entry
point: `init`, `init-db`, `ingest`, `ocr`, and `mcp`. The MCP client config
points at this same binary with `args: ["mcp"]`. This matches the
single-process thick-server shape of ADR-0002 — one process owns the whole
ingest → store → query → analyze pipeline.
**Authoritative source:** ADR-0002 (thick, internally-layered MCP Server); the
subcommand list is sketched in `src/somanex/cli.py`.
**Cited in:** `src/somanex/cli.py:3`

### Q12 — High-frequency Streams as MessagePack BLOBs plus Stream Summaries
**Question:** How should high-frequency Activity samples (GPS, power, heart
rate, cadence, speed, altitude) be stored — one row per sample, or
compressed?
**Decision:** Each high-frequency channel within an Activity is one row in
`streams`, with its `(timestamp, value)` samples packed into a MessagePack
BLOB in `streams.blob`. A parallel `stream_summaries` row holds
pre-aggregated statistics (mean / max / min / sample_count) for the common
query path; the BLOB is read only when full resolution is explicitly
requested. Never expand to one row per sample. GPS is a single `field='gps'`
stream with `(ts, lat, lon)` tuples, not split into separate streams.
**Authoritative source:** ADR-0001 (Store + verbatim Source Files); ADR-0009
(Activity ingest and Stream model, including GPS-as-one-stream); CONTEXT.md
"Stream", "Stream Sample", "Stream Summary"; `0001_init.sql`
(`streams.blob`, `stream_summaries`).
**Cited in:** `src/somanex/store/migrations/0001_init.sql:11`,
`src/somanex/store/migrations/0001_init.sql:38`,
`src/somanex/store/migrations/0001_init.sql:41`,
`src/somanex/ingest/fit.py:6`, `AGENTS.md:85`,
`docs/adr/0010-cpap-session-storage.md:210`

### Q13 — Query Tools: fine-grained MCP reads, one per Source domain
**Question:** What do the MCP read tools look like — a few coarse "give me
everything" calls, or many narrow ones?
**Decision:** The MCP server exposes fine-grained **Query Tools** (e.g.
`get_activity`, `get_sleep_session`, `get_cpap_session`, `get_body_measurements`,
`list_activities`), each a thin wrapper over the `query/` layer that returns
raw or lightly-processed data from a single Source domain. Interpreted insight
lives in `analyze/` (the Analysis Tools), not in the Query Tools.
**Authoritative source:** ADR-0002 (MCP handlers are thin delegations);
CONTEXT.md "Query Tool" (contrasted with "Analysis Tool"); the tool roster is
sketched as comments in `src/somanex/mcp/tools.py`.
**Cited in:** `src/somanex/mcp/tools.py:1`, `src/somanex/query/__init__.py:4`

### Q14 — MCP Resources: semi-static workspace context
**Question:** How does the LLM learn what data a workspace holds at the start
of a session, without guessing or calling tools?
**Decision:** The MCP server exposes **Resources** — semi-static context the
LLM reads directly rather than calling as a tool. The primary one is
`workspace://overview`: a markdown summary of which sources exist, the
coverage time range, per-source record counts, and last ingest timestamp,
assembled from the `source_files` table and per-domain tables.
**Authoritative source:** ADR-0002 (MCP protocol boundary); CONTEXT.md
"MCP Server"; `src/somanex/mcp/resources.py`.
**Cited in:** `src/somanex/mcp/resources.py:1`, `src/somanex/mcp/__init__.py:4`

### Q15 — CPAP analysis corroborates with Sleep and Heart Rate
**Question:** Which sources feed CPAP tuning analysis — CPAP Session data
alone, or CPAP plus corroborating signals?
**Decision:** `analyze/cpap.py` consumes CPAP Session data **plus** Sleep
Session and Heart Rate Sample as corroborating signals: sleep fragmentation
and morning resting heart rate reflect real CPAP efficacy. The output is
deterministic rule-based guidance over the user's own baseline (AHI trend,
leak volume, usage duration, pressure setting changes), not LLM judgment.
**Authoritative source:** ADR-0005 (Analysis is deterministic; explicitly
names Sleep and Heart Rate as corroborating inputs for CPAP); CONTEXT.md
"CPAP Session", "Analysis".
**Cited in:** `src/somanex/analyze/cpap.py:4`

### Q16 — Timestamps in ISO-8601 UTC; workspace timezone drives display and alignment
**Question:** How are timestamps stored and aligned across sources that each
use their own local time?
**Decision:** All timestamps are stored canonically as ISO-8601 UTC strings.
The workspace `timezone` (set in `somanex.toml`) is the single knob that
drives both human-facing display and cross-source alignment — e.g. it defines
the "natural day" boundary used to group a night's CPAP segments into one
`cpap_sessions` row (`session_date`, `'YYYY-MM-DD'` in local time). There is
no per-source timezone.
**Authoritative source:** ADR-0003 (workspace config in `somanex.toml`);
CONTEXT.md conventions (timestamps); `src/somanex/store/db.py:8-10`;
`docs/adr/0010-cpap-session-storage.md` (natural-day definition).
**Cited in:** `src/somanex/store/db.py:8`,
`src/somanex/store/migrations/0001_init.sql:9`, `AGENTS.md:82`,
`docs/adr/0010-cpap-session-storage.md:65`,
`docs/adr/0010-cpap-session-storage.md:146`,
`docs/adr/0010-cpap-session-storage.md:154`,
`docs/adr/0010-cpap-session-storage.md:263`

### Q17 — Source plug-in convention: one module + one migration + one table per Source
**Question:** How is a new Source type (Sleep, CPAP, Heart Rate, Body, or a
future diet/medication source) added to the system?
**Decision:** Each Source type is implemented as a module under
`somanex.ingest` (e.g. `ingest/fit.py`, `ingest/sleep.py`) conforming to the
`IngestSource` protocol, plus its own forward-only SQL migration that creates
its dedicated table(s). Do not build a generic `measurements` catch-all table
— future Source types stay un-designed until implemented, but this is the
reserved extension point. The ingest layer is the only writer to the Store
besides migrations.
**Authoritative source:** CONTEXT.md "Extensibility for future Source types";
ADR-0001 (per-source structured tables, idempotent ingest);
`src/somanex/ingest/base.py` (`IngestSource` protocol).
**Cited in:** `src/somanex/ingest/__init__.py:4`

### Q18 — OCR is a separate step from ingest (Body Measurement only)
**Question:** When a Source File is an image (薄荷健康 / Boohee body
composition export), does ingest parse it, or is parsing deferred?
**Decision:** For image sources, ingest is **archive-only**:
`ingest/body.py` stores the original image verbatim and records its existence
in `source_files`, but performs no parsing. Structured extraction runs in a
separate `somanex ocr` step (the `ocr/` layer), which supports re-runs and
human review, and only its verified result enters the Store. Engine selection
(Vision API vs local PaddleOCR etc.) is deferred.
**Authoritative source:** CONTEXT.md "OCR" and "Body Measurement"; ADR-0005
(separates deterministic extraction from LLM judgment); `src/somanex/ocr/__init__.py`;
`src/somanex/ingest/body.py`.
**Cited in:** `src/somanex/ingest/body.py:5`, `src/somanex/cli.py:57`,
`src/somanex/ocr/__init__.py:3`, `AGENTS.md:105`

## Reserved / unassigned

Q1–Q6, Q8, Q9, Q10, Q11 — not referenced anywhere in the current codebase.
They may have existed in the original design discussion but are not
load-bearing today. They are listed here so a future contributor does not
reuse the numbers (and so that a citation like "Q9" found in an old branch is
recognised as stale rather than re-interpreted). New questions start at Q19.

## How to add a new Q

If a new cross-cutting design question arises that doesn't fit a single ADR,
add it here as `Q19`, `Q20`, ... with the same structure: Question, Decision,
Authoritative source, Cited in. Keep the decision short — if it grows beyond
a paragraph, promote it to its own ADR and have the Q entry point at the ADR.
