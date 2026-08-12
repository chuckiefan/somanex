# 0002 — Thick, internally-layered MCP Server

## Status

Accepted

## Context

somanex exposes a local Store and Analysis to LLM clients via MCP. The
system is single-user and single-process — there is no multi-process
coordination, no remote clients, no horizontal scaling need. We had to
decide whether the MCP Server is a thin transport over an external data
layer, or owns the whole pipeline.

## Decision

The MCP Server is **thick**: a single Python process that embeds the entire
ingest → store → query → analyze pipeline, and owns the SQLite connection.
Internally it is **strictly layered**:

```
MCP tools/resources  ← protocol boundary (what LLM clients see)
        ↓
analyze              ← derived insight (training load, CPAP tuning)
        ↓
query                ← read access to the Store
        ↓
store                ← SQLite + Source File archive
        ↑           ↑
ingest         ocr   ← parse Source Files / OCR results → Store (idempotent)
```

Layers depend only downward. MCP tool handlers are thin wrappers over the
analyze/query layer; no business logic lives in the protocol layer. ``ocr``
shares the same dependency rule as ``ingest`` — it writes to ``store`` only,
as a separate-step sibling of ingest (Q18).

## Considered Options

- **Thin server** — MCP Server as pure transport over a separate data
  service. Rejected: adds inter-process complexity for no benefit in a
  single-user local system.
- **Multi-server** (one MCP Server per data source). Rejected at this stage:
  cross-source analysis (the project's headline goal) wants a single unified
  Store and query layer. Revisit only if a source's lifecycle diverges
  sharply.

## Consequences

- One process, one config, one log — simplest possible deployment for users.
- The internal layering keeps a future split (e.g. extracting ingest into a
  separate CLI/worker) cheap if needed.
- Cross-client portability (ZCode today; Codex / Claude Desktop later) is a
  matter of "point the client at the same server" — the thick server is
  client-agnostic by construction.
