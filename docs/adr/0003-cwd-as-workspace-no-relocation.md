# 0003 — Current working directory is the workspace; no relocation

## Status

Accepted

## Context

somanex needs a place to put the SQLite database, ingested Source Files,
and logs. Two natural choices: a single global location per user
(e.g. `~/.somanex/`), or a workspace co-located with wherever the user
runs the tool. The project's nature — personal health data, possibly
multiple isolated datasets (self / family / shared machine), strong desire
for portability and backup — argued against a single global location.

## Decision

**The current working directory is the workspace.** Whatever directory the
user runs `somanex` (or the MCP Server) from is treated as the workspace
root. The expected layout inside a workspace:

```
<cwd>/
├── somanex.toml          # marker + config (presence = this is a workspace)
├── sources/              # Source Files, organized by type
│   ├── fit/
│   ├── sleep/
│   ├── cpap/
│   └── ...
├── somanex.db            # the Store (SQLite, WAL)
└── logs/
```

- `somanex init` creates this layout in the current directory.
- The MCP Server is started with `somanex mcp` from inside the workspace
  directory (or the MCP client config sets the working directory).
- **No relocation.** A workspace is not designed to be moved after creation.
  If a user needs a workspace elsewhere, they create a new one and re-ingest.
- **No upward search, no `--workspace` flag.** The current directory *is*
  the workspace — full stop. This keeps discovery trivial and the mental
  model simple.

## Considered Options

- **Global location (`~/.somanex/`)** — zero-config on first run, but hides
  data from the user, makes backup/migration non-obvious, and provides no
  natural isolation between multiple datasets.
- **Relocatable workspace (relative paths in DB)** — allows moving a
  workspace after creation. Rejected: adds complexity (path resolution
  everywhere) for a benefit that does not pay off in practice. Re-ingesting
  Source Files is cheap and the files themselves stay on disk.

## Consequences

- Multiple workspaces are trivially isolated — just use different
  directories. Multi-MCP setups (one workspace per client) work for free.
- Backup is "copy the folder." Migration to a new machine is "copy the
  folder + re-ingest if paths matter."
- **Future database portability is preserved by configuration.** When/if
  the Store moves to MySQL/Postgres, the connection target (host, dbname)
  moves into `somanex.toml`; the "one workspace = one dataset" model is
  unchanged, just expressed as a DB name instead of a file path. This is
  the explicit evolution path — no architectural rewrite needed.
- The `.gitignore` of the *project repo* is irrelevant to workspaces
  (workspaces live wherever the user puts them, outside the repo). Project
  documentation must make clear that health data must never be committed.
