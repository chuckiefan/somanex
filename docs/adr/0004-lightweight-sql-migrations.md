# 0004 — Lightweight hand-written SQL migrations

## Status

Accepted

## Context

The Store schema (SQLite for now) will evolve — new tables for new Source
types, new columns, refined constraints. We need a way to apply schema
changes deterministically across existing workspaces without losing data,
and without pulling in heavy tooling.

## Decision

Use **hand-written, sequentially-numbered SQL migration files**:

```
src/somanex/store/migrations/
├── 0001_init.sql
├── 0002_<next_source>.sql   # number assigned at implementation time
└── ...
```

Migration numbers are assigned in implementation order, not ADR order; ADRs
reserve numbers via their Schema section notes.

- A `schema_migrations` table in the DB records which migrations have been
  applied (id + applied timestamp).
- `somanex init-db` (run by `somanex init`) applies all pending migrations
  in order, in a transaction.
- Each migration is forward-only and idempotent where feasible
  (`CREATE TABLE IF NOT EXISTS`). No down-migrations.

## Considered Options

- **Alembic (SQLAlchemy migrations)** — mature, generates migration
  scaffolding, supports rollbacks. Rejected for now: we are not using an
  ORM, and Alembic pulls in SQLAlchemy + its own config/metadata model as a
  hard dependency. The cost outweighs the benefit at this stage.

## When to reconsider — the evolution path

This decision is deliberately a *stepping stone*, not a final destination.
The trigger conditions for moving to Alembic (or equivalent) are recorded
here so the migration is not forgotten as the project grows:

1. **Migration count crosses ~15–20.** At that point the manual bookkeeping
   (sequencing, dependency tracking between migrations) becomes error-prone
   and Alembic's tooling pays for itself.
2. **A schema change requires a rollback path.** Forward-only is fine while
   schema is additive; the first time we need to undo a column rename or a
   type change, hand-rolled down-migrations become a liability.
3. **Migration logic needs data transformation, not just DDL.** When
   migrations start embedding non-trivial Python/SQL data backfills,
   hand-rolled files lose to Alembic's data migrations.
4. **The Store moves off SQLite** (per ADR-0001's evolution path). Alembic
   abstracts dialect differences; hand-written SQL does not.

Until any of these fires, the lightweight approach wins on simplicity.

## Consequences

- Zero extra dependencies — migrations are plain SQL executed by the
  `sqlite3` standard library.
- Every workspace's DB self-describes its schema version, so the code can
  refuse to run against a too-new or too-old DB with a clear message.
- **The cost of this choice is tracked**: any of the four triggers above
  should prompt opening a new ADR superseding this one.
