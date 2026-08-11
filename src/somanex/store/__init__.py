"""Store layer: SQLite (WAL) + on-disk Source File archive (ADR-0001).

The single source of truth for all queryable data. This package owns the
DB connection, schema migrations, and read/write helpers. Other layers
(ingest, query, analyze) go through here — never raw ``sqlite3`` calls.
"""
