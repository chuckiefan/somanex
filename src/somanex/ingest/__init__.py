"""Ingest layer: parse Source Files into the Store (idempotent).

Each Source type is a module under :mod:`somanex.ingest` that exposes a
module-level entry point consumed by :mod:`somanex.ingest.dispatch` (the only
caller). There is no ``IngestSource`` class/Protocol — sources are plain
modules, not plug-in objects (CONTEXT.md "Extensibility for future Source
types" is satisfied by "a new module + its own migration + table").

Entry-point conventions (dispatch normalizes the two return shapes):

* ``ingest_file(path, conn, workspace, local_tz) -> int`` — single-file sources
  (``heart``, ``sleep``). Returns the **count** of sessions/nights written.
* ``ingest_file(path, conn, workspace) -> int`` — ``fit`` (Activity timestamps
  are already absolute UTC, so no ``local_tz``). Returns the new
  ``activities.id`` (**0 = SHA256-dedup no-op**); dispatch counts ``id > 0``.
* ``ingest_night(date_dir, conn, workspace, local_tz) -> int`` — ``cpap``, whose
  unit is one ``YYYYMMDD/`` directory rather than one file. Returns the
  ``cpap_sessions.id`` (**0 = no PLD segment**); dispatch counts ``id > 0``.

The return-value split (id vs count) reflects the data model: a ``.fit`` /
CPAP-night is one row, while one Heart/Sleep CSV yields many rows. The layer is
the only writer to the Store besides migrations.
"""
