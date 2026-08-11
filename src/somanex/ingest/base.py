"""Source plug-in convention.

Every Source type (Activity, Sleep Session, CPAP Session, Body Measurement,
and future diet / medication sources) implements this protocol. Adding a new
source = a new module under :mod:`somanex.ingest` plus its own migration —
no generic ``measurements`` catch-all table (see CONTEXT.md, "Extensibility
for future Source types").

This is the *reserved* extension point; concrete method signatures will be
finalized when the first source is fully implemented.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class IngestSource(Protocol):
    """Contract for a Source type parser.

    Implementations parse an archived Source File into structured records
    and write them to the Store. Ingest is idempotent (ADR-0001): the same
    file content (SHA256) re-ingested reproduces the same stored state.
    """

    #: Short stable identifier, e.g. ``"fit"``, ``"sleep"``, ``"cpap"``.
    source_type: str

    def parse(self, file_path: str) -> object:
        """Parse one Source File into structured records.

        Args:
            file_path: Absolute path to the archived Source File.

        Returns:
            Structured records to be written to the Store. The concrete
            return type will be defined per source during implementation.
        """
        ...
