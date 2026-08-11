"""Ingest: Activity data from ``.fit`` files (bike computer / Strava export).

A ``.fit`` file describes one Activity (ride / run / walk) and produces
multiple Streams (GPS, power, heart rate, cadence, ...). High-frequency
Streams are stored compressed as MessagePack BLOBs with a parallel
Stream Summary for fast queries (ADR-0001 / Q12).
"""

from __future__ import annotations


def parse(file_path: str) -> None:
    """Parse a ``.fit`` Source File into Activity + Streams + Summaries.

    TODO: implement using ``fitdecode``. Output shape and Store write path
    to be finalized alongside ``store/schema.py``.
    """
    raise NotImplementedError
