"""Route ``somanex ingest <path>`` to the right source module.

Heart Rate (.csv under heart/) is wired here. CPAP (EDF directories) is a
parallel source; its branch raises ``NotImplementedError`` until the CPAP plan
lands. Other sources (fit, sleep, body) likewise stub out.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfo


def _looks_like_heartwatch_csv(path: Path) -> bool:
    """A path is a HeartWatch CSV if it ends in .csv and lives under a heart/ dir
    or is a .csv the user pointed at directly. Real format validation happens in
    ``parse_heartwatch_csv`` (header check); this is just a routing hint.
    """
    return path.is_file() and path.suffix.lower() == ".csv"


def _ingest_heart_tree(
    root: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    from somanex.ingest.heart import ingest_file

    total = 0
    for csv_path in sorted(root.rglob("*.csv")):
        total += ingest_file(csv_path, conn, workspace, local_tz)
    return total


def dispatch(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int:
    """Route ``path`` to the appropriate ingest module; return sessions ingested.

    Heart Rate: a single ``.csv`` or a directory containing CSVs.
    CPAP: a ``YYYYMMDD/`` directory of EDF files (not yet implemented here).
    """
    # Single CSV file → Heart Rate.
    if path.is_file() and _looks_like_heartwatch_csv(path):
        from somanex.ingest.heart import ingest_file

        return ingest_file(path, conn, workspace, local_tz)

    # Directory containing CSVs → Heart Rate (walk recursively).
    if path.is_dir() and any(path.rglob("*.csv")):
        return _ingest_heart_tree(path, conn, workspace, local_tz)

    # CPAP and other sources: not wired by this plan.
    if path.is_dir() and (any(path.glob("*.edf")) or any(path.rglob("*.edf"))):
        raise NotImplementedError("CPAP ingest is implemented by the CPAP plan.")

    return 0
