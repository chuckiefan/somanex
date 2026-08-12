"""Route ``somanex ingest <path>`` to the right source module.

Sleep (AutoSleep) is OPT-IN by name so it does not swallow Heart Rate CSVs:

* a single ``.csv`` whose filename contains ``autosleep`` (e.g.
  ``AutoSleep-导出-20260811.csv``) -> Sleep, or
* a directory whose path has any component containing ``sleep`` (e.g.
  ``.../sleep/`` or ``.../sleep_root/``) -> Sleep (recursive ``.csv`` walk).

Heart Rate (``.csv``) remains the DEFAULT for any other CSV file or CSV
directory. CPAP (EDF directories) is a parallel source; its branch raises
``NotImplementedError`` until the CPAP plan lands. Other sources (fit, body)
likewise stub out. See ADR-0008 (Sleep) and ADR-0006 (Heart Rate).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfo


def _looks_like_autosleep_csv(path: Path) -> bool:
    """An AutoSleep export CSV: a ``.csv`` file whose name contains ``autosleep``
    (e.g. ``AutoSleep-导出-20260811.csv``). Real header validation happens in
    ``parse_autosleep_csv``; this is just a routing hint so Sleep CSVs are not
    routed to the Heart Rate default.
    """
    return path.is_file() and path.suffix.lower() == ".csv" and "autosleep" in path.name.lower()


def _is_sleep_dir(path: Path) -> bool:
    """A directory is a Sleep tree if any path component contains ``sleep``
    (e.g. ``.../sleep/``, ``.../sleep_root/``). Opt-in by name; non-sleep
    directories fall through to the Heart Rate default.
    """
    return path.is_dir() and any("sleep" in part.lower() for part in path.parts)


def _looks_like_heartwatch_csv(path: Path) -> bool:
    """A path is a HeartWatch CSV if it ends in .csv and lives under a heart/ dir
    or is a .csv the user pointed at directly. Real format validation happens in
    ``parse_heartwatch_csv`` (header check); this is just a routing hint.
    """
    return path.is_file() and path.suffix.lower() == ".csv"


def _ingest_sleep_tree(
    root: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    from somanex.ingest.sleep import ingest_file

    total = 0
    for csv_path in sorted(root.rglob("*.csv")):
        total += ingest_file(csv_path, conn, workspace, local_tz)
    return total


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

    Sleep (AutoSleep) is checked FIRST so it wins over the Heart Rate default:
      * a single ``.csv`` whose name contains ``autosleep`` -> Sleep, or
      * a directory with any ``sleep`` path component -> Sleep (recursive walk).

    Heart Rate: any other single ``.csv`` or a directory containing CSVs.
    CPAP: a directory of EDF files (not yet implemented here).
    """
    # Sleep opt-in: single AutoSleep-named CSV. Aliased import keeps the Sleep
    # and Heart ``ingest_file`` symbols distinct in this scope (different
    # signatures); the Heart Rate default branch below imports heart's version.
    if path.is_file() and _looks_like_autosleep_csv(path):
        from somanex.ingest.sleep import ingest_file as sleep_ingest_file

        return sleep_ingest_file(path, conn, workspace, local_tz)

    # Sleep opt-in: a sleep-named directory -> walk .csv recursively.
    if path.is_dir() and _is_sleep_dir(path):
        return _ingest_sleep_tree(path, conn, workspace, local_tz)

    # Single CSV file -> Heart Rate (default for bare .csv).
    if path.is_file() and _looks_like_heartwatch_csv(path):
        from somanex.ingest.heart import ingest_file

        return ingest_file(path, conn, workspace, local_tz)

    # Directory containing CSVs -> Heart Rate (walk recursively).
    if path.is_dir() and any(path.rglob("*.csv")):
        return _ingest_heart_tree(path, conn, workspace, local_tz)

    # CPAP and other sources: not wired by this plan.
    if path.is_dir() and (any(path.glob("*.edf")) or any(path.rglob("*.edf"))):
        raise NotImplementedError("CPAP ingest is implemented by the CPAP plan.")

    return 0
