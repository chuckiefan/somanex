"""Route ``somanex ingest <path>`` to the right source module.

Activity (``.fit``) is routed by distinct extension — no collision with the
CSV branches below:

* a single ``.fit`` file -> Activity, or
* a directory containing ``.fit`` files -> Activity (recursive ``.fit`` walk).
  ``ingest.fit.ingest_file`` returns the new ``activities.id`` (0 = no-op for a
  SHA256-deduped file); dispatch counts only successful (``id > 0``) ingests.

Sleep (AutoSleep) is OPT-IN by name so it does not swallow Heart Rate CSVs:

* a single ``.csv`` whose filename contains ``autosleep`` (e.g.
  ``AutoSleep-导出-20260811.csv``) -> Sleep, or
* a directory whose path has any component containing ``sleep`` (e.g.
  ``.../sleep/`` or ``.../sleep_root/``) -> Sleep (recursive ``.csv`` walk).

Heart Rate (``.csv``) remains the DEFAULT for any other CSV file or CSV
directory. CPAP (EDF) routes by its distinct ``YYYYMMDD/`` directory layout —
a single ``.edf`` file, a ``YYYYMMDD/`` directory, or a parent of them
(ADR-0010). Other sources (body) remain stubs. See ADR-0009 (Activity),
ADR-0008 (Sleep), ADR-0006 (Heart Rate), ADR-0010 (CPAP).
"""

from __future__ import annotations

import re
import sqlite3
import sys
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


# CPAP (EDF) routing helpers (ADR-0010). ResMed exports one ``YYYYMMDD/``
# directory per night, holding ``<date>_<time>_<CODE>.edf`` files (PLD/EVE
# parsed; BRP/SAD/CSL archived only) plus ``.crc`` sidecars.
_CPAP_DATE_DIR_RE = re.compile(r"^\d{8}$")


def _is_cpap_date_dir(path: Path) -> bool:
    """A CPAP per-night directory is named ``YYYYMMDD`` (ResMed SD-card layout)."""
    return path.is_dir() and _CPAP_DATE_DIR_RE.match(path.name) is not None


def _has_edf_files(path: Path) -> bool:
    """True if ``path`` is a directory containing at least one ``.edf`` file."""
    return path.is_dir() and any(path.glob("*.edf"))


def _looks_like_cpap_tree(path: Path) -> bool:
    """A directory is a CPAP tree if it is itself a ``YYYYMMDD`` dir with EDF
    files, or it contains ``YYYYMMDD/`` subdirectories that each hold EDF files.
    """
    if _is_cpap_date_dir(path) and _has_edf_files(path):
        return True
    return path.is_dir() and any(
        _is_cpap_date_dir(sub) and _has_edf_files(sub) for sub in path.iterdir()
    )


def _warn_skip(source: str, path: Path, exc: BaseException) -> None:
    """Emit a stderr warning that one item in a batch ingest was skipped.

    A single malformed Source File must not abort an entire directory ingest:
    the tree walkers catch per-item failures so the remaining items still
    commit. The skipped file is archived (where archiving ran before the
    failure) and re-tried on the next ingest.
    """
    sys.stderr.write(f"WARNING: skipped {source} {path}: {exc}\n")


def _ingest_fit_tree(root: Path, conn: sqlite3.Connection, workspace: Path) -> int:
    """Walk ``root`` for ``.fit`` files and ingest each (ADR-0009).

    ``ingest.fit.ingest_file`` returns the new ``activities.id`` (0 = no-op for a
    SHA256-deduped file); only newly-written Activities (``id > 0``) are counted.
    A corrupt ``.fit`` is warned about and skipped rather than aborting the batch.
    """
    from somanex.ingest.fit import ingest_file

    total = 0
    for fit_path in sorted(root.rglob("*.fit")):
        try:
            aid = ingest_file(fit_path, conn, workspace)
        except Exception as exc:
            _warn_skip("Activity", fit_path, exc)
            continue
        if aid > 0:
            total += 1
    return total


def _ingest_sleep_tree(
    root: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    from somanex.ingest.sleep import ingest_file

    total = 0
    for csv_path in sorted(root.rglob("*.csv")):
        try:
            total += ingest_file(csv_path, conn, workspace, local_tz)
        except Exception as exc:
            _warn_skip("Sleep", csv_path, exc)
    return total


def _ingest_heart_tree(
    root: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    from somanex.ingest.heart import ingest_file

    total = 0
    for csv_path in sorted(root.rglob("*.csv")):
        try:
            total += ingest_file(csv_path, conn, workspace, local_tz)
        except Exception as exc:
            _warn_skip("Heart Rate", csv_path, exc)
    return total


def _ingest_cpap_nights(
    root: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Ingest CPAP nights under ``root``; return the count of sessions written.

    ``root`` may itself be a ``YYYYMMDD/`` directory (one night) or a parent of
    ``YYYYMMDD/`` subdirectories (each a night). A night whose directory has no
    PLD segment yields ``ingest_night == 0`` and is not counted. A night whose
    EDF fails to parse is warned about and skipped rather than aborting the batch.
    """
    from somanex.ingest.cpap import ingest_night

    if _is_cpap_date_dir(root) and _has_edf_files(root):
        nights = [root]
    else:
        nights = [
            sub for sub in sorted(root.iterdir()) if _is_cpap_date_dir(sub) and _has_edf_files(sub)
        ]

    count = 0
    for night in nights:
        try:
            sid = ingest_night(night, conn, workspace, local_tz)
        except Exception as exc:
            _warn_skip("CPAP", night, exc)
            continue
        if sid > 0:
            count += 1
    return count


def dispatch(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int:
    """Route ``path`` to the appropriate ingest module; return sessions ingested.

    Activity (``.fit``) is checked FIRST by distinct extension (no collision
    with the CSV branches below):
      * a single ``.fit`` file -> Activity, or
      * a directory containing ``.fit`` files -> Activity (recursive walk).
    ``ingest.fit.ingest_file`` returns the new ``activities.id`` (0 = no-op for
    a SHA256-deduped file); dispatch counts only ``id > 0`` ingests.

    Sleep (AutoSleep) is checked before the Heart Rate default so it wins:
      * a single ``.csv`` whose name contains ``autosleep`` -> Sleep, or
      * a directory with any ``sleep`` path component -> Sleep (recursive walk).

    Heart Rate: any other single ``.csv`` or a directory containing CSVs.
    CPAP: a single ``.edf`` file, a ``YYYYMMDD/`` directory, or a parent of
    such directories (ADR-0010).
    """
    # Activity (.fit): single file. Distinct extension — no routing collision
    # with the Sleep/Heart CSV branches below. Aliased import keeps the Activity
    # and Heart ``ingest_file`` symbols distinct in this scope (different
    # signatures: fit returns an id and takes no local_tz; heart takes local_tz).
    if path.is_file() and path.suffix.lower() == ".fit":
        from somanex.ingest.fit import ingest_file as fit_ingest_file

        aid = fit_ingest_file(path, conn, workspace)
        return 1 if aid > 0 else 0

    # Activity (.fit): directory -> walk recursively.
    if path.is_dir() and any(path.rglob("*.fit")):
        return _ingest_fit_tree(path, conn, workspace)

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

    # Directory containing CSVs -> Heart Rate (walk recursively). Guard against
    # a CPAP tree that happens to contain a stray CSV: a recognized CPAP tree
    # (YYYYMMDD/ dirs with EDF) must still route to CPAP, not Heart.
    if path.is_dir() and any(path.rglob("*.csv")) and not _looks_like_cpap_tree(path):
        return _ingest_heart_tree(path, conn, workspace, local_tz)

    # CPAP (EDF): distinct extension / ``YYYYMMDD/`` directory layout — no
    # collision with the .fit / .csv branches above. A single ``.edf`` file
    # routes via its parent directory (treated as the night directory; the
    # parent need not be named YYYYMMDD); a directory that looks like a CPAP
    # tree walks its ``YYYYMMDD/`` subdirs.
    if path.is_file() and path.suffix.lower() == ".edf":
        from somanex.ingest.cpap import ingest_night

        sid = ingest_night(path.parent, conn, workspace, local_tz)
        return 1 if sid > 0 else 0
    if _looks_like_cpap_tree(path):
        return _ingest_cpap_nights(path, conn, workspace, local_tz)

    return 0
