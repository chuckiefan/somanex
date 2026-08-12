"""Source-agnostic archiving primitives (ADR-0007, ADR-0001).

Every source type archives its Source Files under
``<workspace>/sources/<source_type>/<YYYY>/<original_filename>`` with a
``_<sha256[:8]>`` collision suffix (ADR-0007). These helpers are shared across
``ingest/<name>.py`` modules; no domain logic lives here.
"""

from __future__ import annotations

import hashlib
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path


def sha256_of(path: Path) -> str:
    """Streaming SHA256 hex digest of a file."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def archive_source_file(
    src: Path, workspace: Path, source_type: str, earliest_dt: datetime
) -> Path:
    """Copy ``src`` into ``<workspace>/sources/<source_type>/<YYYY>/<name>``.

    On name collision with different content, appends ``_<sha256[:8]>`` to the
    stem (ADR-0007). Returns the path relative to ``workspace``.
    """
    year = f"{earliest_dt.year:04d}"
    dest_dir_rel = Path("sources") / source_type / year
    dest_dir = workspace / dest_dir_rel
    dest_dir.mkdir(parents=True, exist_ok=True)

    dest_rel = dest_dir_rel / src.name
    # Same name; only collide-rename if content differs.
    if (workspace / dest_rel).exists() and (workspace / dest_rel).read_bytes() != src.read_bytes():
        stem = src.stem
        digest = sha256_of(src)[:8]
        dest_rel = dest_dir_rel / f"{stem}_{digest}{src.suffix}"
    shutil.copy2(src, workspace / dest_rel)
    return dest_rel


def register_source_file(
    conn: sqlite3.Connection, source_type: str, archive_path: Path, sha256: str
) -> tuple[int, bool]:
    """Insert into ``source_files`` if SHA256 is new; return ``(id, was_new)``.

    The caller is responsible for ``conn.commit()``.
    """
    row = conn.execute("SELECT id FROM source_files WHERE sha256 = ?", (sha256,)).fetchone()
    if row is not None:
        return int(row["id"]), False
    cur = conn.execute(
        "INSERT INTO source_files (source_type, path, sha256) VALUES (?, ?, ?)",
        (source_type, str(archive_path), sha256),
    )
    # lastrowid is the new AUTOINCREMENT id; mypy types it as int | None.
    assert cur.lastrowid is not None
    return int(cur.lastrowid), True
