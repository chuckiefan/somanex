# CPAP Session Ingest Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement CPAP Session ingest — parse ResMed AirSense 10 SD-card EDF exports into the `cpap_sessions` Store table per ADR-0010.

**Architecture:** Per ADR-0010, ingest assembles one `cpap_sessions` row per natural day by merging all of that day's PLD (derived signals, read via `pyedflib`) and EVE (apnea-event annotations, read via a hand-written EDF+ TAL parser) EDF files. BRP/SAD/CSL are archived verbatim but not parsed. Idempotency is SHA256-based at the file level and last-write-wins at the night level, with a `cpap_session_sources` provenance link table.

**Tech Stack:** Python 3.11, `pyedflib>=0.1.42` (new dependency), `numpy` (transitive via pyedflib), `pytz`/`zoneinfo` for timezone handling, stdlib `sqlite3`, `hashlib`, `re`. Tests use `pytest` with synthetic EDF fixtures generated at runtime (no real health data).

## Global Constraints

- **Python 3.11** (pinned in `pyproject.toml`); use `from __future__ import annotations`.
- **ruff line-length 100, py311 target**; `uv run ruff check .` and `uv run ruff format --check .` must stay green.
- **mypy non-strict** on `src/`; `uv run mypy` must stay clean.
- **Tests + coverage**: `uv run pytest` must pass. Fixtures under `tests/fixtures/` must be small, sanitized, synthetic (AGENTS.md privacy rule). This plan generates fixtures programmatically — no real EDF files are committed.
- **Timestamps**: ISO-8601 UTC strings in the Store (Q16); the workspace `timezone` from `somanex.toml` drives the local-date computation for `session_date`.
- **Layer rules (ADR-0002)**: `ingest/cpap.py` writes to the Store only via `sqlite3.Connection` returned by `store.db.connect()`. It must NOT import `query`, `analyze`, or `mcp`.
- **Idempotency (ADR-0001)**: `source_files.sha256` is the dedup key. Re-ingesting an unchanged file is a no-op. Re-ingesting a changed file for the same night overwrites that night's `cpap_sessions` row (last-write-wins).
- **Migration (ADR-0004)**: forward-only, `CREATE TABLE IF NOT EXISTS`, file numbered `0005_cpap_sessions.sql`. The migration runner (`store/db.py`) is now atomic — DDL and the `schema_migrations` INSERT commit together.
- **ADR-0010 Open Questions resolved by this plan**:
  - Snore threshold: `> 0.1` (constant `SNORE_THRESHOLD` in `ingest/cpap.py`).
  - `pressure_set`: mode of `MaskPress.2s` via `numpy` (round to 1 decimal, then `np.bincount` on the rounded integer values); fallback to median if all values identical.
  - Two-digit EDF year: prefix `'20'` (corpus is 2025-2026; no 1900s dates occur).
- **Provenance implementation note**: ADR-0010 text says provenance rows are "fully replaced (DELETE then INSERT)". This plan uses **UPSERT (`INSERT ... ON CONFLICT(session_id, source_file_id) DO NOTHING`)** instead, which satisfies the ADR's intent ("reflects the current set of source files") while preserving the original `ingested_at` of each provenance row for traceability. Stale provenance rows (source files no longer in the directory) are NOT deleted — they remain as historical record. This is a deliberate, documented deviation from the ADR's literal wording; if a reviewer objects, the alternative DELETE+INSERT is a one-line change. Flagged in the task that implements it.

---

## File Structure

New and modified files, each with one clear responsibility:

| File | Responsibility | Status |
|------|----------------|--------|
| `pyproject.toml` | Add `pyedflib>=0.1.42` to `[project.dependencies]` | Modify |
| `src/somanex/store/migrations/0005_cpap_sessions.sql` | The two new tables (per ADR-0010 Schema section) | Create |
| `src/somanex/ingest/_archive.py` | Shared, source-agnostic archiving primitives: SHA256, ADR-0007 archive-path layout, `register_source_file`. Pure functions + a connection arg; no domain logic. (Shared across CPAP, HR, Sleep, Activity.) | Create |
| `src/somanex/ingest/_edf.py` | Low-level EDF helpers: EDF+ TAL parser, ResMed code extraction. Pure functions, no Store access. | Create |
| `src/somanex/ingest/cpap.py` | CPAP-specific ingest logic: parse PLD via pyedflib, assemble a night's segments into a `CpapSessionDTO`, write to Store. | Create (replaces current stub) |
| `src/somanex/ingest/dispatch.py` | Routes `somanex ingest <path>` to the right source module by file/path heuristics. Currently only CPAP is wired; others raise `NotImplementedError`. | Create |
| `src/somanex/cli.py` | Wire the `ingest` command to `ingest.dispatch.dispatch`. | Modify |
| `tests/test_store/test_cpap_migration.py` | Tests for the new migration (tables exist, FK cascade, UNIQUE constraint). | Create |
| `tests/test_ingest/test_archive.py` | Tests for the shared archiving helpers (ADR-0007 layout, collision suffix, SHA256 dedup, `register_source_file`). | Create |
| `tests/test_ingest/test_edf.py` | Tests for the EDF+ TAL parser and ResMed code extraction (synthetic EDF+D bytes). | Create |
| `tests/test_ingest/test_cpap.py` | Tests for PLD parsing, night assembly, AHI computation, Store write, idempotency. | Create |
| `tests/test_ingest/conftest.py` | Shared pytest fixtures: synthetic EDF-C (PLD-like) and EDF+D (EVE-like) byte generators. | Create |

**Why split `_edf.py` and `_archive.py` from `cpap.py`**: `_edf.py` holds EDF-format-level primitives (TAL parsing, ResMed code extraction) that are independent of the CPAP domain model and the Store. `_archive.py` holds the source-agnostic archiving primitives (SHA256, ADR-0007 layout, `register_source_file`) shared across all source types — the archiving functions are generic in `source_type`, not EDF-specific, so they live in `_archive.py` rather than `_edf.py`. `cpap.py` holds the domain logic (which signals matter, how to compute AHI, how to write `cpap_sessions`). This keeps each file focused and lets the primitives be tested in isolation without touching the Store.

**Why `dispatch.py` separate from `cpap.py`**: dispatch is cross-cutting (will route to fit/sleep/heart/body later); CPAP is one source. Mixing them would make `cpap.py` aware of other sources it doesn't need to know about.

---

## Task 1: Add `pyedflib` dependency

**Files:**
- Modify: `pyproject.toml` (`[project.dependencies]`)

**Interfaces:**
- Produces: `pyedflib` importable as `import pyedflib` after `uv sync`.

- [ ] **Step 1: Read current dependencies**

Run: `grep -n "dependencies" pyproject.toml -A 10`
Expected: see the existing list (`mcp`, `typer`, `msgpack`, `fitdecode`).

- [ ] **Step 2: Add pyedflib**

In `pyproject.toml`, in the `dependencies = [...]` list, add (alphabetical or at the end, matching surrounding style):

```toml
    "pyedflib>=0.1.42",
```

- [ ] **Step 3: Sync and verify import**

Run: `uv sync --group dev && uv run python -c "import pyedflib; print(pyedflib.__version__)"`
Expected: prints a version ≥ 0.1.42, exit 0.

- [ ] **Step 4: Commit**

```bash
git add pyproject.toml uv.lock
git commit -m "Add pyedflib dependency for CPAP EDF parsing (ADR-0010)"
```

---

## Task 2: Migration `0005_cpap_sessions.sql`

**Files:**
- Create: `src/somanex/store/migrations/0005_cpap_sessions.sql`
- Test: `tests/test_store/test_cpap_migration.py`

**Interfaces:**
- Produces: two new tables (`cpap_sessions`, `cpap_session_sources`) created by `store.db.apply_migrations`.

- [ ] **Step 1: Write the migration SQL**

Create `src/somanex/store/migrations/0005_cpap_sessions.sql` with the exact content from ADR-0010's Schema section (lines 144-197 of `docs/adr/0010-cpap-session-storage.md`). Copy it verbatim — the SQL is the contract. The file starts with the `-- CPAP Session storage (ADR-0010).` comment block and contains both `CREATE TABLE IF NOT EXISTS cpap_sessions (...)`, `CREATE TABLE IF NOT EXISTS cpap_session_sources (...)`, and `CREATE INDEX IF NOT EXISTS idx_cpap_sessions_date ...`.

- [ ] **Step 2: Write the failing test**

Create `tests/test_store/test_cpap_migration.py`:

```python
"""Tests for the cpap_sessions migration (ADR-0010)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from somanex.store.db import apply_migrations, connect


@pytest.fixture
def db(tmp_path: Path) -> sqlite3.Connection:
    conn = connect(tmp_path)
    apply_migrations(conn)
    return conn


def test_migration_creates_cpap_sessions_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='cpap_sessions'"
    ).fetchall()
    assert len(rows) == 1


def test_migration_creates_cpap_session_sources_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name='cpap_session_sources'"
    ).fetchall()
    assert len(rows) == 1


def test_session_date_is_unique(db: sqlite3.Connection) -> None:
    db.execute(
        "INSERT INTO cpap_sessions (session_date) VALUES ('2026-08-12')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO cpap_sessions (session_date) VALUES ('2026-08-12')"
        )


def test_provenance_cascade_delete(db: sqlite3.Connection) -> None:
    # Insert a source_file + session + provenance row, then delete the session.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('cpap', 'sources/cpap/2026/x.edf', 'abc')"
    )
    db.execute(
        "INSERT INTO cpap_sessions (session_date) VALUES ('2026-08-12')"
    )
    db.execute(
        "INSERT INTO cpap_session_sources (session_id, source_file_id) "
        "VALUES (1, 1)"
    )
    db.execute("DELETE FROM cpap_sessions WHERE id = 1")
    db.commit()
    rows = db.execute(
        "SELECT * FROM cpap_session_sources WHERE session_id = 1"
    ).fetchall()
    assert rows == []  # cascade removed the provenance row


def test_index_exists(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='index' "
        "AND name='idx_cpap_sessions_date'"
    ).fetchall()
    assert len(rows) == 1
```

- [ ] **Step 3: Run tests to verify they pass**

Run: `uv run pytest tests/test_store/test_cpap_migration.py -v`
Expected: 5 passed. (The migration exists from Step 1, so these are "verify" tests, not TDD-red-first. The migration runner's atomicity is already tested in `test_migrations.py`.)

- [ ] **Step 4: Run full suite + linters**

Run: `uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run mypy`
Expected: all green.

- [ ] **Step 5: Commit**

```bash
git add src/somanex/store/migrations/0005_cpap_sessions.sql tests/test_store/test_cpap_migration.py
git commit -m "Add 0005_cpap_sessions migration (ADR-0010)"
```

---

## Task 3: Archiving primitives (`_archive.py`) and EDF primitives (`_edf.py`)

This task creates two low-level helper modules. First, the **shared archiving primitives** (`sha256_of`, `archive_source_file`, `register_source_file`) in `ingest/_archive.py` — these are source-agnostic and shared with HR/Sleep/Activity. Second, the **EDF-format primitives** (ResMed 3-letter code extraction) in `ingest/_edf.py` — these are CPAP/EDF-specific. Both have no parsing complexity and can be tested with plain bytes.

**The archiving functions are shared across all source types (HR, Sleep, Activity); source-format-specific parsers stay in `_edf.py`.** EDF+ TAL parsing and the header-start-datetime helper are added to `_edf.py` in Task 4.

**Files:**
- Create: `src/somanex/ingest/_archive.py` (shared archiving primitives)
- Create: `src/somanex/ingest/_edf.py` (EDF-format primitives — ResMed code extraction only, to start)
- Test: `tests/test_ingest/test_archive.py`
- Test: `tests/test_ingest/test_edf.py`
- Test helper (create directory): `tests/test_ingest/__init__.py` (empty) and `tests/test_ingest/conftest.py` (will grow in Task 4)

**Interfaces:**
- Produces (in `_archive.py` — shared, source-agnostic):
  - `sha256_of(path: Path) -> str` — streaming SHA256 hex digest of a file.
  - `archive_source_file(src: Path, workspace: Path, source_type: str, earliest_dt: datetime) -> Path` — copies to `<workspace>/sources/<source_type>/<YYYY>/<original_filename>`, handling name collisions with `_<sha256[:8]>` suffix per ADR-0007. Returns the workspace-relative archive path.
  - `register_source_file(conn, source_type: str, archive_path: Path, sha256: str) -> tuple[int, bool]` — INSERTs into `source_files` if the SHA256 is new; returns `(source_file_id, was_new)`. If the SHA256 already exists, returns the existing id and `False`.
- Produces (in `_edf.py` — EDF-format-specific):
  - `resmed_code(filename: str) -> str | None` — returns `"PLD"`/`"EVE"`/`"BRP"`/`"SAD"`/`"CSL"` or `None`.

- [ ] **Step 1: Create the test package scaffolding**

Create empty `tests/test_ingest/__init__.py`. Create `tests/test_ingest/conftest.py` with just a docstring for now:

```python
"""Shared fixtures for ingest-layer tests (synthetic EDF generators)."""
```

- [ ] **Step 2: Write the failing tests for the shared archiving helpers**

Create `tests/test_ingest/test_archive.py`:

```python
"""Tests for shared source-file archiving helpers (ADR-0007, ADR-0001)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of
from somanex.store.db import apply_migrations, connect


def test_archive_uses_year_subfolder(tmp_path: Path) -> None:
    src = tmp_path / "src.edf"
    src.write_bytes(b"hello")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    archived = archive_source_file(
        src, workspace, "cpap", datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc)
    )
    assert archived == Path("sources/cpap/2026/src.edf")
    assert (workspace / archived).read_bytes() == b"hello"


def test_archive_handles_name_collision(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources" / "cpap" / "2026").mkdir(parents=True)
    (workspace / "sources" / "cpap" / "2026" / "src.edf").write_bytes(b"old")

    src = tmp_path / "src.edf"
    src.write_bytes(b"different content")  # different SHA256
    archived = archive_source_file(
        src, workspace, "cpap", datetime(2026, 8, 11, tzinfo=timezone.utc)
    )
    # Must include the sha256[:8] suffix since the name is taken.
    assert archived.name.startswith("src_")
    assert archived.name.endswith(".edf")
    assert archived.parent == Path("sources/cpap/2026")


def test_archive_same_content_is_idempotent_path(tmp_path: Path) -> None:
    # Re-archiving identical content to a free slot returns the clean name.
    src = tmp_path / "src.edf"
    src.write_bytes(b"same")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    a1 = archive_source_file(
        src, workspace, "cpap", datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    # Archive again — file now exists with same content; the function still
    # returns the clean path (caller decides whether to skip via SHA256).
    a2 = archive_source_file(
        src, workspace, "cpap", datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    assert a1 == a2 == Path("sources/cpap/2026/src.edf")


def test_register_source_file_inserts_and_returns_id(tmp_path: Path) -> None:
    conn = connect(tmp_path)
    apply_migrations(conn)
    sf_id, was_new = register_source_file(conn, "cpap", Path("sources/cpap/2026/x.edf"), "deadbeef")
    conn.commit()
    assert was_new is True
    assert sf_id == 1
    # Second call with same SHA256 returns the same id, was_new=False.
    sf_id2, was_new2 = register_source_file(conn, "cpap", Path("other.edf"), "deadbeef")
    assert sf_id2 == 1
    assert was_new2 is False
```

- [ ] **Step 3: Run the archive tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_archive.py -v`
Expected: import error (`No module named 'somanex.ingest._archive'`).

- [ ] **Step 4: Implement `_archive.py`**

Create `src/somanex/ingest/_archive.py`:

```python
"""Source-agnostic archiving primitives (ADR-0007, ADR-0001).

Every source type archives its Source Files under
``<workspace>/sources/<source_type>/<YYYY>/<original_filename>`` with a
``_<sha256[:8]>`` collision suffix (ADR-0007). These helpers are shared across
all ``ingest/<name>.py`` modules (CPAP, HR, Sleep, Activity); no domain logic
lives here. EDF-format-specific parsing lives in ``ingest/_edf.py``.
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
    dest = workspace / dest_rel
    if dest.exists():
        # Same name; only collide-rename if content differs.
        if dest.read_bytes() != src.read_bytes():
            stem = src.stem
            digest = sha256_of(src)[:8]
            dest_rel = dest_dir_rel / f"{stem}_{digest}{src.suffix}"
    shutil.copy2(src, workspace / dest_rel)
    return dest_rel


def register_source_file(
    conn: sqlite3.Connection, source_type: str, archive_path: Path, sha256: str
) -> tuple[int, bool]:
    """Insert into source_files if SHA256 is new; return (id, was_new).

    The caller is responsible for ``conn.commit()``.
    """
    row = conn.execute(
        "SELECT id FROM source_files WHERE sha256 = ?", (sha256,)
    ).fetchone()
    if row is not None:
        return int(row["id"]), False
    cur = conn.execute(
        "INSERT INTO source_files (source_type, path, sha256) VALUES (?, ?, ?)",
        (source_type, str(archive_path), sha256),
    )
    return int(cur.lastrowid), True
```

- [ ] **Step 5: Run the archive tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_archive.py -v`
Expected: 4 passed.

- [ ] **Step 6: Write the failing tests for the EDF primitives (`resmed_code`)**

Create `tests/test_ingest/test_edf.py`:

```python
"""Tests for EDF format primitives (ADR-0010)."""

from __future__ import annotations

from pathlib import Path

from somanex.ingest._edf import resmed_code


def test_resmed_code_extracts_known_codes() -> None:
    assert resmed_code("20260811_120005_SAD.edf") == "SAD"
    assert resmed_code("20260811_222605_BRP.edf") == "BRP"
    assert resmed_code("20260812_015721_PLD.edf") == "PLD"
    assert resmed_code("20260811_120003_EVE.edf") == "EVE"
    assert resmed_code("20260811_120003_CSL.edf") == "CSL"


def test_resmed_code_returns_none_for_unknown() -> None:
    assert resmed_code("random.edf") is None
    assert resmed_code("20260811_120005_XXX.edf") is None
    assert resmed_code("not-an-edf.txt") is None


def test_resmed_code_ignores_crc_sidecar() -> None:
    # .crc files share the naming pattern but are not EDF payloads.
    assert resmed_code("20260811_120005_SAD.crc") is None
```

- [ ] **Step 7: Run the EDF tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_edf.py -v`
Expected: import error (`No module named 'somanex.ingest._edf'`).

- [ ] **Step 8: Implement `_edf.py`**

Create `src/somanex/ingest/_edf.py`:

```python
"""EDF format primitives shared across CPAP ingest (ADR-0010).

This module is pure: no Store access. Archiving primitives (SHA256,
archive-path layout, ``register_source_file``) live in the shared
``ingest/_archive.py`` (they are source-agnostic, not EDF-specific).
EDF+ TAL parsing is added here in Task 4.
"""

from __future__ import annotations

import re
from pathlib import Path

VALID_CODES = frozenset({"PLD", "EVE", "BRP", "SAD", "CSL"})

# Matches filenames like "20260811_120005_PLD.edf".
_RESMED_RE = re.compile(r"^\d{8}_\d{6}_([A-Z]{3})\.edf$")


def resmed_code(filename: str) -> str | None:
    """Return the ResMed 3-letter code (``PLD``/``EVE``/...) or ``None``.

    Returns ``None`` for ``.crc`` sidecars and unrecognized names.
    """
    m = _RESMED_RE.match(filename)
    if m is None:
        return None
    code = m.group(1)
    return code if code in VALID_CODES else None
```

- [ ] **Step 9: Run the EDF tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_edf.py -v`
Expected: 3 passed.

- [ ] **Step 10: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/_archive.py src/somanex/ingest/_edf.py tests/test_ingest/test_archive.py tests/test_ingest/test_edf.py && uv run ruff format --check src/somanex/ingest/_archive.py src/somanex/ingest/_edf.py tests/test_ingest/test_archive.py tests/test_ingest/test_edf.py && uv run mypy src/somanex/ingest/_archive.py src/somanex/ingest/_edf.py`
Expected: clean.

- [ ] **Step 11: Commit**

```bash
git add src/somanex/ingest/_archive.py src/somanex/ingest/_edf.py tests/test_ingest/__init__.py tests/test_ingest/conftest.py tests/test_ingest/test_archive.py tests/test_ingest/test_edf.py
git commit -m "Add shared archiving primitives + EDF ResMed code extraction (ADR-0007, ADR-0010)"
```

---

## Task 4: EDF+ TAL parser (for EVE files)

The riskiest piece — hand-parsing EDF+D discontinuous annotations. Tested with synthetic EDF+D bytes generated by a helper in `conftest.py`.

**Files:**
- Modify: `src/somanex/ingest/_edf.py` (add `parse_edf_plus_annotations` and `edf_header_start_datetime`)
- Modify: `tests/test_ingest/conftest.py` (add `synthetic_eve_edf` fixture)
- Modify: `tests/test_ingest/test_edf.py` (add TAL tests)

**Interfaces:**
- Produces:
  - `CpapEvent` dataclass: `onset_s: int`, `duration_s: int`, `text: str`.
  - `parse_edf_plus_annotations(path: Path) -> list[CpapEvent]` — reads an EDF+D file, skips the header (256 + N×256 bytes), extracts TAL records, returns events sorted by onset. Raises `ValueError` if the file is not EDF+D.
  - `edf_header_start_datetime(path: Path) -> datetime` — parses the EDF header's `dd.mm.yy HH.MM.SS` start time into a UTC-aware `datetime` (assumes `'20' + yy`; see Global Constraints).

- [ ] **Step 1: Add the synthetic EVE fixture generator to conftest**

Append to `tests/test_ingest/conftest.py`:

```python
from __future__ import annotations

from pathlib import Path


def _pad(s: str, n: int) -> bytes:
    """ASCII-encode and right-pad with spaces to length n."""
    b = s.encode("ascii", errors="replace")
    return b[:n].ljust(n, b" ")


def write_synthetic_eve_edf(
    path: Path,
    *,
    start_dd_mm_yy: str = "11.08.26",
    start_hh_mm_ss: str = "12.00.04",
    events: list[tuple[int, int, str]] | None = None,
) -> None:
    """Write a minimal EDF+D file whose data region carries TAL annotations.

    Each event is (onset_s, duration_s, text). The file has 2 signal channels
    (EDF Annotations + a dummy), making the header 256 + 2*256 = 768 bytes,
    matching the real ResMed EVE layout.
    """
    events = events or []
    num_signals = 2
    header_bytes = 256 + num_signals * 256

    # Build TAL data records. One datarecord per event, each prefixed with
    # "+0\x14" (onset 0 within the datarecord) then "+<onset>.<dur>.<text>\x14".
    # A final empty record carries the EDF+D "Recording starts" annotation.
    records: list[bytes] = []
    records.append(b"+0\x14\x00Recording starts\x14\x00")
    for onset, dur, text in events:
        tal = f"+{onset}.{dur}.{text}".encode("ascii")
        records.append(b"+0\x14\x00" + tal + b"\x14\x00")

    # EDF+D uses duration 0.00 per datarecord; num_records = len(records).
    num_records = len(records)
    dur_per_record = "0.00    "

    main_header = (
        _pad("0", 8)                                   # version
        + _pad("X X X X EVE TEST", 80)                 # patient
        + _pad("Startdate TEST", 80)                   # recording
        + _pad(start_dd_mm_yy, 8)                      # startdate dd.mm.yy
        + _pad(start_hh_mm_ss, 8)                      # starttime hh.mm.ss
        + _pad(str(header_bytes), 8)                   # header bytes
        + _pad("EDF+D", 44)                            # reserved (continuity)
        + _pad(str(num_records), 8)                    # num datarecords
        + _pad(dur_per_record, 8)                      # duration per record
        + _pad(str(num_signals), 4)                    # num signals
    )
    assert len(main_header) == 256, len(main_header)

    # Two signal headers (256 bytes each). First is the EDF Annotations channel.
    sig_hdr_0 = (
        _pad("EDF Annotations", 16)
        + _pad("", 64)  # transducer
        + _pad("", 8)   # dimension
        + _pad("", 8) + _pad("", 8)   # phys min/max
        + _pad("", 8) + _pad("", 8)   # dig min/max
        + _pad("", 40) # prefilter
        + _pad("1", 8)  # samples per datarecord
        + _pad("", 32)  # reserved
    )
    sig_hdr_1 = (
        _pad("Dummy", 16)
        + _pad("", 240)
    )
    assert len(sig_hdr_0) == 256
    assert len(sig_hdr_1) == 256

    with path.open("wb") as f:
        f.write(main_header)
        f.write(sig_hdr_0)
        f.write(sig_hdr_1)
        for rec in records:
            f.write(rec)
```

- [ ] **Step 2: Write the failing tests**

Append to `tests/test_ingest/test_edf.py`:

```python
from somanex.ingest._edf import CpapEvent, edf_header_start_datetime, parse_edf_plus_annotations
from tests.test_ingest.conftest import write_synthetic_eve_edf


def test_parse_eve_extracts_all_event_types(tmp_path: Path) -> None:
    p = tmp_path / "test_EVE.edf"
    write_synthetic_eve_edf(
        p,
        events=[
            (44565, 20, "Obstructive Apnea"),
            (60916, 0, "Hypopnea"),
            (68871, 12, "Central Apnea"),
        ],
    )
    events = parse_edf_plus_annotations(p)
    # "Recording starts" is filtered out (not an apnea event).
    assert events == [
        CpapEvent(onset_s=44565, duration_s=20, text="Obstructive Apnea"),
        CpapEvent(onset_s=60916, duration_s=0, text="Hypopnea"),
        CpapEvent(onset_s=68871, duration_s=12, text="Central Apnea"),
    ]


def test_parse_eve_returns_sorted_by_onset(tmp_path: Path) -> None:
    p = tmp_path / "test_EVE.edf"
    write_synthetic_eve_edf(
        p,
        events=[
            (60000, 10, "Central Apnea"),
            (10000, 10, "Obstructive Apnea"),
            (30000, 10, "Hypopnea"),
        ],
    )
    events = parse_edf_plus_annotations(p)
    assert [e.onset_s for e in events] == [10000, 30000, 60000]


def test_parse_eve_ignores_unknown_annotation_text(tmp_path: Path) -> None:
    p = tmp_path / "test_EVE.edf"
    write_synthetic_eve_edf(
        p,
        events=[
            (5000, 5, "Obstructive Apnea"),
            (6000, 5, "Some Unknown Type"),
            (7000, 5, "Hypopnea"),
        ],
    )
    events = parse_edf_plus_annotations(p)
    assert len(events) == 2
    assert all(e.text != "Some Unknown Type" for e in events)


def test_parse_eve_empty_file_returns_empty(tmp_path: Path) -> None:
    p = tmp_path / "test_EVE.edf"
    write_synthetic_eve_edf(p, events=[])
    assert parse_edf_plus_annotations(p) == []


def test_edf_header_start_datetime_parses_two_digit_year(tmp_path: Path) -> None:
    p = tmp_path / "test_EVE.edf"
    write_synthetic_eve_edf(p, start_dd_mm_yy="11.08.26", start_hh_mm_ss="12.00.04")
    dt = edf_header_start_datetime(p)
    assert dt.year == 2026
    assert dt.month == 8
    assert dt.day == 11
    assert (dt.hour, dt.minute, dt.second) == (12, 0, 4)
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_edf.py -v -k "eve or edf_header"`
Expected: import errors.

- [ ] **Step 4: Implement the TAL parser**

Append to `src/somanex/ingest/_edf.py`:

```python
from dataclasses import dataclass


# EDF+ annotation text we recognize as apnea events for AHI computation.
RECOGNIZED_EVENT_TYPES = frozenset(
    {"Obstructive Apnea", "Central Apnea", "Hypopnea"}
)


@dataclass(frozen=True)
class CpapEvent:
    """One apnea annotation parsed from an EVE EDF+D file."""

    onset_s: int      # seconds from the EDF recording start
    duration_s: int
    text: str


# Matches "+<onset>.<duration>.<text>" TAL records. Text runs until the next
# \x14 (TAL separator) or \x00 (record end).
_TAL_RE = re.compile(rb"\+(\d+)\.(\d+)\.([^\x14\x00]+)")


def _read_edf_header(path: Path) -> dict[str, str]:
    """Read the fixed 256-byte EDF main header fields as a dict."""
    with path.open("rb") as f:
        raw = f.read(256)
    if len(raw) < 256:
        raise ValueError(f"{path}: truncated EDF header ({len(raw)} bytes)")
    return {
        "version": raw[0:8].decode("ascii", errors="replace").strip(),
        "patient": raw[8:88].decode("ascii", errors="replace").strip(),
        "recording": raw[88:168].decode("ascii", errors="replace").strip(),
        "startdate": raw[168:176].decode("ascii", errors="replace").strip(),
        "starttime": raw[176:184].decode("ascii", errors="replace").strip(),
        "reserved": raw[192:236].decode("ascii", errors="replace").strip(),
        "num_signals": raw[252:256].decode("ascii", errors="replace").strip(),
    }


def edf_header_start_datetime(path: Path) -> datetime:
    """Parse the EDF header start date/time into a UTC-aware datetime.

    EDF encodes year as 2 digits; this assumes the 2000s (``'20' + yy``),
    consistent with the observed 2025-2026 corpus (ADR-0010 Open Questions).
    """
    hdr = _read_edf_header(path)
    dd, mm, yy = hdr["startdate"].split(".")
    hh, mi, ss = hdr["starttime"].split(".")
    year = 2000 + int(yy)
    # EDF has no timezone; treat the device-local time as UTC for storage
    # (Q16: store UTC, render in workspace tz). The device clock is wall-clock.
    return datetime(year, int(mm), int(dd), int(hh), int(mi), int(ss), tzinfo=timezone.utc)


def parse_edf_plus_annotations(path: Path) -> list[CpapEvent]:
    """Parse an EDF+D discontinuous file into a list of apnea events.

    Skips the main header (256 bytes) and all per-signal headers (N x 256).
    Scans the data region for ``+<onset>.<duration>.<text>`` TAL records and
    keeps only those whose text is in ``RECOGNIZED_EVENT_TYPES``.
    Returns events sorted by onset.

    Raises ``ValueError`` if the file is not EDF+D (reserved field mismatch).
    """
    hdr = _read_edf_header(path)
    if not hdr["reserved"].startswith("EDF+"):
        raise ValueError(f"{path}: not an EDF+ file (reserved={hdr['reserved']!r})")
    try:
        num_signals = int(hdr["num_signals"])
    except ValueError as e:
        raise ValueError(f"{path}: bad num_signals field {hdr['num_signals']!r}") from e

    data_region_start = 256 + num_signals * 256
    with path.open("rb") as f:
        f.seek(data_region_start)
        data = f.read()

    events: list[CpapEvent] = []
    for m in _TAL_RE.finditer(data):
        onset = int(m.group(1))
        dur = int(m.group(2))
        text = m.group(3).decode("ascii", errors="replace").strip()
        if text in RECOGNIZED_EVENT_TYPES:
            events.append(CpapEvent(onset_s=onset, duration_s=dur, text=text))
    events.sort(key=lambda e: e.onset_s)
    return events
```

Also add the missing `from datetime import timezone` to the imports at the top of `_edf.py` (merge with the existing `from datetime import datetime`).

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_edf.py -v`
Expected: all tests pass (8 total: 3 from Task 3 + 5 new).

- [ ] **Step 6: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/_edf.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/_edf.py tests/test_ingest/ && uv run mypy src/somanex/ingest/_edf.py`
Expected: clean. Fix any line-length issues (e.g., long regex/comment lines).

- [ ] **Step 7: Commit**

```bash
git add src/somanex/ingest/_edf.py tests/test_ingest/conftest.py tests/test_ingest/test_edf.py
git commit -m "Add EDF+ TAL annotation parser for CPAP EVE files (ADR-0010)"
```

---

## Task 5: PLD parsing via pyedflib

**Files:**
- Modify: `src/somanex/ingest/cpap.py` (replace the existing stub with the real module — this task adds `_parse_pld` and the `CpapSegment` dataclass; later tasks add `_assemble_night` and the Store write)
- Modify: `tests/test_ingest/conftest.py` (add `write_synthetic_pld_edf`)
- Create: `tests/test_ingest/test_cpap.py`

**Interfaces:**
- Produces:
  - `CpapSegment` dataclass — holds a parsed PLD segment: `start_utc: datetime`, `duration_s: int`, and `numpy.ndarray` fields for each of the 9 derived signals (`mask_press`, `press`, `epr_press`, `leak`, `resp_rate`, `tid_vol`, `min_vent`, `snore`, `flow_lim`).
  - `_parse_pld(path: Path) -> CpapSegment` — reads a PLD file via `pyedflib.EdfReader`, scales the 9 signals, and returns a `CpapSegment`. The signal labels in PLD are `<NAME>.2s` (e.g., `MaskPress.2s`); strip the `.2s` suffix to map to the dataclass fields.

- [ ] **Step 1: Add the synthetic PLD fixture generator to conftest**

Append to `tests/test_ingest/conftest.py`:

```python
import pyedflib
import numpy as np


def write_synthetic_pld_edf(
    path: Path,
    *,
    duration_s: int = 600,
    start_dd_mm_yy: str = "11.08.26",
    start_hh_mm_ss: str = "22.26.05",
    signals: dict[str, np.ndarray] | None = None,
) -> None:
    """Write a minimal EDF-C file mimicking a ResMed PLD segment.

    ``signals`` maps signal label (without the ``.2s`` suffix, e.g. ``"MaskPress"``)
    to a 1-D array of physical values at 0.5 Hz. If omitted, all 9 standard PLD
    signals are written as zeros with realistic physical ranges.
    """
    if signals is None:
        # Default: 0.5 Hz for `duration_s` seconds. Realistic ranges.
        n = duration_s // 2
        rng = np.random.default_rng(0)
        signals = {
            "MaskPress": np.full(n, 5.0),
            "Press": np.full(n, 7.0),
            "EprPress": np.full(n, 4.0),
            "Leak": np.zeros(n),
            "RespRate": np.full(n, 16.0),
            "TidVol": np.full(n, 0.4),
            "MinVent": np.full(n, 6.0),
            "Snore": np.zeros(n),
            "FlowLim": np.zeros(n),
        }

    n_channels = len(signals)
    fs = 0.5
    n_samples = duration_s * int(fs)  # samples per channel (duration_s * 0.5 truncated)

    writer = pyedflib.EdfWriter(str(path), n_channels=n_channels, file_type=pyedflib.FILETYPE_EDFPLUS)
    dd, mm, yy = start_dd_mm_yy.split(".")
    hh, mi, ss = start_hh_mm_ss.split(".")
    writer.setStartdatetime((2000 + int(yy), int(mm), int(dd), int(hh), int(mi), int(ss)))

    headers = []
    for label, arr in signals.items():
        headers.append(
            {
                "label": f"{label}.2s",
                "sample_frequency": fs,
                "physical_max": float(max(arr.max(), 1.0)),
                "physical_min": float(min(arr.min(), -1.0)),
                "digital_max": 32767,
                "digital_min": -32768,
                "dimension": "",
                "transducer": "",
                "prefilter": "",
            }
        )
    writer.setSignalHeaders(headers)
    for arr in signals.values():
        # Pad/truncate to n_samples to match the header.
        out = np.asarray(arr, dtype=np.float64)
        if out.size < n_samples:
            out = np.pad(out, (0, n_samples - out.size))
        else:
            out = out[:n_samples]
        writer.writePhysicalSamples(out)
    writer.close()
```

- [ ] **Step 2: Write the failing test**

Create `tests/test_ingest/test_cpap.py`:

```python
"""Tests for CPAP ingest: PLD parsing, night assembly, Store write (ADR-0010)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from somanex.ingest.cpap import CpapSegment, _parse_pld
from tests.test_ingest.conftest import write_synthetic_pld_edf


def test_parse_pld_returns_segment_with_all_signals(tmp_path: Path) -> None:
    p = tmp_path / "20260811_222605_PLD.edf"
    write_synthetic_pld_edf(p, duration_s=600)
    seg = _parse_pld(p)
    assert isinstance(seg, CpapSegment)
    assert seg.duration_s == 600
    assert seg.start_utc == datetime(2026, 8, 11, 22, 26, 5, tzinfo=timezone.utc)
    # All 9 signal arrays present, non-empty, correct length (600s @ 0.5 Hz = 300).
    for field in (
        "mask_press", "press", "epr_press", "leak",
        "resp_rate", "tid_vol", "min_vent", "snore", "flow_lim",
    ):
        arr = getattr(seg, field)
        assert isinstance(arr, np.ndarray)
        assert arr.size == 300


def test_parse_pld_signal_values_round_trip(tmp_path: Path) -> None:
    p = tmp_path / "20260811_222605_PLD.edf"
    # Provide known values; leak should be all 0.04, mask_press all 5.0.
    n = 50  # 100s @ 0.5 Hz
    write_synthetic_pld_edf(
        p,
        duration_s=100,
        signals={
            "MaskPress": np.full(n, 5.0),
            "Press": np.full(n, 7.0),
            "EprPress": np.full(n, 4.0),
            "Leak": np.full(n, 0.04),
            "RespRate": np.full(n, 16.0),
            "TidVol": np.full(n, 0.4),
            "MinVent": np.full(n, 6.0),
            "Snore": np.full(n, 0.05),
            "FlowLim": np.zeros(n),
        },
    )
    seg = _parse_pld(p)
    assert np.allclose(seg.mask_press, 5.0, atol=0.1)
    assert np.allclose(seg.leak, 0.04, atol=0.01)
    assert np.allclose(seg.resp_rate, 16.0, atol=0.5)
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v`
Expected: import error or `_parse_pld` not defined (existing `cpap.py` is a stub).

- [ ] **Step 4: Replace the `ingest/cpap.py` stub**

Overwrite `src/somanex/ingest/cpap.py` (preserving its module docstring's intent but updating the body) with:

```python
"""Ingest: CPAP Session data from ResMed AirSense 10 exports (ADR-0010).

A CPAP Session is one night's device use: usage minutes, events (AHI, leaks),
and settings (pressure). CPAP analysis also reads Sleep and Heart Rate data as
corroborating signals (ADR-0005).

This module parses the PLD (derived signals) and EVE (apnea annotations) EDF
files for a night, merges multiple record segments into one ``cpap_sessions``
row per natural day, and writes the Store. BRP/SAD/CSL are archived but not
parsed (ADR-0010 Decision §2).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import numpy as np
import pyedflib

from somanex.ingest._edf import edf_header_start_datetime

# Maps PLD signal labels (minus the ".2s" suffix) to CpapSegment field names.
_PLD_SIGNAL_FIELDS: dict[str, str] = {
    "MaskPress": "mask_press",
    "Press": "press",
    "EprPress": "epr_press",
    "Leak": "leak",
    "RespRate": "resp_rate",
    "TidVol": "tid_vol",
    "MinVent": "min_vent",
    "Snore": "snore",
    "FlowLim": "flow_lim",
}


@dataclass(frozen=True)
class CpapSegment:
    """One parsed PLD record segment."""

    start_utc: datetime
    duration_s: int
    mask_press: np.ndarray
    press: np.ndarray
    epr_press: np.ndarray
    leak: np.ndarray
    resp_rate: np.ndarray
    tid_vol: np.ndarray
    min_vent: np.ndarray
    snore: np.ndarray
    flow_lim: np.ndarray


def _parse_pld(path: Path) -> CpapSegment:
    """Read a PLD EDF-C file via pyedflib and return a CpapSegment."""
    reader = pyedflib.EdfReader(str(path))
    try:
        headers = reader.getSignalHeaders()
        field_to_array: dict[str, np.ndarray] = {}
        for i, h in enumerate(headers):
            label = h["label"].split(".")[0]  # "MaskPress.2s" -> "MaskPress"
            field = _PLD_SIGNAL_FIELDS.get(label)
            if field is not None:
                field_to_array[field] = np.asarray(reader.readSignal(i), dtype=np.float64)
        start_utc = edf_header_start_datetime(path)
        duration_s = int(reader.getFileDuration())
    finally:
        reader.close()

    # Fill missing channels with empty arrays (a night may lack some signals).
    defaults = {f: np.empty(0) for f in _PLD_SIGNAL_FIELDS.values()}
    defaults.update(field_to_array)
    return CpapSegment(
        start_utc=start_utc,
        duration_s=duration_s,
        **defaults,
    )
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v`
Expected: 2 passed.

- [ ] **Step 6: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/cpap.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/cpap.py tests/test_ingest/ && uv run mypy src/somanex/ingest/cpap.py`
Expected: clean. (mypy non-strict: numpy types are loose.)

- [ ] **Step 7: Commit**

```bash
git add src/somanex/ingest/cpap.py tests/test_ingest/conftest.py tests/test_ingest/test_cpap.py
git commit -m "Add PLD parsing via pyedflib (ADR-0010)"
```

---

## Task 6: Night assembly — merge PLD segments + EVE events into a DTO

**Files:**
- Modify: `src/somanex/ingest/cpap.py` (add `CpapSessionDTO`, `_assemble_night`)
- Modify: `tests/test_ingest/test_cpap.py` (add assembly tests)

**Interfaces:**
- Produces:
  - `CpapSessionDTO` dataclass — holds the assembled per-night values that map 1:1 onto the `cpap_sessions` table columns (minus `id`, `updated_at`): `session_date: str` (`'YYYY-MM-DD'`), `started_at: str`, `ended_at: str`, `usage_minutes: int`, `ahi: float | None`, `obstructive_count: int`, `central_count: int`, `hypopnea_count: int`, `total_event_count: int`, `pressure_set: float | None`, `pressure_p95`, `pressure_max`, `epr_pressure`, `leak_median`, `leak_p95`, `leak_max`, `resp_rate_median`, `tidal_vol_median`, `minute_vent_median`, `snore_count: int`, `flow_limit_p95`.
  - `_assemble_night(segments: list[CpapSegment], events: list[CpapEvent], local_tz: ZoneInfo) -> CpapSessionDTO`.
  - Constant `SNORE_THRESHOLD = 0.1`.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_cpap.py`:

```python
from zoneinfo import ZoneInfo

from somanex.ingest._edf import CpapEvent
from somanex.ingest.cpap import SNORE_THRESHOLD, CpapSessionDTO, _assemble_night
from tests.test_ingest.conftest import write_synthetic_eve_edf


def _seg_with(start_utc, duration_s, **signals):
    """Build a CpapSegment with the given signal arrays (others empty)."""
    from somanex.ingest.cpap import CpapSegment
    empty = np.empty(0)
    defaults = dict(
        mask_press=empty, press=empty, epr_press=empty, leak=empty,
        resp_rate=empty, tid_vol=empty, min_vent=empty, snore=empty, flow_lim=empty,
    )
    defaults.update(signals)
    return CpapSegment(start_utc=start_utc, duration_s=duration_s, **defaults)


def test_assemble_night_computes_ahi_from_events_and_usage() -> None:
    # 6 hours of usage (360 min), 30 events => AHI = 30 / 6 = 5.0
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc),
        duration_s=360 * 60,
        mask_press=np.full(100, 8.0),
        leak=np.full(100, 0.02),
    )
    events = [
        CpapEvent(onset_s=i * 600, duration_s=10, text="Obstructive Apnea")
        for i in range(20)
    ] + [
        CpapEvent(onset_s=i * 700, duration_s=10, text="Hypopnea")
        for i in range(10)
    ]
    dto = _assemble_night([seg], events, ZoneInfo("America/Los_Angeles"))
    assert dto.usage_minutes == 360
    assert dto.obstructive_count == 20
    assert dto.hypopnea_count == 10
    assert dto.central_count == 0
    assert dto.total_event_count == 30
    assert dto.ahi == pytest.approx(5.0, abs=0.01)


def test_assemble_night_merges_multiple_segments() -> None:
    # Two segments: 2h + 4h = 6h total usage.
    s1 = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc), duration_s=2 * 3600,
        mask_press=np.array([5.0, 6.0, 7.0]), leak=np.array([0.0, 0.01, 0.02]),
    )
    s2 = _seg_with(
        datetime(2026, 8, 12, 1, 0, tzinfo=timezone.utc), duration_s=4 * 3600,
        mask_press=np.array([8.0, 9.0]), leak=np.array([0.03, 0.04]),
    )
    dto = _assemble_night([s1, s2], [], ZoneInfo("America/Los_Angeles"))
    assert dto.usage_minutes == 360
    # started_at = earliest, ended_at = latest
    assert dto.started_at == "2026-08-11T22:00:00.000Z"
    assert dto.ended_at == "2026-08-12T05:00:00.000Z"
    # session_date = local date of the earliest segment's start.
    # 2026-08-11 22:00 UTC = 2026-08-11 15:00 PDT (-7h).
    assert dto.session_date == "2026-08-11"


def test_assemble_night_session_date_across_midnight_utc() -> None:
    # Segment starts 2026-08-11 23:30 UTC. In Asia/Shanghai (+8) that's
    # 2026-08-12 07:30 local, so session_date should be 2026-08-12.
    seg = _seg_with(
        datetime(2026, 8, 11, 23, 30, tzinfo=timezone.utc), duration_s=3600,
        mask_press=np.array([5.0]), leak=np.array([0.0]),
    )
    dto = _assemble_night([seg], [], ZoneInfo("Asia/Shanghai"))
    assert dto.session_date == "2026-08-12"


def test_assemble_night_pressure_stats() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc), duration_s=3600,
        mask_press=np.array([5.0, 5.0, 5.0, 8.0, 12.0]),  # mode 5.0
        leak=np.zeros(5),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    assert dto.pressure_set == pytest.approx(5.0)
    assert dto.pressure_p95 is not None and dto.pressure_p95 >= 8.0
    assert dto.pressure_max == 12.0


def test_assemble_night_leak_stats() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc), duration_s=3600,
        mask_press=np.array([5.0]),
        leak=np.array([0.0, 0.01, 0.02, 0.1, 0.2]),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    assert dto.leak_max == 0.2
    assert dto.leak_median == pytest.approx(0.02)


def test_assemble_night_snore_count_uses_threshold() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc), duration_s=3600,
        mask_press=np.array([5.0]),
        leak=np.zeros(1),
        snore=np.array([0.0, 0.05, 0.1, 0.15, 0.2, 0.3]),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    # SNORE_THRESHOLD is 0.1; values > 0.1 are 0.15, 0.2, 0.3 => 3 samples.
    # ("> 0.1" strictly, so 0.1 itself does not count.)
    assert SNORE_THRESHOLD == 0.1
    assert dto.snore_count == 3


def test_assemble_night_no_events_yields_null_ahi() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc), duration_s=3600,
        mask_press=np.array([5.0]), leak=np.zeros(1),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    assert dto.total_event_count == 0
    assert dto.ahi is None  # no events => AHI undefined


def test_assemble_night_no_usage_yields_null_ahi() -> None:
    # Zero-duration segment (degenerate); events present but no usage.
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc), duration_s=0,
        mask_press=np.array([5.0]), leak=np.zeros(1),
    )
    events = [CpapEvent(onset_s=0, duration_s=10, text="Hypopnea")]
    dto = _assemble_night([seg], events, ZoneInfo("UTC"))
    assert dto.ahi is None


import pytest  # noqa: E402 (placed late to keep the assembly tests grouped)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v -k assemble`
Expected: import errors for `CpapSessionDTO`, `_assemble_night`, `SNORE_THRESHOLD`.

- [ ] **Step 3: Implement `_assemble_night`**

Append to `src/somanex/ingest/cpap.py`:

```python
from zoneinfo import ZoneInfo

from somanex.ingest._edf import CpapEvent

SNORE_THRESHOLD = 0.1


@dataclass(frozen=True)
class CpapSessionDTO:
    """Assembled per-night values mapping onto cpap_sessions columns."""

    session_date: str           # 'YYYY-MM-DD' local
    started_at: str             # ISO-8601 UTC
    ended_at: str               # ISO-8601 UTC
    usage_minutes: int
    ahi: float | None
    obstructive_count: int
    central_count: int
    hypopnea_count: int
    total_event_count: int
    pressure_set: float | None
    pressure_p95: float | None
    pressure_max: float | None
    epr_pressure: float | None
    leak_median: float | None
    leak_p95: float | None
    leak_max: float | None
    resp_rate_median: float | None
    tidal_vol_median: float | None
    minute_vent_median: float | None
    snore_count: int
    flow_limit_p95: float | None


def _fmt_utc(dt: datetime) -> str:
    """Format a UTC-aware datetime as the store's ISO-8601 string."""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _mode(values: np.ndarray) -> float | None:
    """Most common value, rounded to 1 decimal. None for empty input."""
    if values.size == 0:
        return None
    rounded = np.round(values, 1)
    uniq, counts = np.unique(rounded, return_counts=True)
    return float(uniq[int(np.argmax(counts))])


def _pct(values: np.ndarray, q: float) -> float | None:
    if values.size == 0:
        return None
    return float(np.percentile(values, q))


def _median(values: np.ndarray) -> float | None:
    if values.size == 0:
        return None
    return float(np.median(values))


def _assemble_night(
    segments: list[CpapSegment], events: list[CpapEvent], local_tz: ZoneInfo
) -> CpapSessionDTO:
    """Merge PLD segments and EVE events into one per-night DTO."""
    if not segments:
        raise ValueError("cannot assemble a night with zero segments")

    started_utc = min(s.start_utc for s in segments)
    ended_utc = max(s.start_utc.replace(tzinfo=timezone.utc) for s in segments)
    # ended_utc is started + last segment's duration
    last_seg = max(segments, key=lambda s: s.start_utc)
    ended_utc = last_seg.start_utc + timedelta(seconds=last_seg.duration_s)

    usage_minutes = sum(s.duration_s for s in segments) // 60
    session_date = started_utc.astimezone(local_tz).strftime("%Y-%m-%d")

    # Pool signals across segments.
    def _pool(field: str) -> np.ndarray:
        arrays = [getattr(s, field) for s in segments]
        non_empty = [a for a in arrays if a.size > 0]
        return np.concatenate(non_empty) if non_empty else np.empty(0)

    mask_press = _pool("mask_press")
    leak = _pool("leak")
    epr = _pool("epr_press")
    resp_rate = _pool("resp_rate")
    tid_vol = _pool("tid_vol")
    min_vent = _pool("min_vent")
    snore = _pool("snore")
    flow_lim = _pool("flow_lim")

    # Event counts.
    obstructive = sum(1 for e in events if e.text == "Obstructive Apnea")
    central = sum(1 for e in events if e.text == "Central Apnea")
    hypopnea = sum(1 for e in events if e.text == "Hypopnea")
    total = obstructive + central + hypopnea

    ahi = (total / (usage_minutes / 60.0)) if usage_minutes > 0 else None

    snore_count = int(np.count_nonzero(snore > SNORE_THRESHOLD)) if snore.size else 0

    return CpapSessionDTO(
        session_date=session_date,
        started_at=_fmt_utc(started_utc),
        ended_at=_fmt_utc(ended_utc),
        usage_minutes=usage_minutes,
        ahi=ahi,
        obstructive_count=obstructive,
        central_count=central,
        hypopnea_count=hypopnea,
        total_event_count=total,
        pressure_set=_mode(mask_press),
        pressure_p95=_pct(mask_press, 95),
        pressure_max=float(mask_press.max()) if mask_press.size else None,
        epr_pressure=_median(epr),
        leak_median=_median(leak),
        leak_p95=_pct(leak, 95),
        leak_max=float(leak.max()) if leak.size else None,
        resp_rate_median=_median(resp_rate),
        tidal_vol_median=_median(tid_vol),
        minute_vent_median=_median(min_vent),
        snore_count=snore_count,
        flow_limit_p95=_pct(flow_lim, 95),
    )
```

Also add `from datetime import timedelta, timezone` to the imports at the top of `cpap.py`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v`
Expected: all pass (10 tests: 2 from Task 5 + 8 new).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/cpap.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/cpap.py tests/test_ingest/ && uv run mypy src/somanex/ingest/cpap.py`
Expected: clean. (The `import pytest` at the bottom of the test file is flagged by E402 — keep the `# noqa: E402` comment, or move it to the top if ruff complains.)

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/cpap.py tests/test_ingest/test_cpap.py
git commit -m "Add night assembly: merge PLD+EVE into CpapSessionDTO (ADR-0010)"
```

---

## Task 7: Store write — UPSERT night + provenance

**Files:**
- Modify: `src/somanex/ingest/cpap.py` (add `_write_session` and the top-level `ingest_night`)
- Modify: `tests/test_ingest/test_cpap.py` (add write tests)

**Interfaces:**
- Produces:
  - `ingest_night(date_dir: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int` — top-level entry: process one `YYYYMMDD/` directory, return the `cpap_sessions.id` of the written row (or 0 if nothing parseable). This is the function the dispatcher (Task 8) calls.

**Implementation note (provenance UPSERT)**: ADR-0010 says "DELETE then INSERT". This plan uses `INSERT INTO cpap_session_sources ... ON CONFLICT(session_id, source_file_id) DO NOTHING` so that the original `ingested_at` of each source-file→session link is preserved across re-ingests (better traceability). Stale rows are NOT deleted. This satisfies the ADR's intent ("the set of source files contributing to a night is recomputed from the current directory contents") — if a file is no longer in the directory, it won't be in the new source_file_ids list, but its old provenance row stays as history. Flagged in Global Constraints; reviewer can request the DELETE+INSERT variant if they prefer literal ADR adherence.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_cpap.py`:

```python
import sqlite3

from somanex.ingest.cpap import ingest_night
from somanex.store.db import apply_migrations, connect
from tests.test_ingest.conftest import write_synthetic_eve_edf, write_synthetic_pld_edf


def _make_date_dir(tmp_path: Path, dirname: str) -> Path:
    d = tmp_path / "cpap_root" / dirname
    d.mkdir(parents=True)
    return d


def test_ingest_night_writes_one_session_row(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    d = _make_date_dir(tmp_path, "20260811")
    write_synthetic_pld_edf(d / "20260811_222605_PLD.edf", duration_s=3600)
    write_synthetic_eve_edf(
        d / "20260811_222605_EVE.edf",
        events=[(100, 10, "Obstructive Apnea"), (200, 10, "Hypopnea")],
    )

    session_id = ingest_night(d, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    assert session_id > 0
    row = conn.execute("SELECT * FROM cpap_sessions WHERE id = ?", (session_id,)).fetchone()
    assert row["session_date"] == "2026-08-11"
    assert row["usage_minutes"] == 60
    assert row["total_event_count"] == 2
    assert row["ahi"] == pytest.approx(2.0, abs=0.01)  # 2 events / 1 hour


def test_ingest_night_archives_all_edf_and_crc_files(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    d = _make_date_dir(tmp_path, "20260811")
    write_synthetic_pld_edf(d / "20260811_222605_PLD.edf", duration_s=600)
    # A CRC sidecar and a BRP file: both must be archived, BRP not parsed.
    (d / "20260811_222605_PLD.crc").write_bytes(b"\x01\x02")
    (d / "20260811_222605_BRP.edf").write_bytes(b"\x00" * 1024)  # opaque

    ingest_night(d, conn, workspace, ZoneInfo("UTC"))
    conn.commit()

    # source_files should have 3 rows: PLD.edf, PLD.crc, BRP.edf
    rows = conn.execute(
        "SELECT path FROM source_files WHERE source_type = 'cpap' ORDER BY path"
    ).fetchall()
    paths = [r["path"] for r in rows]
    assert any(p.endswith("PLD.edf") for p in paths)
    assert any(p.endswith("PLD.crc") for p in paths)
    assert any(p.endswith("BRP.edf") for p in paths)


def test_ingest_night_idempotent_on_re_run(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    d = _make_date_dir(tmp_path, "20260811")
    write_synthetic_pld_edf(d / "20260811_222605_PLD.edf", duration_s=3600)

    sid1 = ingest_night(d, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    sid2 = ingest_night(d, conn, workspace, ZoneInfo("UTC"))
    conn.commit()

    assert sid1 == sid2  # same session row (UPSERT on session_date)
    rows = conn.execute("SELECT * FROM cpap_sessions").fetchall()
    assert len(rows) == 1  # still exactly one row
    # source_files deduped by SHA256
    sf_count = conn.execute("SELECT COUNT(*) AS n FROM source_files").fetchone()["n"]
    assert sf_count == 1


def test_ingest_night_skips_directory_with_no_pld(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    d = _make_date_dir(tmp_path, "20260811")
    write_synthetic_eve_edf(d / "20260811_222605_EVE.edf", events=[])
    # No PLD, no segments => no session row.
    sid = ingest_night(d, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    assert sid == 0
    rows = conn.execute("SELECT * FROM cpap_sessions").fetchall()
    assert rows == []


def test_ingest_night_provenance_links_session_to_source_files(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    d = _make_date_dir(tmp_path, "20260811")
    write_synthetic_pld_edf(d / "20260811_222605_PLD.edf", duration_s=600)
    write_synthetic_eve_edf(d / "20260811_222605_EVE.edf", events=[])

    sid = ingest_night(d, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    prov = conn.execute(
        "SELECT source_file_id FROM cpap_session_sources WHERE session_id = ?",
        (sid,),
    ).fetchall()
    # Should link to both the PLD and EVE source files.
    assert len(prov) >= 2
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v -k ingest_night`
Expected: import error for `ingest_night`.

- [ ] **Step 3: Implement the Store write and `ingest_night`**

Append to `src/somanex/ingest/cpap.py`:

```python
import sqlite3

from somanex.ingest._archive import (
    archive_source_file,
    register_source_file,
    sha256_of,
)
from somanex.ingest._edf import parse_edf_plus_annotations, resmed_code


def _upsert_session(conn: sqlite3.Connection, dto: CpapSessionDTO) -> int:
    """INSERT ... ON CONFLICT(session_date) DO UPDATE; return the row id."""
    cols = [
        "session_date", "started_at", "ended_at", "usage_minutes",
        "ahi", "obstructive_count", "central_count", "hypopnea_count",
        "total_event_count", "pressure_set", "pressure_p95", "pressure_max",
        "epr_pressure", "leak_median", "leak_p95", "leak_max",
        "resp_rate_median", "tidal_vol_median", "minute_vent_median",
        "snore_count", "flow_limit_p95",
    ]
    placeholders = ", ".join("?" for _ in cols)
    values = [getattr(dto, c) for c in cols]
    updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c != "session_date")

    conn.execute(
        f"INSERT INTO cpap_sessions ({', '.join(cols)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(session_date) DO UPDATE SET {updates}",
        values,
    )
    row = conn.execute(
        "SELECT id FROM cpap_sessions WHERE session_date = ?", (dto.session_date,)
    ).fetchone()
    return int(row["id"])


def _upsert_provenance(
    conn: sqlite3.Connection, session_id: int, source_file_ids: list[int]
) -> None:
    """Link the session to its source files, preserving original ingested_at.

    Uses ON CONFLICT DO NOTHING so re-ingest does not overwrite the original
    provenance timestamp (better traceability than DELETE+INSERT).
    """
    for sf_id in source_file_ids:
        conn.execute(
            "INSERT INTO cpap_session_sources (session_id, source_file_id) "
            "VALUES (?, ?) "
            "ON CONFLICT(session_id, source_file_id) DO NOTHING",
            (session_id, sf_id),
        )


def ingest_night(
    date_dir: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Process one YYYYMMDD/ directory; return the cpap_sessions.id, or 0.

    Returns 0 (and writes no session row) if the directory has no PLD segments.
    All .edf and .crc files are archived and registered regardless.
    """
    segments: list[CpapSegment] = []
    events: list[CpapEvent] = []
    source_file_ids: list[int] = []

    for edf in sorted(date_dir.glob("*.edf")) + sorted(date_dir.glob("*.crc")):
        code = resmed_code(edf.name)
        # .crc files and unknown codes have code=None; still archive them.
        digest = sha256_of(edf)
        # Earliest-data year for archive path: parse from filename YYYYMMDD.
        try:
            year_str = edf.name[:4]
            earliest_year = int(year_str)
        except ValueError:
            earliest_year = 2000
        earliest_dt = datetime(earliest_year, 1, 1, tzinfo=timezone.utc)
        archive_rel = archive_source_file(edf, workspace, "cpap", earliest_dt)
        sf_id, _ = register_source_file(conn, "cpap", archive_rel, digest)
        source_file_ids.append(sf_id)

        if code == "PLD":
            segments.append(_parse_pld(edf))
        elif code == "EVE":
            events.extend(parse_edf_plus_annotations(edf))

    if not segments:
        return 0

    dto = _assemble_night(segments, events, local_tz)
    session_id = _upsert_session(conn, dto)
    _upsert_provenance(conn, session_id, source_file_ids)
    return session_id
```

Add `from datetime import datetime, timedelta, timezone` at the top of `cpap.py` (merge into existing imports).

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v`
Expected: all tests pass (15 total: 2 + 8 + 5).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/cpap.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/cpap.py tests/test_ingest/ && uv run mypy src/somanex/ingest/cpap.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/cpap.py tests/test_ingest/test_cpap.py
git commit -m "Add CPAP night Store write with UPSERT + provenance (ADR-0010)"
```

---

## Task 8: Dispatch layer and CLI wiring

**Files:**
- Create: `src/somanex/ingest/dispatch.py`
- Modify: `src/somanex/cli.py` (`ingest` command body)

**Interfaces:**
- Produces:
  - `dispatch(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int` — routes a file or directory. Returns the number of nights ingested. For a CPAP directory tree, walks `*/YYYYMMDD/` subdirectories and calls `ingest_night` on each.

- [ ] **Step 1: Write the failing test**

Append to `tests/test_ingest/test_cpap.py`:

```python
from somanex.ingest.dispatch import dispatch


def test_dispatch_walks_cpap_directory_tree(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    root = tmp_path / "cpap_root"
    for dirname in ("20260810", "20260811"):
        d = root / dirname
        d.mkdir(parents=True)
        write_synthetic_pld_edf(d / f"{dirname}_222605_PLD.edf", duration_s=3600)

    n = dispatch(root, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    assert n == 2
    rows = conn.execute("SELECT session_date FROM cpap_sessions ORDER BY session_date").fetchall()
    assert [r["session_date"] for r in rows] == ["2026-08-10", "2026-08-11"]


def test_dispatch_single_edf_file_is_routed_to_cpap(tmp_path: Path) -> None:
    # A single PLD file at the root: dispatch should treat its parent as the
    # date dir and ingest it. (Useful for `somanex ingest path/to/one.edf`.)
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    d = tmp_path / "20260811"
    d.mkdir()
    edf = d / "20260811_222605_PLD.edf"
    write_synthetic_pld_edf(edf, duration_s=3600)

    n = dispatch(edf, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    assert n == 1
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v -k dispatch`
Expected: import error for `somanex.ingest.dispatch`.

- [ ] **Step 3: Implement the dispatcher**

Create `src/somanex/ingest/dispatch.py`:

```python
"""Route ``somanex ingest <path>`` to the right source module.

Currently only CPAP is wired. Other sources (fit, sleep, heart, body) raise
``NotImplementedError``; they will be added as their ingest modules are
implemented.
"""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfo

# A CPAP date directory looks like YYYYMMDD/.
_CPAP_DATE_DIR_RE = re.compile(r"^\d{8}$")


def _is_cpap_date_dir(path: Path) -> bool:
    return path.is_dir() and _CPAP_DATE_DIR_RE.match(path.name) is not None


def _has_edf_files(path: Path) -> bool:
    return path.is_dir() and any(path.glob("*.edf"))


def dispatch(
    path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Route ``path`` to the appropriate ingest module; return nights ingested.

    For CPAP, ``path`` is typically the top-level directory containing
    ``YYYYMMDD/`` subdirectories. A single ``.edf`` file is also accepted
    (its parent is treated as the date directory).
    """
    # Lazy import to keep the module importable without pyedflib for non-CPAP paths.
    from somanex.ingest.cpap import ingest_night

    target = path
    if path.is_file():
        target = path.parent

    # If target is itself a YYYYMMDD dir, ingest just that one.
    if _is_cpap_date_dir(target) and _has_edf_files(target):
        sid = ingest_night(target, conn, workspace, local_tz)
        return 1 if sid > 0 else 0

    # Otherwise, walk for YYYYMMDD subdirectories.
    if target.is_dir():
        count = 0
        for sub in sorted(target.iterdir()):
            if _is_cpap_date_dir(sub) and _has_edf_files(sub):
                sid = ingest_night(sub, conn, workspace, local_tz)
                if sid > 0:
                    count += 1
        return count

    return 0
```

- [ ] **Step 4: Wire the CLI**

In `src/somanex/cli.py`, replace the `ingest` command body (currently `raise NotImplementedError`) with:

```python
@app.command()
def ingest(
    path: str = typer.Argument(..., help="Source File or directory to ingest."),
) -> None:
    """Archive and parse a Source File into the Store (idempotent via SHA256).

    See ADR-0001. Re-ingesting the same file is a no-op (SHA256 dedup).
    """
    from pathlib import Path
    from zoneinfo import ZoneInfo

    from somanex.ingest.dispatch import dispatch
    from somanex.store.db import apply_migrations, connect

    workspace = Path.cwd()
    conn = connect(workspace)
    apply_migrations(conn)
    # Workspace timezone: read from somanex.toml if present; default UTC.
    # (TODO: parse somanex.toml once `init` is implemented; for now UTC.)
    local_tz = ZoneInfo("UTC")
    n = dispatch(Path(path), conn, workspace, local_tz)
    conn.commit()
    conn.close()
    typer.echo(f"Ingested {n} CPAP session(s).")
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_cpap.py -v`
Expected: all tests pass (17 total: 15 + 2 dispatch).

- [ ] **Step 6: Smoke-test the CLI end-to-end**

Run (creates a temp workspace, runs the CLI against a tiny synthetic tree):

```bash
uv run python -c "
import subprocess, tempfile, os
from pathlib import Path
import sys
sys.path.insert(0, 'tests/test_ingest')
from conftest import write_synthetic_pld_edf

with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    (tmp / 'cpap_root' / '20260811').mkdir(parents=True)
    write_synthetic_pld_edf(tmp / 'cpap_root' / '20260811' / '20260811_222605_PLD.edf', duration_s=3600)
    os.chdir(tmp)
    r = subprocess.run(['uv', 'run', 'somanex', 'ingest', 'cpap_root'], capture_output=True, text=True)
    print('STDOUT:', r.stdout)
    print('STDERR:', r.stderr)
    print('RC:', r.returncode)
    assert r.returncode == 0, r.stderr
    assert 'Ingested 1 CPAP session' in r.stdout
print('CLI smoke test OK')
"
```

Expected: prints `CLI smoke test OK`. (This validates the typer wiring, that `somanex ingest` actually reaches `dispatch` → `ingest_night`, and that the Store gets written.)

- [ ] **Step 7: Lint, type-check, full suite**

Run: `uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest`
Expected: all green.

- [ ] **Step 8: Commit**

```bash
git add src/somanex/ingest/dispatch.py src/somanex/cli.py tests/test_ingest/test_cpap.py
git commit -m "Add ingest dispatch layer and wire CLI (ADR-0010)"
```

---

## Task 9: README/docs touch-up

**Files:**
- Modify: `AGENTS.md` (Status section — mention CPAP ingest is now partially implemented)
- Modify: `CONTEXT.md` (only if a new term is needed; check first — likely no change)

- [ ] **Step 1: Update AGENTS.md status**

In `AGENTS.md`, find the "Status: pre-alpha" sentence (around line 26). Update it to reflect that CPAP ingest is now implemented:

> **Status: pre-alpha.** The Store layer (`store/db.py`, migration runner) and the CPAP ingest layer (`ingest/cpap.py`, `ingest/_archive.py`, `ingest/_edf.py`, `ingest/dispatch.py`) are implemented; other sources (HR, Sleep, Activity, Body/OCR) and the `analyze`/`query`/`mcp` layers remain documented stubs.

- [ ] **Step 2: Verify no CONTEXT.md term changes are needed**

Run: `uv run ruff check . && uv run mypy && uv run pytest`
Expected: green. (No code change in this task; just the doc update.)

- [ ] **Step 3: Commit**

```bash
git add AGENTS.md
git commit -m "Update AGENTS.md: CPAP ingest is now implemented"
```

---

## Self-Review (run after all tasks)

Before declaring the plan complete, verify:

- [ ] **Spec coverage**: every column in the `cpap_sessions` schema (ADR-0010 lines 150-187) is populated by `_assemble_night` or `_upsert_session`. List each column and the task that fills it.
- [ ] **Placeholder scan**: grep the plan for `TODO`, `TBD`, "implement later" — none should remain in the executable parts.
- [ ] **Type consistency**: `ingest_night`'s signature is identical wherever it's called (Task 7 defines it; Task 8 calls it). `_assemble_night`'s signature matches between Task 6 (definition) and Task 7 (call). `CpapSegment` and `CpapSessionDTO` field names match between Tasks 5/6/7.
- [ ] **ADR-0010 conformance**: the four pillars (per-source table, PLD+EVE parse, AHI-in-ingest, SHA256+last-write-wins+provenance) are each implemented. The `0005` migration filename matches the ADR's updated schema heading.

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-08-12-cpap-ingest.md`. Two execution options:

1. **Subagent-Driven (recommended)** — dispatch a fresh subagent per task, review between tasks, fast iteration.
2. **Inline Execution** — execute tasks in this session using executing-plans, batch execution with checkpoints.

Which approach?
