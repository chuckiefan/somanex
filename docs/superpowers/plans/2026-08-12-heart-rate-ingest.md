# Heart Rate Sample Ingest Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement Heart Rate Sample ingest — parse HeartWatch CSV exports into the `heart_rate_sessions` Store table per ADR-0006, with continuous-wear sessions (≤ 15 min gaps), MessagePack BLOBs, cross-file timestamp dedup, and a many-to-many provenance link table.

**Architecture:** Per ADR-0006, ingest segments HeartWatch CSV samples into sessions — a session is a maximal run of samples where every adjacent pair is ≤ 15 minutes apart (gaps > 15 min break the session; sessions are NOT split by calendar day). Each session is stored as one `heart_rate_sessions` row whose `blob` column holds a MessagePack BLOB of `[(ts_iso_utc, bpm, category), ...]` with inline summary columns (`sample_count`, `bpm_mean/min/max`) in the same row (no separate summary table — single-channel source, unlike Activity's 1:N `streams`/`stream_summaries`). Samples are deduplicated by ISO timestamp at ingest time across files (last-write-wins), so a single session's samples may originate from multiple source files. Because of this cross-file dedup, provenance is a many-to-many link table `heart_rate_session_sources(session_id, source_file_id, sample_count)` rather than a single `source_file_id` FK on the session row.

**Tech Stack:** Python 3.11, stdlib `csv` + `datetime` (timestamp parsing with offset, no new deps — `+08:00` offsets parse natively via `datetime.fromisoformat`), `msgpack>=1.0.0` (already in `pyproject.toml`) for the BLOB, `zoneinfo` for the workspace-timezone `local_date`, stdlib `sqlite3`, `hashlib`. Tests use `pytest` with synthetic CSV fixtures generated at runtime (no real health data — `sample_datas/heart/` is gitignored and contains no real samples anyway).

## Global Constraints

- **Python 3.11** (pinned in `pyproject.toml`); use `from __future__ import annotations`.
- **ruff line-length 100, py311 target**; `uv run ruff check .` and `uv run ruff format --check .` must stay green.
- **mypy non-strict** on `src/`; `uv run mypy` must stay clean.
- **Tests + coverage**: `uv run pytest` must pass. Fixtures under `tests/fixtures/` must be small, sanitized, synthetic (AGENTS.md privacy rule). This plan generates all CSV fixtures programmatically in `tests/test_ingest/conftest.py` — no real HeartWatch exports are committed, and the plan never reads from `sample_datas/heart/`.
- **Timestamps**: stored as ISO-8601 UTC strings in the Store (Q16). HeartWatch CSV timestamps carry a `+08:00` offset; the parser converts to UTC at ingest time. The workspace `timezone` (from `somanex.toml`) drives the `local_date` computation — this is intentionally NOT UTC, for cheap local-calendar-day filtering.
- **Layer rules (ADR-0002)**: `ingest/heart.py` writes to the Store only via the `sqlite3.Connection` returned by `store.db.connect()`. It must NOT import `query`, `analyze`, or `mcp`. It MAY import shared helpers from `ingest/_archive.py`.
- **Idempotency (ADR-0001)**: `source_files.sha256` is the file-level dedup key (re-ingesting an unchanged file is a no-op). At the sample level, re-ingesting a freshly exported CSV that overlaps existing timestamps updates existing sessions via last-write-wins — this is intended, since HeartWatch exports are not append-only.
- **Migration (ADR-0004)**: forward-only, `CREATE TABLE IF NOT EXISTS`, file numbered `0002_heart_rate_sample.sql` per the ADR-order convention locked in by the recent audit (0006→0002, 0008→0003, 0009→0004, 0010→0005). The migration runner (`store/db.py`) is atomic — DDL and the `schema_migrations` INSERT commit together (already tested in `tests/test_store/test_migrations.py`).
- **ADR-0006 ambiguities resolved by this plan** (flagged for reviewer):
  - **Category representation in the BLOB**: ADR-0006 says the BLOB holds `[(ts_iso, bpm, category), ...]` but does not define `category`'s type. Real HeartWatch rows have 4 boolean flags (睡眠/静息/步行/锻炼) that may overlap. This plan stores `category` as a single short string derived from the flags by priority **锻炼 > 步行 > 静息 > 睡眠** (exercise dominates because it is the rarest and most physically salient); if all four are false, the value is `"其他"` (other). This resolution is documented in `ingest/heart.py` as a module-level constant `CATEGORY_PRIORITY` and is tunable without a schema change.
  - **Provenance UPSERT vs DELETE+INSERT**: ADR-0006 does not specify. This plan uses **UPSERT (`INSERT ... ON CONFLICT(session_id, source_file_id) DO NOTHING`)** to preserve the original `sample_count` per (session, file) link across re-ingests — better traceability than DELETE+INSERT, which would lose the per-file contribution history. On re-ingest, the `sample_count` for an already-linked file is updated via `DO UPDATE SET sample_count = excluded.sample_count` (the count can change when cross-file dedup shifts). This is a deliberate, documented choice; the DELETE+INSERT alternative is a one-line change if a reviewer objects. Flagged in the task that implements it.
  - **Session identity across re-ingest**: ADR-0006 has no natural unique key on `heart_rate_sessions` (unlike CPAP's `session_date`). This plan keys sessions by their **sample-timestamp span** (`started_at`/`ended_at`) only loosely — instead, on re-ingest the plan recomputes the full session set for the affected time range and reconciles rows by `(started_at, ended_at)` via UPSERT. Concretely: a session's identity is its earliest-sample timestamp `started_at` (each distinct wear segment starts at a distinct instant). The UPSERT key is therefore `started_at` (added as a `UNIQUE` constraint in the migration — see Task 1). This makes re-ingest deterministic: the same physical wear segment always lands in the same row.

---

## File Structure

New and modified files, each with one clear responsibility:

| File | Responsibility | Status |
|------|----------------|--------|
| `src/somanex/store/migrations/0002_heart_rate_sample.sql` | The two new tables (`heart_rate_sessions`, `heart_rate_session_sources`) per ADR-0006 Schema. | Create |
| `src/somanex/ingest/_archive.py` | Shared, source-agnostic archiving primitives: SHA256, ADR-0007 archive-path layout, `register_source_file`. Pure functions + a connection arg; no domain logic. | Create |
| `src/somanex/ingest/heart.py` | Heart-rate-specific ingest: HeartWatch CSV parser, session segmentation (15-min gap), MessagePack BLOB encoding, cross-file dedup, Store write. | Create (replaces current stub) |
| `src/somanex/ingest/dispatch.py` | Routes `somanex ingest <path>` to the right source module by path/file heuristics. May be created by the parallel CPAP plan first; this plan extends it to route `heart/` + `.csv` to `ingest.heart`. | Create-or-extend (see note below) |
| `src/somanex/cli.py` | Wire the `ingest` command to `ingest.dispatch.dispatch`. | Modify |
| `tests/test_store/test_heart_migration.py` | Tests for the new migration (tables exist, FK, UNIQUE on `started_at`, composite PK on provenance). | Create |
| `tests/test_ingest/test_archive.py` | Tests for the shared archiving helpers (ADR-0007 layout, collision suffix, SHA256 dedup). | Create |
| `tests/test_ingest/test_heart.py` | Tests for CSV parsing, segmentation, BLOB encoding, dedup, Store write, idempotency, provenance. | Create |
| `tests/test_ingest/conftest.py` | Shared pytest fixtures: synthetic HeartWatch CSV byte/string generator. | Create (or extend if CPAP plan lands first) |

**Why a shared `ingest/_archive.py` instead of an HR-specific helper:** ADR-0007's archive layout (`<workspace>/sources/<source_type>/<YYYY>/<filename>` with `_<sha256[:8]>` collision suffix) is identical for every source type; only the `<source_type>` string differs. Duplicating SHA256 + archive-path logic into each `ingest/<name>.py` would violate DRY and risk drift. All four ingest plans (CPAP, HR, Sleep, Activity) have been aligned to use `ingest/_archive.py` as the canonical, source-agnostic home for `sha256_of` / `archive_source_file` / `register_source_file`. Source-format-specific parsers stay in their own modules (`_edf.py` for EDF+ TAL and ResMed code extraction, `_fit_frames.py` for FIT frame builders).

**Dependency on the parallel CPAP plan:** The only shared file is `src/somanex/ingest/dispatch.py`. If CPAP executes first, `dispatch.py` already exists and routes CPAP EDF directories; Task 8 of this plan **extends** it to also route HeartWatch CSVs (add a heart branch, do not remove the CPAP branch). If this plan executes first, Task 8 **creates** `dispatch.py` with both a heart branch and a CPAP branch that raises `NotImplementedError` (to be filled by the CPAP plan). Either order works; the merge is additive.

---

## Task 1: Migration `0002_heart_rate_sample.sql`

**Files:**
- Create: `src/somanex/store/migrations/0002_heart_rate_sample.sql`
- Test: `tests/test_store/test_heart_migration.py`

**Interfaces:**
- Produces: two new tables (`heart_rate_sessions`, `heart_rate_session_sources`) created by `store.db.apply_migrations`.

- [ ] **Step 1: Write the migration SQL**

Create `src/somanex/store/migrations/0002_heart_rate_sample.sql`. The body is the ADR-0006 Schema (lines 82-103 of `docs/adr/0006-heart-rate-sample-storage.md`) with the one addition this plan requires: a `UNIQUE` constraint on `heart_rate_sessions.started_at` so re-ingest can UPSERT a wear segment back into the same row (see Global Constraints "Session identity across re-ingest"). The constraint does not contradict the ADR — the ADR lists no UNIQUE keys, and a single UNIQUE on the earliest-sample timestamp is the minimal deterministic identity for a continuous-wear segment.

```sql
-- Heart Rate Sample storage (ADR-0006).
--
-- Heart Rate Samples come from HeartWatch CSV exports (Apple Watch continuous
-- HR). They are NOT the per-Activity `heart_rate` Stream from .fit files
-- (CONTEXT.md "Heart Rate Sample").
--
-- Model (ADR-0006 Decision §1-§4):
--   * One session = maximal run of samples with every adjacent pair ≤ 15 min
--     apart. Sessions are NOT split by calendar day (cross-midnight stays one).
--   * The BLOB column holds MessagePack [(ts_iso_utc, bpm, category), ...];
--     summary stats live inline in the same row (single-channel source, unlike
--     Activity's 1:N streams/stream_summaries).
--   * Samples dedup by ISO timestamp across files (last-write-wins).
--   * Provenance is many-to-many: a session's samples may come from several
--     source files. `sample_count` is samples kept from THIS file after dedup.

CREATE TABLE IF NOT EXISTS heart_rate_sessions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at      TEXT NOT NULL,    -- ISO-8601 UTC, earliest sample in segment
    ended_at        TEXT NOT NULL,    -- ISO-8601 UTC, latest sample in segment
    local_date      TEXT NOT NULL,    -- 'YYYY-MM-DD' in workspace timezone,
                                      --   derived from started_at; lets queries
                                      --   filter by local calendar day cheaply.
                                      --   Intentionally NOT UTC.
    blob            BLOB NOT NULL,    -- MessagePack: [(ts_iso, bpm, category), ...]
    sample_count    INTEGER NOT NULL,
    bpm_mean        REAL,
    bpm_min         REAL,
    bpm_max         REAL
);

-- Re-ingest identity: the same physical wear segment (earliest-sample instant)
-- always lands in the same row, so cross-file dedup can UPSERT deterministically.
CREATE UNIQUE INDEX IF NOT EXISTS idx_heart_rate_sessions_started_at
    ON heart_rate_sessions (started_at);

CREATE TABLE IF NOT EXISTS heart_rate_session_sources (
    session_id      INTEGER NOT NULL REFERENCES heart_rate_sessions(id),
    source_file_id  INTEGER NOT NULL REFERENCES source_files(id),
    sample_count    INTEGER NOT NULL,  -- samples kept from this file after dedup
    PRIMARY KEY (session_id, source_file_id)
);
```

- [ ] **Step 2: Write the failing test**

Create `tests/test_store/test_heart_migration.py`:

```python
"""Tests for the heart_rate_sessions migration (ADR-0006)."""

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


def test_migration_creates_heart_rate_sessions_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='heart_rate_sessions'"
    ).fetchall()
    assert len(rows) == 1


def test_migration_creates_heart_rate_session_sources_table(
    db: sqlite3.Connection,
) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name='heart_rate_session_sources'"
    ).fetchall()
    assert len(rows) == 1


def test_started_at_is_unique(db: sqlite3.Connection) -> None:
    # Re-ingest identity: two sessions cannot share an earliest-sample timestamp.
    db.execute(
        "INSERT INTO heart_rate_sessions "
        "(started_at, ended_at, local_date, blob, sample_count) "
        "VALUES ('2026-08-11T22:00:00.000Z', '2026-08-12T06:00:00.000Z', "
        "'2026-08-11', x'00', 1)"
    )
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO heart_rate_sessions "
            "(started_at, ended_at, local_date, blob, sample_count) "
            "VALUES ('2026-08-11T22:00:00.000Z', '2026-08-12T06:00:00.000Z', "
            "'2026-08-11', x'00', 1)"
        )


def test_provenance_composite_pk(db: sqlite3.Connection) -> None:
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('heart', 'sources/heart/2026/a.csv', 'aaa')"
    )
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('heart', 'sources/heart/2026/b.csv', 'bbb')"
    )
    db.execute(
        "INSERT INTO heart_rate_sessions "
        "(started_at, ended_at, local_date, blob, sample_count) "
        "VALUES ('2026-08-11T22:00:00.000Z', '2026-08-12T06:00:00.000Z', "
        "'2026-08-11', x'00', 1)"
    )
    db.execute(
        "INSERT INTO heart_rate_session_sources (session_id, source_file_id, sample_count) "
        "VALUES (1, 1, 5)"
    )
    # Same (session_id, source_file_id) pair must be rejected.
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO heart_rate_session_sources "
            "(session_id, source_file_id, sample_count) VALUES (1, 1, 99)"
        )
    # A different source_file_id for the same session is allowed (many-to-many).
    db.execute(
        "INSERT INTO heart_rate_session_sources (session_id, source_file_id, sample_count) "
        "VALUES (1, 2, 3)"
    )


def test_index_exists(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='index' "
        "AND name='idx_heart_rate_sessions_started_at'"
    ).fetchall()
    assert len(rows) == 1
```

- [ ] **Step 3: Run tests to verify they pass**

Run: `uv run pytest tests/test_store/test_heart_migration.py -v`
Expected: 5 passed. (The migration exists from Step 1, so these are "verify" tests, not TDD-red-first. The migration runner's atomicity is already tested in `tests/test_store/test_migrations.py`.)

- [ ] **Step 4: Run full suite + linters**

Run: `uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run mypy`
Expected: all green.

- [ ] **Step 5: Commit**

```bash
git add src/somanex/store/migrations/0002_heart_rate_sample.sql tests/test_store/test_heart_migration.py
git commit -m "Add 0002_heart_rate_sample migration (ADR-0006)"
```

---

## Task 2: Shared archive helpers (`ingest/_archive.py`)

ADR-0007 archive layout, SHA256, and `source_files` registration — all source-agnostic. Tested with plain bytes (no HeartWatch domain knowledge needed).

**Files:**
- Create: `src/somanex/ingest/_archive.py`
- Create: `tests/test_ingest/test_archive.py`
- Create directory scaffolding: `tests/test_ingest/__init__.py` (empty) if it does not already exist; `tests/test_ingest/conftest.py` (will grow in Task 3).

**Interfaces:**
- Produces:
  - `sha256_of(path: Path) -> str` — streaming SHA256 hex digest of a file.
  - `archive_source_file(src: Path, workspace: Path, source_type: str, earliest_dt: datetime) -> Path` — copies `src` to `<workspace>/sources/<source_type>/<YYYY>/<original_filename>`, handling name collisions with `_<sha256[:8]>` suffix per ADR-0007. Returns the path relative to `workspace`.
  - `register_source_file(conn, source_type: str, archive_path: Path, sha256: str) -> tuple[int, bool]` — INSERTs into `source_files` if the SHA256 is new; returns `(source_file_id, was_new)`. If the SHA256 already exists, returns the existing id and `False`.

- [ ] **Step 1: Ensure the test package scaffolding exists**

If `tests/test_ingest/__init__.py` does not exist, create it empty. Create or overwrite `tests/test_ingest/conftest.py` with just a docstring for now (Task 3 appends the HeartWatch CSV generator):

```python
"""Shared fixtures for ingest-layer tests (synthetic source-file generators)."""
```

- [ ] **Step 2: Write the failing tests**

Create `tests/test_ingest/test_archive.py`:

```python
"""Tests for shared source-file archiving helpers (ADR-0007, ADR-0001)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of
from somanex.store.db import apply_migrations, connect


def test_sha256_of_matches_known_value(tmp_path: Path) -> None:
    p = tmp_path / "f.csv"
    p.write_bytes(b"hello")
    # Known SHA256 of "hello".
    assert sha256_of(p) == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"


def test_archive_uses_year_subfolder(tmp_path: Path) -> None:
    src = tmp_path / "HeartWatch-x.csv"
    src.write_bytes(b"hello")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    archived = archive_source_file(
        src, workspace, "heart", datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc)
    )
    assert archived == Path("sources/heart/2026/HeartWatch-x.csv")
    assert (workspace / archived).read_bytes() == b"hello"


def test_archive_handles_name_collision_with_sha_suffix(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources" / "heart" / "2026").mkdir(parents=True)
    (workspace / "sources" / "heart" / "2026" / "x.csv").write_bytes(b"old")

    src = tmp_path / "x.csv"
    src.write_bytes(b"different content")  # different SHA256
    archived = archive_source_file(
        src, workspace, "heart", datetime(2026, 8, 11, tzinfo=timezone.utc)
    )
    assert archived.name.startswith("x_")
    assert archived.name.endswith(".csv")
    assert archived.parent == Path("sources/heart/2026")
    # Both the original and the colliding file survive on disk.
    assert (workspace / "sources" / "heart" / "2026" / "x.csv").read_bytes() == b"old"
    assert (workspace / archived).read_bytes() == b"different content"


def test_archive_same_content_is_idempotent_path(tmp_path: Path) -> None:
    src = tmp_path / "x.csv"
    src.write_bytes(b"same")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    a1 = archive_source_file(
        src, workspace, "heart", datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    a2 = archive_source_file(
        src, workspace, "heart", datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    assert a1 == a2 == Path("sources/heart/2026/x.csv")


def test_register_source_file_inserts_and_returns_id(tmp_path: Path) -> None:
    conn = connect(tmp_path)
    apply_migrations(conn)
    sf_id, was_new = register_source_file(
        conn, "heart", Path("sources/heart/2026/x.csv"), "deadbeef"
    )
    conn.commit()
    assert was_new is True
    assert sf_id == 1
    sf_id2, was_new2 = register_source_file(
        conn, "heart", Path("other.csv"), "deadbeef"
    )
    assert sf_id2 == 1
    assert was_new2 is False
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_archive.py -v`
Expected: import error (`No module named 'somanex.ingest._archive'`).

- [ ] **Step 4: Implement `_archive.py`**

Create `src/somanex/ingest/_archive.py`:

```python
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
    if (workspace / dest_rel).exists():
        # Same name; only collide-rename if content differs.
        if (workspace / dest_rel).read_bytes() != src.read_bytes():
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

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_archive.py -v`
Expected: 5 passed.

- [ ] **Step 6: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/_archive.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/_archive.py tests/test_ingest/ && uv run mypy src/somanex/ingest/_archive.py`
Expected: clean.

- [ ] **Step 7: Commit**

```bash
git add src/somanex/ingest/_archive.py tests/test_ingest/__init__.py tests/test_ingest/conftest.py tests/test_ingest/test_archive.py
git commit -m "Add shared source-file archiving helpers (ADR-0007)"
```

> **Note on the shared module:** All four ingest plans (CPAP, HR, Sleep, Activity) have been aligned to create and import from this same `ingest/_archive.py`. Whichever plan executes first creates the file; the others extend its test suite and import from it. The archiving functions are identical across sources — only the `source_type` argument differs.

---

## Task 3: HeartWatch CSV parser

Parse one CSV file into a list of typed samples. No Store access, no segmentation yet. Tested with synthetic CSV bytes generated by a `conftest.py` helper.

**Files:**
- Modify: `src/somanex/ingest/heart.py` (replace the stub with the parser + dataclasses; later tasks add segmentation/write)
- Modify: `tests/test_ingest/conftest.py` (add `make_heartwatch_csv`)
- Create: `tests/test_ingest/test_heart.py`

**Interfaces:**
- Produces:
  - `HeartSample` dataclass: `ts_utc: datetime` (UTC-aware), `bpm: int`, `category: str`.
  - `CATEGORY_PRIORITY: tuple[str, ...]` — `("锻炼", "步行", "静息", "睡眠")` (highest first); all-false resolves to `"其他"`.
  - `HEARTWATCH_COLUMNS: tuple[str, ...]` — the 11 expected column headers, in order, so the parser can validate / map by name.
  - `SESSION_GAP_THRESHOLD_S: int` — `15 * 60` (used in Task 4; declared here as the module-level tunable per ADR-0006 Consequences).
  - `parse_heartwatch_csv(path: Path) -> list[HeartSample]` — reads the CSV, converts each row's `+08:00` timestamp to UTC, resolves `category` from the 4 boolean flags, returns samples in CSV order (Task 4 will sort). Raises `ValueError` on a malformed header.

**CSV column contract** (from ADR-0006 Context; the parser maps by header name so column order is not load-bearing, but the header set is):

| # | Header (zh)   | Meaning                         | Used? |
|---|---------------|---------------------------------|-------|
| 1 | 时间          | ISO timestamp with `+08:00`     | yes   |
| 2 | 心率          | bpm (int)                       | yes   |
| 3 | 睡眠          | bool flag                       | yes (category) |
| 4 | 静息          | bool flag                       | yes (category) |
| 5 | 步行          | bool flag                       | yes (category) |
| 6 | 锻炼          | bool flag                       | yes (category) |
| 7 | 类型          | text label (7 distinct values)  | no (not stored; the 4 flags carry the category) |
| 8 | (unused)      |                                 | no    |
| 9 | (unused)      |                                 | no    |
| 10| (unused)      |                                 | no    |
| 11| (unused)      |                                 | no    |

The two trailing unused columns from the ADR's "11-column" count are columns 8-11 (the ADR says "two columns unused" plus the `类型` label; the parser ignores any column whose header is not in the used set above).

- [ ] **Step 1: Add the synthetic CSV generator to conftest**

Append to `tests/test_ingest/conftest.py`:

```python
from __future__ import annotations

import csv
import io
from pathlib import Path


def _bool_csv(v: bool) -> str:
    """HeartWatch writes booleans as '是' / '否'."""
    return "是" if v else "否"


def make_heartwatch_csv(
    path: Path,
    rows: list[tuple[str, int, str]],
    *,
    include_extra_columns: bool = True,
) -> None:
    """Write a synthetic HeartWatch CSV.

    Each row is ``(iso_local, bpm, category)`` where ``category`` is one of
    ``"睡眠" | "静息" | "步行" | "锻炼" | "其他"``. The generator expands the
    single category into the 4 boolean flag columns. ``iso_local`` carries the
    ``+08:00`` offset, matching real HeartWatch exports.

    ``include_extra_columns`` adds the ``类型`` label and the trailing unused
    columns so the parser is exercised against the real 11-column shape.
    """
    headers = ["时间", "心率", "睡眠", "静息", "步行", "锻炼"]
    if include_extra_columns:
        headers += ["类型", "备注", "来源", "设备", "备份"]

    cat_flags = {
        "睡眠": (True, False, False, False),
        "静息": (False, True, False, False),
        "步行": (False, False, True, False),
        "锻炼": (False, False, False, True),
        "其他": (False, False, False, False),
    }

    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for iso_local, bpm, category in rows:
            sleep, rest, walk, exercise = cat_flags[category]
            line = [iso_local, bpm, _bool_csv(sleep), _bool_csv(rest),
                    _bool_csv(walk), _bool_csv(exercise)]
            if include_extra_columns:
                line += [category, "", "", "", ""]
            w.writerow(line)
```

- [ ] **Step 2: Write the failing tests**

Create `tests/test_ingest/test_heart.py`:

```python
"""Tests for Heart Rate Sample ingest (ADR-0006)."""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from pathlib import Path

from somanex.ingest.heart import (
    CATEGORY_PRIORITY,
    HeartSample,
    parse_heartwatch_csv,
)
from tests.test_ingest.conftest import make_heartwatch_csv


def _utc(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=timezone.utc)


def test_parse_reads_basic_rows(tmp_path: Path) -> None:
    p = tmp_path / "x.csv"
    # 2026-08-11 22:00:00 +08:00 == 2026-08-11 14:00:00 UTC
    make_heartwatch_csv(p, [("2026-08-11 22:00:00 +08:00", 60, "睡眠")])
    samples = parse_heartwatch_csv(p)
    assert len(samples) == 1
    assert samples[0] == HeartSample(ts_utc=_utc(2026, 8, 11, 14, 0), bpm=60, category="睡眠")


def test_parse_converts_offset_to_utc(tmp_path: Path) -> None:
    p = tmp_path / "x.csv"
    make_heartwatch_csv(p, [
        ("2026-08-12 06:30:00 +08:00", 72, "静息"),
        ("2026-08-12 07:00:00 +08:00", 110, "锻炼"),
    ])
    samples = parse_heartwatch_csv(p)
    assert samples[0].ts_utc == _utc(2026, 8, 11, 22, 30)
    assert samples[1].ts_utc == _utc(2026, 8, 11, 23, 0)
    assert samples[0].bpm == 72
    assert samples[1].category == "锻炼"


def test_parse_exercise_dominates_when_multiple_flags(tmp_path: Path) -> None:
    # Synthesize a row with both 睡眠 and 锻炼 true (abnormal but tests the
    # priority resolution). We write the CSV by hand to set overlapping flags.
    p = tmp_path / "x.csv"
    p.write_text(
        "\ufeff时间,心率,睡眠,静息,步行,锻炼,类型\n"
        "2026-08-11 22:00:00 +08:00,90,是,否,是,是,提高的\n",
        encoding="utf-8",
    )
    samples = parse_heartwatch_csv(p)
    assert samples[0].category == "锻炼"  # highest priority


def test_parse_all_false_flags_resolves_to_other(tmp_path: Path) -> None:
    p = tmp_path / "x.csv"
    p.write_text(
        "\ufeff时间,心率,睡眠,静息,步行,锻炼,类型\n"
        "2026-08-11 22:00:00 +08:00,65,否,否,否,否,低心率\n",
        encoding="utf-8",
    )
    samples = parse_heartwatch_csv(p)
    assert samples[0].category == "其他"


def test_parse_category_priority_constant() -> None:
    # 锻炼 > 步行 > 静息 > 睡眠
    assert CATEGORY_PRIORITY == ("锻炼", "步行", "静息", "睡眠")


def test_parse_handles_utf8_bom(tmp_path: Path) -> None:
    # Real HeartWatch CSVs ship with a UTF-8 BOM; the parser must tolerate it.
    p = tmp_path / "x.csv"
    make_heartwatch_csv(p, [("2026-08-11 22:00:00 +08:00", 60, "睡眠")])
    samples = parse_heartwatch_csv(p)
    assert len(samples) == 1


def test_parse_raises_on_missing_required_header(tmp_path: Path) -> None:
    p = tmp_path / "x.csv"
    p.write_text(
        "\ufeffwrong,header,row\n1,2,3\n",
        encoding="utf-8",
    )
    import pytest
    with pytest.raises(ValueError):
        parse_heartwatch_csv(p)
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_heart.py -v`
Expected: import error (`No module named 'somanex.ingest.heart'` — the current file is a stub without these symbols).

- [ ] **Step 4: Implement the parser**

Overwrite `src/somanex/ingest/heart.py` (preserving the module docstring's intent) with:

```python
"""Ingest: Heart Rate Sample data from HeartWatch CSV exports (ADR-0006).

A Heart Rate Sample session is a maximal run of samples where every adjacent
pair is ≤ 15 minutes apart (ADR-0006 Decision §1). Sessions are stored as one
``heart_rate_sessions`` row whose ``blob`` is a MessagePack BLOB of
``[(ts_iso_utc, bpm, category), ...]`` with inline summary columns (Decision
§2). Samples dedup by ISO timestamp across files (Decision §3), and provenance
is many-to-many (Decision §4).
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

# Empirical threshold (ADR-0006 Context): 95% of real inter-sample gaps are
# under 15 min; > 15 min separates "wearing" from "charging/off-wrist".
# Tunable here without a schema change (ADR-0006 Consequences).
SESSION_GAP_THRESHOLD_S = 15 * 60

# The four HeartWatch boolean flag columns, highest-priority first. When flags
# overlap (abnormal), the first match wins. ADR-0006 does not pin the tiebreak;
# exercise is chosen as dominant because it is the rarest and most salient.
CATEGORY_PRIORITY: tuple[str, ...] = ("锻炼", "步行", "静息", "睡眠")
_FALLBACK_CATEGORY = "其他"

# Map a category label to the boolean column that asserts it.
_CATEGORY_TO_FLAG = {
    "睡眠": "睡眠",
    "静息": "静息",
    "步行": "步行",
    "锻炼": "锻炼",
}

# Required headers (the parser maps by name, so order in the file is irrelevant).
_REQUIRED_HEADERS = ("时间", "心率", "睡眠", "静息", "步行", "锻炼")
_BOOL_TRUE = "是"


@dataclass(frozen=True)
class HeartSample:
    """One parsed HeartWatch row."""

    ts_utc: datetime  # UTC-aware
    bpm: int
    category: str


def _resolve_category(flags: dict[str, bool]) -> str:
    """Pick the highest-priority true flag; fall back to ``其他``."""
    for cat in CATEGORY_PRIORITY:
        if flags.get(_CATEGORY_TO_FLAG[cat], False):
            return cat
    return _FALLBACK_CATEGORY


def parse_heartwatch_csv(path: Path) -> list[HeartSample]:
    """Parse a HeartWatch CSV into ``HeartSample`` rows (CSV order, unsorted).

    Converts the ``+08:00`` (or any offset) timestamp to UTC at parse time.
    Raises ``ValueError`` if a required header is missing.
    """
    # utf-8-sig transparently strips a UTF-8 BOM if present.
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        headers = reader.fieldnames or ()
        missing = [h for h in _REQUIRED_HEADERS if h not in headers]
        if missing:
            raise ValueError(
                f"{path}: missing required HeartWatch header(s): {missing}"
            )

        samples: list[HeartSample] = []
        for row in reader:
            ts_raw = (row["时间"] or "").strip()
            bpm_raw = (row["心率"] or "").strip()
            if not ts_raw or not bpm_raw:
                continue  # skip blank trailing rows
            ts_local = datetime.fromisoformat(ts_raw)  # native offset parse
            ts_utc = ts_local.astimezone(timezone.utc)
            flags = {h: (row[h] == _BOOL_TRUE) for h in ("睡眠", "静息", "步行", "锻炼")}
            samples.append(
                HeartSample(
                    ts_utc=ts_utc,
                    bpm=int(bpm_raw),
                    category=_resolve_category(flags),
                )
            )
        return samples
```

Add `from datetime import timezone` to the imports at the top of `heart.py` (merge with `from datetime import datetime`).

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_heart.py -v`
Expected: 7 passed.

- [ ] **Step 6: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/heart.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/heart.py tests/test_ingest/ && uv run mypy src/somanex/ingest/heart.py`
Expected: clean.

- [ ] **Step 7: Commit**

```bash
git add src/somanex/ingest/heart.py tests/test_ingest/conftest.py tests/test_ingest/test_heart.py
git commit -m "Add HeartWatch CSV parser (ADR-0006)"
```

---

## Task 4: Session segmentation (15-minute gap rule)

Pure function: given a list of samples (possibly from multiple files), split into sessions at gaps > 15 minutes. Sessions are NOT split by calendar day (cross-midnight stays one). This task adds no Store access.

**Files:**
- Modify: `src/somanex/ingest/heart.py` (add `HeartSession` dataclass + `segment_into_sessions`)
- Modify: `tests/test_ingest/test_heart.py` (add segmentation tests)

**Interfaces:**
- Produces:
  - `HeartSession` dataclass: `started_at: datetime`, `ended_at: datetime`, `samples: list[HeartSample]` (sorted by `ts_utc`, duplicates already removed by the caller in Task 6 — segmentation assumes unique timestamps).
  - `segment_into_sessions(samples: list[HeartSample]) -> list[HeartSession]` — sorts by `ts_utc`, then splits wherever `samples[i+1].ts_utc - samples[i].ts_utc > SESSION_GAP_THRESHOLD_S`. Returns sessions sorted by `started_at`. Empty input returns `[]`.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_heart.py`:

```python
from somanex.ingest.heart import (
    SESSION_GAP_THRESHOLD_S,
    HeartSession,
    segment_into_sessions,
)


def _sample_at(y, mo, d, h, mi, bpm=60, category="静息"):
    return HeartSample(ts_utc=_utc(y, mo, d, h, mi), bpm=bpm, category=category)


def test_segment_single_continuous_run_is_one_session() -> None:
    samples = [
        _sample_at(2026, 8, 11, 22, 0),
        _sample_at(2026, 8, 11, 22, 5),
        _sample_at(2026, 8, 11, 22, 10),
        _sample_at(2026, 8, 11, 22, 15),  # exactly 15 min from previous — within threshold
    ]
    sessions = segment_into_sessions(samples)
    assert len(sessions) == 1
    assert sessions[0].started_at == _utc(2026, 8, 11, 22, 0)
    assert sessions[0].ended_at == _utc(2026, 8, 11, 22, 15)
    assert len(sessions[0].samples) == 4


def test_segment_splits_at_gap_over_threshold() -> None:
    samples = [
        _sample_at(2026, 8, 11, 22, 0),
        _sample_at(2026, 8, 11, 22, 10),
        # 20-minute gap — breaks the session.
        _sample_at(2026, 8, 11, 22, 30),
        _sample_at(2026, 8, 11, 22, 40),
    ]
    sessions = segment_into_sessions(samples)
    assert len(sessions) == 2
    assert sessions[0].samples == samples[:2]
    assert sessions[1].samples == samples[2:]


def test_segment_does_not_split_across_midnight() -> None:
    # Cross-midnight wear with ≤ 15 min gaps stays one session (ADR-0006 §1).
    samples = [
        _sample_at(2026, 8, 11, 23, 50),
        _sample_at(2026, 8, 12, 0, 0),    # 10 min
        _sample_at(2026, 8, 12, 0, 10),   # 10 min
    ]
    sessions = segment_into_sessions(samples)
    assert len(sessions) == 1
    assert sessions[0].started_at.day == 11
    assert sessions[0].ended_at.day == 12


def test_segment_sorts_unsorted_input() -> None:
    samples = [
        _sample_at(2026, 8, 11, 22, 10),
        _sample_at(2026, 8, 11, 22, 0),
        _sample_at(2026, 8, 11, 22, 5),
    ]
    sessions = segment_into_sessions(samples)
    assert len(sessions) == 1
    assert [s.ts_utc for s in sessions[0].samples] == [
        _utc(2026, 8, 11, 22, 0),
        _utc(2026, 8, 11, 22, 5),
        _utc(2026, 8, 11, 22, 10),
    ]


def test_segment_empty_input_returns_empty() -> None:
    assert segment_into_sessions([]) == []


def test_segment_threshold_is_15_minutes() -> None:
    assert SESSION_GAP_THRESHOLD_S == 15 * 60 == 900
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_heart.py -v -k segment`
Expected: import error for `HeartSession`, `segment_into_sessions`.

- [ ] **Step 3: Implement segmentation**

Append to `src/somanex/ingest/heart.py`:

```python
@dataclass(frozen=True)
class HeartSession:
    """One continuous-wear segment: samples with no gap > 15 min between them."""

    started_at: datetime
    ended_at: datetime
    samples: list[HeartSample]


def segment_into_sessions(samples: list[HeartSample]) -> list[HeartSession]:
    """Sort samples by timestamp and split at gaps > ``SESSION_GAP_THRESHOLD_S``.

    Sessions are NOT split by calendar day (ADR-0006 §1). Returns sessions in
    ascending ``started_at`` order. Assumes timestamps are unique (the caller
    deduplicates in Task 6); duplicates would be adjacent after sort and are
    tolerated as zero-gap neighbors.
    """
    if not samples:
        return []

    ordered = sorted(samples, key=lambda s: s.ts_utc)
    sessions: list[HeartSession] = []
    current: list[HeartSample] = [ordered[0]]

    for prev, cur in zip(ordered, ordered[1:]):
        gap = (cur.ts_utc - prev.ts_utc).total_seconds()
        if gap > SESSION_GAP_THRESHOLD_S:
            sessions.append(
                HeartSession(
                    started_at=current[0].ts_utc,
                    ended_at=current[-1].ts_utc,
                    samples=current,
                )
            )
            current = []
        current.append(cur)

    sessions.append(
        HeartSession(
            started_at=current[0].ts_utc,
            ended_at=current[-1].ts_utc,
            samples=current,
        )
    )
    return sessions
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_heart.py -v`
Expected: all pass (13 tests: 7 from Task 3 + 6 new).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/heart.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/heart.py tests/test_ingest/ && uv run mypy src/somanex/ingest/heart.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/heart.py tests/test_ingest/test_heart.py
git commit -m "Add 15-min-gap session segmentation (ADR-0006)"
```

---

## Task 5: MessagePack BLOB encoding + inline summary stats

Encode one `HeartSession` into the BLOB bytes + the inline summary columns (`sample_count`, `bpm_mean/min/max`). Pure function, no Store access.

**Files:**
- Modify: `src/somanex/ingest/heart.py` (add `SessionBlob` dataclass + `encode_session_blob`)
- Modify: `tests/test_ingest/test_heart.py` (add BLOB tests)

**Interfaces:**
- Produces:
  - `SessionBlob` dataclass: `blob: bytes`, `sample_count: int`, `bpm_mean: float | None`, `bpm_min: float | None`, `bpm_max: float | None`. (Stats are `None` only for an empty session, which should not occur in practice — segmentation always yields ≥1 sample — but the type stays nullable to match the schema.)
  - `encode_session_blob(session: HeartSession) -> SessionBlob` — builds the MessagePack BLOB of `[(ts_iso_utc, bpm, category), ...]` and computes the three bpm stats. `ts_iso_utc` is formatted as `"%Y-%m-%dT%H:%M:%S.") + f"{ms}Z"` (millisecond precision, matching the store convention).

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_heart.py`:

```python
import msgpack

from somanex.ingest.heart import SessionBlob, encode_session_blob


def _session(samples):
    """Wrap samples into a HeartSession spanning their min/max timestamps."""
    ordered = sorted(samples, key=lambda s: s.ts_utc)
    return HeartSession(
        started_at=ordered[0].ts_utc,
        ended_at=ordered[-1].ts_utc,
        samples=ordered,
    )


def test_encode_blob_round_trips_samples() -> None:
    session = _session([
        _sample_at(2026, 8, 11, 22, 0, bpm=60, category="睡眠"),
        _sample_at(2026, 8, 11, 22, 5, bpm=62, category="静息"),
    ])
    out = encode_session_blob(session)
    decoded = msgpack.unpackb(out.blob, raw=False)
    # msgpack.unpackb returns lists, not tuples; compare element-wise.
    assert decoded == [
        ["2026-08-11T22:00:00.000Z", 60, "睡眠"],
        ["2026-08-11T22:05:00.000Z", 62, "静息"],
    ]


def test_encode_blob_summary_stats() -> None:
    session = _session([
        _sample_at(2026, 8, 11, 22, 0, bpm=60),
        _sample_at(2026, 8, 11, 22, 5, bpm=80),
        _sample_at(2026, 8, 11, 22, 10, bpm=100),
    ])
    out = encode_session_blob(session)
    assert out.sample_count == 3
    assert out.bpm_min == 60
    assert out.bpm_max == 100
    assert out.bpm_mean == pytest.approx(80.0)


def test_encode_blob_single_sample() -> None:
    session = _session([_sample_at(2026, 8, 11, 22, 0, bpm=72)])
    out = encode_session_blob(session)
    assert out.sample_count == 1
    assert out.bpm_mean == 72
    assert out.bpm_min == 72
    assert out.bpm_max == 72
    decoded = msgpack.unpackb(out.blob, raw=False)
    assert len(decoded) == 1


import pytest  # noqa: E402 (placed late to keep the blob tests grouped)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_heart.py -v -k encode`
Expected: import error for `SessionBlob`, `encode_session_blob`.

- [ ] **Step 3: Implement the BLOB encoder**

Append to `src/somanex/ingest/heart.py`:

```python
import msgpack


@dataclass(frozen=True)
class SessionBlob:
    """Encoded BLOB + inline summary columns for one heart_rate_sessions row."""

    blob: bytes
    sample_count: int
    bpm_mean: float | None
    bpm_min: float | None
    bpm_max: float | None


def _fmt_utc_iso(dt: datetime) -> str:
    """Format a UTC-aware datetime as the store's ISO-8601 millisecond string."""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def encode_session_blob(session: HeartSession) -> SessionBlob:
    """Build the MessagePack BLOB and inline bpm summary for one session.

    The BLOB layout is ``[(ts_iso_utc, bpm, category), ...]`` (ADR-0006 §2).
    """
    tuples = [
        (_fmt_utc_iso(s.ts_utc), s.bpm, s.category) for s in session.samples
    ]
    bpms = [s.bpm for s in session.samples]
    count = len(bpms)
    return SessionBlob(
        blob=msgpack.packb(tuples, use_bin_type=True),
        sample_count=count,
        bpm_mean=(sum(bpms) / count) if count else None,
        bpm_min=float(min(bpms)) if count else None,
        bpm_max=float(max(bpms)) if count else None,
    )
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_heart.py -v`
Expected: all pass (16 tests: 13 + 3 new).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/heart.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/heart.py tests/test_ingest/ && uv run mypy src/somanex/ingest/heart.py`
Expected: clean. (The `import pytest` at the bottom of the test file is flagged by E402 — keep the `# noqa: E402` comment.)

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/heart.py tests/test_ingest/test_heart.py
git commit -m "Add MessagePack BLOB encoding + inline summary (ADR-0006)"
```

---

## Task 6: Cross-file dedup + Store write + provenance

The core ingest write path. Given a freshly parsed file's samples, dedup against samples already in the Store for overlapping timestamps (last-write-wins), re-segment, UPSERT affected sessions, and write provenance rows.

**Files:**
- Modify: `src/somanex/ingest/heart.py` (add `_load_existing_samples`, `_dedup_last_write_wins`, `_local_date`, `_upsert_session`, `_upsert_provenance`, and the top-level `ingest_file`)
- Modify: `tests/test_ingest/test_heart.py` (add dedup + write + idempotency + provenance tests)

**Interfaces:**
- Produces:
  - `ingest_file(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int` — top-level entry: process one HeartWatch CSV. Returns the number of sessions written or updated. This is the function the dispatcher (Task 8) calls.

**Dedup algorithm (last-write-wins by timestamp):**

1. Parse the new file → `new_samples: list[HeartSample]`.
2. Determine the new file's `[min_ts, max_ts]` span.
3. Load every existing session that overlaps that span (sessions whose `[started_at, ended_at]` intersects `[min_ts, max_ts]`), decode their BLOBs into `existing_samples: dict[ts_iso, HeartSample]`.
4. Merge: start from `existing_samples`, overwrite with every sample in `new_samples` (last-write-wins by timestamp), producing `merged: dict[ts_iso, HeartSample]`.
5. Re-segment the merged samples into sessions via `segment_into_sessions`.
6. For each resulting session, UPSERT into `heart_rate_sessions` (key = `started_at`); for the new file's contribution, count how many of its samples survived in each session it overlaps and write those counts into `heart_rate_session_sources`.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_heart.py`:

```python
import sqlite3
from zoneinfo import ZoneInfo

from somanex.ingest.heart import ingest_file
from somanex.store.db import apply_migrations, connect


def _workspace(tmp_path: Path):
    ws = tmp_path / "ws"
    (ws / "sources").mkdir(parents=True)
    conn = connect(ws)
    apply_migrations(conn)
    return ws, conn


def test_ingest_file_writes_one_session_row(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    p = tmp_path / "x.csv"
    make_heartwatch_csv(p, [
        ("2026-08-11 22:00:00 +08:00", 60, "睡眠"),
        ("2026-08-11 22:05:00 +08:00", 62, "睡眠"),
        ("2026-08-11 22:10:00 +08:00", 58, "睡眠"),
    ])
    n = ingest_file(p, conn, ws, ZoneInfo("Asia/Shanghai"))
    conn.commit()
    assert n == 1
    row = conn.execute("SELECT * FROM heart_rate_sessions").fetchone()
    assert row["sample_count"] == 3
    assert row["bpm_min"] == 58
    assert row["bpm_max"] == 62
    # local_date derived from started_at in workspace tz (Asia/Shanghai).
    # started_at UTC = 2026-08-11T14:00:00Z => +08:00 = 2026-08-11 22:00.
    assert row["local_date"] == "2026-08-11"
    assert row["started_at"] == "2026-08-11T14:00:00.000Z"


def test_ingest_file_archives_and_registers_source(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    p = tmp_path / "HeartWatch-2026.csv"
    make_heartwatch_csv(p, [("2026-08-11 22:00:00 +08:00", 60, "睡眠")])
    ingest_file(p, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    rows = conn.execute(
        "SELECT source_type, path FROM source_files"
    ).fetchall()
    assert len(rows) == 1
    assert rows[0]["source_type"] == "heart"
    assert "sources/heart/2026/HeartWatch-2026.csv" in rows[0]["path"]
    assert (ws / rows[0]["path"]).exists()


def test_ingest_file_idempotent_on_rerun(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    p = tmp_path / "x.csv"
    make_heartwatch_csv(p, [("2026-08-11 22:00:00 +08:00", 60, "睡眠")])
    n1 = ingest_file(p, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    n2 = ingest_file(p, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    # Re-ingesting the same file: SHA256 dedup short-circuits at the file level.
    assert n1 == 1
    assert n2 == 0
    rows = conn.execute("SELECT * FROM heart_rate_sessions").fetchall()
    assert len(rows) == 1
    sf = conn.execute("SELECT COUNT(*) AS n FROM source_files").fetchone()["n"]
    assert sf == 1


def test_ingest_file_cross_file_dedup_last_write_wins(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    # File A: timestamp T with bpm 60.
    pa = tmp_path / "a.csv"
    make_heartwatch_csv(pa, [("2026-08-11 22:00:00 +08:00", 60, "睡眠")])
    ingest_file(pa, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    # File B: same timestamp T, different bpm (75) — last-write-wins.
    pb = tmp_path / "b.csv"
    make_heartwatch_csv(pb, [("2026-08-11 22:00:00 +08:00", 75, "睡眠")])
    ingest_file(pb, conn, ws, ZoneInfo("UTC"))
    conn.commit()

    rows = conn.execute("SELECT * FROM heart_rate_sessions").fetchall()
    assert len(rows) == 1  # one session, one sample (deduped)
    import msgpack
    decoded = msgpack.unpackb(rows[0]["blob"], raw=False)
    # msgpack.unpackb returns lists; the single deduped sample overwrote bpm 60->75.
    assert decoded == [["2026-08-11T14:00:00.000Z", 75, "睡眠"]]
    assert rows[0]["bpm_mean"] == 75


def test_ingest_file_provenance_records_per_file_contribution(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    # File A: two samples 10 min apart (one session).
    pa = tmp_path / "a.csv"
    make_heartwatch_csv(pa, [
        ("2026-08-11 22:00:00 +08:00", 60, "睡眠"),
        ("2026-08-11 22:10:00 +08:00", 62, "睡眠"),
    ])
    ingest_file(pa, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    # File B: one new sample within the same session window.
    pb = tmp_path / "b.csv"
    make_heartwatch_csv(pb, [
        ("2026-08-11 22:05:00 +08:00", 64, "睡眠"),
    ])
    ingest_file(pb, conn, ws, ZoneInfo("UTC"))
    conn.commit()

    session_id = conn.execute(
        "SELECT id FROM heart_rate_sessions"
    ).fetchone()["id"]
    prov = conn.execute(
        "SELECT source_file_id, sample_count FROM heart_rate_session_sources "
        "WHERE session_id = ? ORDER BY source_file_id",
        (session_id,),
    ).fetchall()
    # Two provenance rows (one per source file), each with its own count.
    assert len(prov) == 2
    counts = {r["source_file_id"]: r["sample_count"] for r in prov}
    # File a contributed 2 samples; file b contributed 1. Neither overlaps the
    # other's timestamps here, so both counts reflect their full contribution.
    assert sorted(counts.values()) == [1, 2]
    # The session BLOB holds all 3 deduped samples.
    import msgpack
    blob = conn.execute(
        "SELECT blob FROM heart_rate_sessions WHERE id = ?", (session_id,)
    ).fetchone()["blob"]
    assert len(msgpack.unpackb(blob, raw=False)) == 3


def test_ingest_file_local_date_in_workspace_tz(tmp_path: Path) -> None:
    # Sample at 2026-08-11 23:30 UTC => 2026-08-12 07:30 in Asia/Shanghai.
    ws, conn = _workspace(tmp_path)
    p = tmp_path / "x.csv"
    # 2026-08-12 07:30:00 +08:00 == 2026-08-11 23:30:00 UTC
    make_heartwatch_csv(p, [("2026-08-12 07:30:00 +08:00", 60, "静息")])
    ingest_file(p, conn, ws, ZoneInfo("Asia/Shanghai"))
    conn.commit()
    row = conn.execute("SELECT local_date FROM heart_rate_sessions").fetchone()
    assert row["local_date"] == "2026-08-12"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_heart.py -v -k ingest_file`
Expected: import error for `ingest_file`.

- [ ] **Step 3: Implement the dedup + write path**

Append to `src/somanex/ingest/heart.py`:

```python
import sqlite3
from zoneinfo import ZoneInfo

import msgpack

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of


def _local_date(started_utc: datetime, local_tz: ZoneInfo) -> str:
    """Workspace-local 'YYYY-MM-DD' derived from a UTC started_at (ADR-0006)."""
    return started_utc.astimezone(local_tz).strftime("%Y-%m-%d")


def _load_overlapping_samples(
    conn: sqlite3.Connection, min_ts: datetime, max_ts: datetime
) -> dict[str, HeartSample]:
    """Return ``{ts_iso: HeartSample}`` for every existing session overlapping
    the ``[min_ts, max_ts]`` span. Decodes BLOBs lazily.
    """
    min_iso = _fmt_utc_iso(min_ts)
    max_iso = _fmt_utc_iso(max_ts)
    # Sessions whose [started_at, ended_at] intersects [min_iso, max_iso].
    rows = conn.execute(
        "SELECT blob FROM heart_rate_sessions "
        "WHERE started_at <= ? AND ended_at >= ?",
        (max_iso, min_iso),
    ).fetchall()
    out: dict[str, HeartSample] = {}
    for r in rows:
        for ts_iso, bpm, category in msgpack.unpackb(r["blob"], raw=False):
            # ts_iso already UTC ISO; round-trip back to a datetime for HeartSample.
            dt = datetime.strptime(ts_iso, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
                tzinfo=timezone.utc
            )
            out[ts_iso] = HeartSample(ts_utc=dt, bpm=int(bpm), category=str(category))
    return out


def _dedup_last_write_wins(
    existing: dict[str, HeartSample], incoming: list[HeartSample]
) -> dict[str, HeartSample]:
    """Merge existing samples with incoming; incoming wins on timestamp clash."""
    merged = dict(existing)
    for s in incoming:
        merged[_fmt_utc_iso(s.ts_utc)] = s
    return merged


def _upsert_session(
    conn: sqlite3.Connection,
    session: HeartSession,
    blob: SessionBlob,
    local_tz: ZoneInfo,
) -> int:
    """UPSERT one session row keyed by ``started_at``; return its id."""
    conn.execute(
        "INSERT INTO heart_rate_sessions "
        "(started_at, ended_at, local_date, blob, sample_count, "
        " bpm_mean, bpm_min, bpm_max) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(started_at) DO UPDATE SET "
        " ended_at = excluded.ended_at, local_date = excluded.local_date, "
        " blob = excluded.blob, sample_count = excluded.sample_count, "
        " bpm_mean = excluded.bpm_mean, bpm_min = excluded.bpm_min, "
        " bpm_max = excluded.bpm_max",
        (
            _fmt_utc_iso(session.started_at),
            _fmt_utc_iso(session.ended_at),
            _local_date(session.started_at, local_tz),
            blob.blob,
            blob.sample_count,
            blob.bpm_mean,
            blob.bpm_min,
            blob.bpm_max,
        ),
    )
    row = conn.execute(
        "SELECT id FROM heart_rate_sessions WHERE started_at = ?",
        (_fmt_utc_iso(session.started_at),),
    ).fetchone()
    return int(row["id"])


def _upsert_provenance(
    conn: sqlite3.Connection,
    session_id: int,
    source_file_id: int,
    sample_count: int,
) -> None:
    """Link a session to a source file with its per-file sample contribution.

    Uses ``ON CONFLICT DO UPDATE`` so re-ingest refreshes ``sample_count`` (the
    count can change when cross-file dedup shifts). See Global Constraints.
    """
    conn.execute(
        "INSERT INTO heart_rate_session_sources "
        "(session_id, source_file_id, sample_count) VALUES (?, ?, ?) "
        "ON CONFLICT(session_id, source_file_id) DO UPDATE SET "
        " sample_count = excluded.sample_count",
        (session_id, source_file_id, sample_count),
    )


def ingest_file(
    path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Ingest one HeartWatch CSV; return the number of sessions written/updated.

    Returns 0 (and writes nothing) if the file's SHA256 is already registered
    (file-level idempotency, ADR-0001).
    """
    digest = sha256_of(path)
    # File-level dedup short-circuit BEFORE archiving/registration.
    existing = conn.execute(
        "SELECT id FROM source_files WHERE sha256 = ?", (digest,)
    ).fetchone()
    if existing is not None:
        return 0

    new_samples = parse_heartwatch_csv(path)
    if not new_samples:
        # Nothing parseable; still archive + register so we don't re-read it.
        earliest = datetime(1970, 1, 1, tzinfo=timezone.utc)
    else:
        earliest = min(s.ts_utc for s in new_samples)

    archive_rel = archive_source_file(path, workspace, "heart", earliest)
    source_file_id, _ = register_source_file(conn, "heart", archive_rel, digest)

    if not new_samples:
        return 0

    # Cross-file dedup: load overlapping existing samples, merge (last-write-wins).
    min_ts = min(s.ts_utc for s in new_samples)
    max_ts = max(s.ts_utc for s in new_samples)
    existing_samples = _load_overlapping_samples(conn, min_ts, max_ts)
    merged = _dedup_last_write_wins(existing_samples, new_samples)

    # Re-segment the merged set; write each session + provenance.
    incoming_ts_set = {_fmt_utc_iso(s.ts_utc) for s in new_samples}
    sessions = segment_into_sessions(list(merged.values()))
    written = 0
    for session in sessions:
        blob = encode_session_blob(session)
        session_id = _upsert_session(conn, session, blob, local_tz)
        # Count how many of THIS file's samples landed in this session.
        kept = sum(
            1 for s in session.samples if _fmt_utc_iso(s.ts_utc) in incoming_ts_set
        )
        if kept > 0:
            _upsert_provenance(conn, session_id, source_file_id, kept)
        written += 1
    return written
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_heart.py -v`
Expected: all pass (22 tests: 16 + 6 new).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/heart.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/heart.py tests/test_ingest/ && uv run mypy src/somanex/ingest/heart.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/heart.py tests/test_ingest/test_heart.py
git commit -m "Add cross-file dedup, Store write, provenance for HR ingest (ADR-0006)"
```

---

## Task 7: Dispatch + CLI wiring

Route `somanex ingest <path>` to `ingest.heart.ingest_file` when the path is a HeartWatch CSV under a `heart/` directory. This task either **creates** `dispatch.py` (if the CPAP plan has not landed) or **extends** it (if it has) — see the File Structure coordination note.

**Files:**
- Create-or-extend: `src/somanex/ingest/dispatch.py`
- Modify: `src/somanex/cli.py` (`ingest` command body)

**Interfaces:**
- Produces:
  - `dispatch(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int` — routes a file or directory. For Heart Rate, accepts either a single `.csv` file or a directory of CSVs (e.g. `heart/`); calls `ingest_file` on each HeartWatch CSV found. Returns the total number of sessions written/updated.

- [ ] **Step 1: Write the failing test**

Append to `tests/test_ingest/test_heart.py`:

```python
from somanex.ingest.dispatch import dispatch


def test_dispatch_routes_single_heart_csv(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    p = tmp_path / "x.csv"
    make_heartwatch_csv(p, [("2026-08-11 22:00:00 +08:00", 60, "睡眠")])
    n = dispatch(p, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    assert n == 1
    assert conn.execute("SELECT COUNT(*) AS c FROM heart_rate_sessions").fetchone()["c"] == 1


def test_dispatch_walks_heart_directory(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    heart_dir = tmp_path / "heart"
    heart_dir.mkdir()
    make_heartwatch_csv(
        heart_dir / "a.csv",
        [("2026-08-11 22:00:00 +08:00", 60, "睡眠")],
    )
    make_heartwatch_csv(
        heart_dir / "b.csv",
        [("2026-08-12 06:00:00 +08:00", 72, "静息")],
    )
    n = dispatch(heart_dir, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    assert n == 2  # two separate sessions (the two timestamps are > 15 min apart)


def test_dispatch_ignores_non_csv_in_heart_dir(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    heart_dir = tmp_path / "heart"
    heart_dir.mkdir()
    (heart_dir / "notes.txt").write_text("not a csv")
    make_heartwatch_csv(
        heart_dir / "a.csv",
        [("2026-08-11 22:00:00 +08:00", 60, "睡眠")],
    )
    n = dispatch(heart_dir, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    assert n == 1
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_heart.py -v -k dispatch`
Expected: import error for `somanex.ingest.dispatch` (if this plan lands first) or for a missing heart branch (if CPAP landed first).

- [ ] **Step 3: Implement (or extend) the dispatcher**

If `src/somanex/ingest/dispatch.py` does not exist, create it with:

```python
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


def dispatch(
    path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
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
```

If `dispatch.py` **already exists** (CPAP plan landed first), do not overwrite it — instead add the two Heart Rate branches above (the single-CSV branch and the CSV-directory branch) ahead of the CPAP branch, and import `ingest_file` lazily inside each branch. Leave the CPAP `ingest_night` branch untouched.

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
    typer.echo(f"Ingested {n} session(s).")
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_heart.py -v`
Expected: all pass (25 tests: 22 + 3 dispatch).

- [ ] **Step 6: Smoke-test the CLI end-to-end**

Run (creates a temp workspace, runs the CLI against a synthetic heart dir):

```bash
uv run python -c "
import subprocess, tempfile, os
from pathlib import Path
import sys
sys.path.insert(0, 'tests/test_ingest')
from conftest import make_heartwatch_csv

with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    heart = tmp / 'heart'
    heart.mkdir()
    make_heartwatch_csv(heart / 'a.csv', [('2026-08-11 22:00:00 +08:00', 60, '睡眠')])
    os.chdir(tmp)
    r = subprocess.run(['uv', 'run', 'somanex', 'ingest', 'heart'], capture_output=True, text=True)
    print('STDOUT:', r.stdout)
    print('STDERR:', r.stderr)
    print('RC:', r.returncode)
    assert r.returncode == 0, r.stderr
    assert 'Ingested 1 session' in r.stdout
print('CLI smoke test OK')
"
```

Expected: prints `CLI smoke test OK`. (Validates the typer wiring, that `somanex ingest heart` reaches `dispatch` → `ingest_file`, and that the Store + archive get written.)

- [ ] **Step 7: Lint, type-check, full suite**

Run: `uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest`
Expected: all green.

- [ ] **Step 8: Commit**

```bash
git add src/somanex/ingest/dispatch.py src/somanex/cli.py tests/test_ingest/test_heart.py
git commit -m "Add heart-rate dispatch + wire ingest CLI (ADR-0006)"
```

---

## Task 8: Docs touch-up

**Files:**
- Modify: `AGENTS.md` (Status section — mention Heart Rate ingest is now implemented)

- [ ] **Step 1: Update AGENTS.md status**

In `AGENTS.md`, find the "Status: pre-alpha" sentence (around line 27). Update it to reflect that Heart Rate ingest is now implemented. Preserve any status line edits the parallel CPAP/Sleep/Activity plans have already made — append Heart Rate to the implemented-sources list rather than rewriting it. The canonical phrasing if this plan lands alone:

> **Status: pre-alpha.** The Store layer (`store/db.py`, migration runner) and the Heart Rate Sample ingest layer (`ingest/heart.py`, `ingest/_archive.py`, `ingest/dispatch.py`) are implemented; other sources (Sleep, Activity, CPAP, Body/OCR) and the `analyze`/`query`/`mcp` layers remain documented stubs.

If CPAP/Sleep/Activity landed first, append `Heart Rate Sample ingest (`ingest/heart.py`)` to whichever "implemented" list already exists.

- [ ] **Step 2: Verify the suite still passes**

Run: `uv run ruff check . && uv run mypy && uv run pytest`
Expected: green. (No code change in this task; just the doc update.)

- [ ] **Step 3: Commit**

```bash
git add AGENTS.md
git commit -m "Update AGENTS.md: Heart Rate Sample ingest is implemented"
```

---

## Self-Review (run after all tasks)

Before declaring the plan complete, verify:

- [ ] **Spec coverage (every Schema column → task)** — for `heart_rate_sessions`:
  - `id` — auto PK (Task 1 migration).
  - `started_at` — `HeartSession.started_at` (Task 4) → `_upsert_session` (Task 6).
  - `ended_at` — `HeartSession.ended_at` (Task 4) → `_upsert_session` (Task 6).
  - `local_date` — `_local_date(started_at, local_tz)` (Task 6), tested in `test_ingest_file_local_date_in_workspace_tz`.
  - `blob` — `encode_session_blob` (Task 5).
  - `sample_count` — `SessionBlob.sample_count` (Task 5).
  - `bpm_mean/min/max` — `SessionBlob.bpm_mean/min/max` (Task 5).

  For `heart_rate_session_sources`:
  - `session_id` — `_upsert_session` return value (Task 6).
  - `source_file_id` — `register_source_file` return value (Task 6).
  - `sample_count` — per-file kept-sample count in `ingest_file` (Task 6).

  For the four ADR-0006 Decision pillars:
  - §1 (session = ≤ 15 min gap, no day split) — `segment_into_sessions` + `SESSION_GAP_THRESHOLD_S` (Task 4), with cross-midnight test.
  - §2 (MessagePack BLOB + inline summary, same row) — `encode_session_blob` (Task 5); no separate summary table created.
  - §3 (cross-file dedup by timestamp) — `_load_overlapping_samples` + `_dedup_last_write_wins` (Task 6).
  - §4 (many-to-many provenance) — `heart_rate_session_sources` + `_upsert_provenance` (Tasks 1, 6).

- [ ] **Placeholder scan**: grep the plan for `TODO`, `TBD`, "implement later" — the only acceptable occurrences are (a) the `TODO` code comment inside the CLI about `somanex.toml` parsing (matches the existing scaffold's convention and the CPAP plan), and (b) the `NotImplementedError` for CPAP in `dispatch.py` (intentional cross-plan boundary). No executable step contains a placeholder.

- [ ] **Type consistency across tasks**:
  - `HeartSample` fields (`ts_utc`, `bpm`, `category`) match between Task 3 (definition) and Tasks 4/5/6 (use).
  - `HeartSession` fields (`started_at`, `ended_at`, `samples`) match between Task 4 (definition) and Tasks 5/6 (use).
  - `SessionBlob` fields (`blob`, `sample_count`, `bpm_mean`, `bpm_min`, `bpm_max`) match between Task 5 (definition) and Task 6 (`_upsert_session` reads them).
  - `ingest_file(path, conn, workspace, local_tz)` signature is identical in Task 6 (definition) and Task 7 (`dispatch` calls it).
  - `dispatch(path, conn, workspace, local_tz)` signature matches between Task 7 (definition) and the CLI wiring (Task 7 Step 4).

- [ ] **ADR-0006 conformance**:
  - The `0002` migration filename matches the ADR-order convention (0006→0002).
  - Sessions are NOT split by calendar day (`test_segment_does_not_split_across_midnight`).
  - `local_date` is workspace-tz, not UTC (`test_ingest_file_local_date_in_workspace_tz`).
  - The BLOB layout is exactly `[(ts_iso_utc, bpm, category), ...]` (`test_encode_blob_round_trips_samples` decodes and asserts the tuple shape).
  - Re-ingest of overlapping files updates, not duplicates (`test_ingest_file_cross_file_dedup_last_write_wins`).
  - Provenance carries per-file `sample_count` (`test_ingest_file_provenance_records_per_file_contribution`).

- [ ] **Layer-rule check**: `ingest/heart.py` imports only from `somanex.ingest._archive`, stdlib, `msgpack`, and `somanex.store.db`'s `sqlite3.Connection` (passed in). No `query` / `analyze` / `mcp` imports.

- [ ] **Privacy check**: every CSV fixture is generated by `make_heartwatch_csv` in `conftest.py`; no test reads `sample_datas/heart/`.

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-08-12-heart-rate-ingest.md`. Two execution options:

1. **Subagent-Driven (recommended)** — dispatch a fresh subagent per task, review between tasks, fast iteration.
2. **Inline Execution** — execute tasks in this session using executing-plans, batch execution with checkpoints.

Which approach?
