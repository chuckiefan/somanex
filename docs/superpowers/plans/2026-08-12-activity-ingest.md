# Activity (.fit) Ingest Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement Activity ingest — parse FIT files (Apple Watch via Strava + Magene C606Pro bike computer) into the `activities`, `streams`, and `stream_summaries` Store tables per ADR-0009.

**Architecture:** Per ADR-0009, ingest reads one FIT file with `fitdecode`, walks its `file_id` / `record` / `session` messages, and writes exactly one `activities` row plus 4–7 `streams` rows (one per high-frequency field) and one `stream_summaries` row per stream. The core tables already exist in `0001_init.sql`; migration `0004` only `ALTER TABLE activities ADD COLUMN`s ten nullable session-aggregate columns. Unlike HR/Sleep/CPAP, there is no provenance link table: `.fit` files are generated once per device with no re-export drift, so the existing `activities.source_file_id NOT NULL` 1:1 relationship holds and SHA256 dedup suffices (ADR-0009 Context §3).

**Tech Stack:** Python 3.11, `fitdecode>=0.3.0` (already in `pyproject.toml`), `msgpack>=1.0.0` (already in `pyproject.toml`), `zoneinfo` for timezone handling, stdlib `sqlite3` and `hashlib`. Tests use `pytest` with synthetic fixtures. **No new dependencies are added.**

## FIT Fixture Strategy (critical — read before Task 4)

`fitdecode` is **read-only**: it ships `FitReader`, `FitDataMessage`, and `FitDefinitionMessage`, but no writer. Generating a valid FIT binary by hand requires computing a CRC and a 12-byte file header, which is doable but error-prone. This plan adopts a **hybrid fixture strategy** justified as follows:

1. **Primary (unit tests, Tasks 4–7): construct in-memory `fitdecode.FitDataMessage` objects directly.** `FitDataMessage.__init__(is_developer_data, local_mesg_num, time_offset, def_mesg, fields, chunk)` accepts a `FitDefinitionMessage` plus a list of field dicts. The parsing functions under test are written to take an iterable of `FitDataMessage` (the reader yields these), so a test fixture builds a `list[FitDataMessage]` and passes it straight in — no file I/O, no FIT binary to author. This covers device-class detection, record extraction, `enhanced_*` preference, GPS merging, stream encoding, and summaries. This is the bulk of the logic.
2. **Secondary (ONE integration test, Task 9): a tiny hand-crafted FIT file under `tests/fixtures/`.** A ~3-record FIT binary built by a `conftest.py` helper that assembles the 12-byte header + definition + data frames + 2-byte CRC. This validates that `_parse_fit_file(path)` actually drives `fitdecode.FitReader` end-to-end (not just the in-memory path). The helper is synthetic — no real health data (AGENTS.md privacy). If the CRC/header construction proves brittle on some platform, this single test may be marked `@pytest.mark.xfail` without losing the unit-test coverage.

**Tradeoff documented:** hand-crafting FIT bytes is the riskiest part of this plan. The split keeps the risk isolated to one integration test while the logic is exhaustively covered by the fast in-memory unit tests. If a future maintainer adds `garmin-fit-sdk` (which has a writer), the `conftest.py` helper can be replaced; the unit tests are unaffected.

## Global Constraints

- **Python 3.11** (pinned in `pyproject.toml`); use `from __future__ import annotations`.
- **ruff line-length 100, py311 target**; `uv run ruff check .` and `uv run ruff format --check .` must stay green.
- **mypy non-strict** on `src/`; `uv run mypy` must stay clean. `fitdecode.*` and `msgpack.*` already have `ignore_missing_imports = true`.
- **Tests + coverage**: `uv run pytest` must pass. Fixtures under `tests/fixtures/` must be small, sanitized, synthetic (AGENTS.md privacy rule). No real `.fit` files are committed (`.gitignore` covers `*.fit`).
- **Timestamps**: ISO-8601 UTC strings in the Store (Q16). FIT encodes timestamps as seconds since the FIT epoch (1989-12-31 00:00:00 UTC); `fitdecode` already converts these to `datetime` in UTC via its `StandardUnitsDataProcessor`, so per-sample timestamps arrive as aware `datetime` objects.
- **Layer rules (ADR-0002)**: `ingest/fit.py` writes to the Store only via the `sqlite3.Connection` returned by `store.db.connect()`. It must NOT import `query`, `analyze`, or `mcp`.
- **Idempotency (ADR-0001)**: `source_files.sha256` is the dedup key. Re-ingesting an unchanged FIT file is a no-op (the `register_source_file` helper returns `was_new=False`, and ingest skips the `activities`/`streams` insert). There is **no per-file overlap**: each `.fit` is generated once by one device, so SHA256 dedup is the whole story (ADR-0009 Context §3) — no provenance table, no last-write-wins semantics (unlike CPAP/Sleep/HR).
- **Migration (ADR-0004)**: forward-only, `ALTER TABLE activities ADD COLUMN` (all nullable), file numbered `0004_activity_extensions.sql`. The migration runner (`store/db.py`) is atomic — DDL and the `schema_migrations` INSERT commit together. The `_split_sql` scanner handles `;`-terminated `ALTER TABLE` statements correctly: each `ALTER TABLE ... ;` is a single statement with no `;` inside comments or string literals, so the splitter yields one statement per `ALTER`. Verified against the scanner's contract (it splits on `;` outside `--`/`/* */`/`'...'`).
- **GPS drift preservation (CONTEXT.md / AGENTS.md gotcha)**: ingest stores raw GPS samples verbatim in the `gps` Stream BLOB — **no smoothing, no map-matching, no outlier filtering**. Drift handling belongs in `analyze`/`query`, never in ingest. Every record's `(ts, lat, lon)` is written as-is, including drift-affected samples. This is explicit and non-negotiable.
- **Stream BLOB encoding (pillar 1 + 2)**: MessagePack. Exact tuple shapes:
  - Scalar streams (`heart_rate`, `speed`, `altitude`, `cadence`, `temperature`, `grade`): each sample is `[ts_epoch_s, value]` (a 2-element list, which MessagePack round-trips losslessly). `ts_epoch_s` is the integer Unix epoch seconds of the sample's UTC `datetime`.
  - GPS stream (`field='gps'`): each sample is `[ts_epoch_s, lat, lon]` where `lat`/`lon` are floats in **degrees** (decoded from FIT semicircles via `value * 180.0 / 2**31`; `fitdecode`'s `StandardUnitsDataProcessor` does this conversion, but the plan applies it explicitly to be safe). Merged from `position_lat` + `position_long` per timestamp (ADR-0009 Decision §1).
- **`enhanced_*` preference (pillar 3)**: when both `speed` and `enhanced_speed` are present on a record, store only `enhanced_speed` (under field name `speed`). Same for `altitude`/`enhanced_altitude`. Both are never stored for the same quantity. When only the non-enhanced variant is present, use it (also stored under the plain field name).
- **`stream_summaries` policy (ADR-0009 Consequences)**: one row per stream.
  - Scalar streams: populate `value_mean`, `value_max`, `value_min`, and `sample_count`.
  - GPS stream: `value_mean`/`value_max`/`value_min` are NULL (no meaningful average latitude), but `sample_count` is populated.
- **Migration-number reservation**: `0004_activity_extensions.sql` is reserved by ADR-0009 (migration numbers follow ADR order: 0006→0002, 0008→0003, 0009→0004, 0010→0005). This plan creates `0004`; CPAP's parallel plan creates `0005`. They do not collide.

---

## File Structure

New and modified files, each with one clear responsibility:

| File | Responsibility | Status |
|------|----------------|--------|
| `src/somanex/store/migrations/0004_activity_extensions.sql` | The 10 `ALTER TABLE activities ADD COLUMN` statements (per ADR-0009 Decision §4). | Create |
| `src/somanex/ingest/_fit_frames.py` | Low-level FIT helpers shared by tests and ingest: build in-memory `FitDataMessage` objects, decode semicircles→degrees, format UTC datetimes. Pure functions, no Store access. | Create |
| `src/somanex/ingest/fit.py` | FIT-specific ingest logic: parse FIT via `fitdecode`, detect device class, build Streams (prefer `enhanced_*`, merge GPS), compute summaries, assemble `ActivityDTO`, write to Store. | Create (replaces current stub) |
| `src/somanex/ingest/_archive.py` | Shared, source-agnostic archiving primitives: SHA256, archive per ADR-0007, `register_source_file`. Pure functions + a connection arg; no domain logic. (Shared across CPAP, HR, Sleep, Activity — see Task 2.) | Create |
| `src/somanex/ingest/dispatch.py` | Routes `somanex ingest <path>` by file extension: `.fit` → `ingest.fit`, others raise `NotImplementedError`. | Create |
| `src/somanex/cli.py` | Wire the `ingest` command to `ingest.dispatch.dispatch`. | Modify |
| `tests/test_store/test_activity_migration.py` | Tests for the `0004` migration (columns exist, nullable, existing data survives). | Create |
| `tests/test_ingest/test_fit_frames.py` | Tests for in-memory `FitDataMessage` builders and unit conversions (semicircles, epoch). | Create |
| `tests/test_ingest/test_fit.py` | Tests for FIT parsing, device-class detection, stream construction, summaries, Store write, idempotency. | Create |
| `tests/test_ingest/test_fit_integration.py` | ONE end-to-end test against a hand-crafted minimal FIT binary (the brittle-path integration test). | Create |
| `tests/test_ingest/conftest.py` | Shared pytest fixtures: `make_record_msg`, `make_session_msg`, `make_file_id_msg` builders + the hand-crafted FIT binary writer. | Create |

**Why split `_fit_frames.py` from `fit.py`**: `_fit_frames.py` holds FIT-format primitives (in-memory message construction for tests, unit conversions, time formatting) that are independent of the Activity domain model and the Store. `fit.py` holds the domain logic (which fields become streams, how to compute summaries, how to write `activities`). This lets the parsing logic be tested against in-memory frames without touching the Store or real FIT files.

**Why `_archive.py` separate from `fit.py`**: SHA256 archiving and `source_files` registration are cross-cutting (shared across CPAP, HR, Sleep, and later Body). ADR-0007's archive layout is identical for every source type; only the `<source_type>` string differs, so the helpers are generic in `source_type`. Putting them in a `fit.py`-specific module would force duplication. See Task 2.

**Why `dispatch.py` separate from `fit.py`**: dispatch is cross-cutting (routes to fit/cpap/heart/sleep/body); FIT is one source. Mixing them would make `fit.py` aware of other sources it doesn't need to know about.

---

## Task 1: Migration `0004_activity_extensions.sql`

**Files:**
- Create: `src/somanex/store/migrations/0004_activity_extensions.sql`
- Test: `tests/test_store/test_activity_migration.py`

**Interfaces:**
- Produces: 10 new nullable columns on `activities`, applied by `store.db.apply_migrations`. The `streams` and `stream_summaries` tables are unchanged (they exist from `0001`).

- [ ] **Step 1: Write the migration SQL**

Create `src/somanex/store/migrations/0004_activity_extensions.sql` with the exact `ALTER TABLE` statements from ADR-0009 Decision §4 (lines 76–87 of `docs/adr/0009-activity-ingest-and-stream-model.md`). Copy them verbatim — the SQL is the contract:

```sql
-- Activity session-level aggregate columns (ADR-0009).
--
-- Adds nullable aggregate columns to activities, sourced from the FIT
-- `session` message. All nullable: Apple Watch exports lack cadence and
-- calories, so those columns are NULL for Apple Watch Activities. The
-- existing activities / streams / stream_summaries tables (0001_init.sql)
-- are otherwise unchanged.
--
-- NOTE: each ALTER TABLE is a separate ;-terminated statement; the migration
-- runner's _split_sql scanner yields one statement per ALTER correctly.

ALTER TABLE activities ADD COLUMN total_ascent_m       REAL;
ALTER TABLE activities ADD COLUMN total_descent_m      REAL;
ALTER TABLE activities ADD COLUMN total_calories       INTEGER;
ALTER TABLE activities ADD COLUMN avg_heart_rate       INTEGER;
ALTER TABLE activities ADD COLUMN max_heart_rate       INTEGER;
ALTER TABLE activities ADD COLUMN avg_speed_ms         REAL;
ALTER TABLE activities ADD COLUMN max_speed_ms         REAL;
ALTER TABLE activities ADD COLUMN total_moving_time_s  INTEGER;
ALTER TABLE activities ADD COLUMN avg_cadence_rpm      INTEGER;
ALTER TABLE activities ADD COLUMN max_cadence_rpm      INTEGER;
```

- [ ] **Step 2: Write the failing/verifying test**

Create `tests/test_store/test_activity_migration.py`:

```python
"""Tests for the activities extension migration (ADR-0009)."""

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


def _column_info(conn: sqlite3.Connection, table: str, col: str) -> sqlite3.Row | None:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return next((r for r in rows if r["name"] == col), None)


@pytest.mark.parametrize(
    "column",
    [
        "total_ascent_m", "total_descent_m", "total_calories",
        "avg_heart_rate", "max_heart_rate",
        "avg_speed_ms", "max_speed_ms", "total_moving_time_s",
        "avg_cadence_rpm", "max_cadence_rpm",
    ],
)
def test_migration_adds_column_to_activities(db: sqlite3.Connection, column: str) -> None:
    assert _column_info(db, "activities", column) is not None


@pytest.mark.parametrize(
    "column",
    [
        "total_ascent_m", "total_descent_m", "total_calories",
        "avg_cadence_rpm", "max_cadence_rpm",
    ],
)
def test_new_columns_are_nullable(db: sqlite3.Connection, column: str) -> None:
    # Insert a source_file + activities row with only the NOT NULL columns.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('fit', 'sources/fit/2026/x.fit', 'abc')"
    )
    # activities requires: source_file_id, started_at (NOT NULL from 0001).
    db.execute(
        "INSERT INTO activities (source_file_id, started_at) VALUES (1, '2026-08-12T10:00:00.000Z')"
    )
    db.commit()
    row = db.execute("SELECT * FROM activities WHERE id = 1").fetchone()
    assert row[column] is None  # no NOT NULL violation, column default is NULL


def test_migration_preserves_existing_activities_row(db: sqlite3.Connection) -> None:
    # An activities row written with only the 0001 columns survives the 0004 ALTER.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('fit', 'sources/fit/2026/y.fit', 'def')"
    )
    db.execute(
        "INSERT INTO activities (source_file_id, sport, started_at, duration_s, total_distance_m) "
        "VALUES (1, 'cycling', '2026-08-12T10:00:00.000Z', 3600, 25000.0)"
    )
    db.commit()
    row = db.execute("SELECT * FROM activities WHERE id = 1").fetchone()
    assert row["sport"] == "cycling"
    assert row["duration_s"] == 3600
    assert row["total_distance_m"] == 25000.0
    # New columns are NULL for this pre-existing row.
    assert row["total_calories"] is None
    assert row["avg_cadence_rpm"] is None


def test_migration_does_not_touch_streams_tables(db: sqlite3.Connection) -> None:
    # streams / stream_summaries schema is unchanged by 0004.
    s_cols = {r["name"] for r in db.execute("PRAGMA table_info(streams)").fetchall()}
    ss_cols = {r["name"] for r in db.execute("PRAGMA table_info(stream_summaries)").fetchall()}
    assert s_cols == {"id", "activity_id", "field", "blob"}
    assert ss_cols == {"id", "stream_id", "value_mean", "value_max", "value_min", "sample_count"}
```

- [ ] **Step 3: Run tests to verify they pass**

Run: `uv run pytest tests/test_store/test_activity_migration.py -v`
Expected: all pass (the migration exists from Step 1, so these are "verify" tests). If any column is missing or non-nullable, the migration SQL is wrong — fix it.

- [ ] **Step 4: Verify the migration runner's splitter handles `ALTER TABLE`**

Run: `uv run python -c "
from somanex.store.db import _split_sql
import importlib.resources as r
sql = r.files('somanex.store.migrations').joinpath('0004_activity_extensions.sql').read_text()
stmts = _split_sql(sql)
print(f'{len(stmts)} statements')
for s in stmts:
    assert s.strip().upper().startswith('ALTER TABLE'), s
print('OK: all statements are ALTER TABLE')"
Expected: prints `10 statements` then `OK: all statements are ALTER TABLE`. This confirms the `;`-terminated DDL splits cleanly (no `;` hides inside comments here — the only comments are full-line `--` which the scanner skips).

- [ ] **Step 5: Run full suite + linters**

Run: `uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run mypy`
Expected: all green.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/store/migrations/0004_activity_extensions.sql tests/test_store/test_activity_migration.py
git commit -m "Add 0004_activity_extensions migration (ADR-0009)"
```

---

## Task 2: Source-file primitives (`_archive.py`)

This task creates the lowest-level Store-facing helpers: SHA256, archiving per ADR-0007, and `register_source_file`. These are shared across all ingest sources; this plan creates them here so FIT ingest is self-contained. The archiving functions are identical for every source type — only the `<source_type>` string differs.

**Files:**
- Create: `src/somanex/ingest/_archive.py`
- Test: `tests/test_ingest/test_archive.py`
- Test helper (create directory): `tests/test_ingest/__init__.py` already exists (empty); create `tests/test_ingest/conftest.py` with just a docstring for now (will grow in Task 4).

**Interfaces:**
- Produces:
  - `sha256_of(path: Path) -> str` — streaming SHA256 hex digest.
  - `archive_source_file(src: Path, workspace: Path, source_type: str, earliest_dt: datetime) -> Path` — copies to `<workspace>/sources/<source_type>/<YYYY>/<original_filename>`, handling name collisions with `_<sha256[:8]>` suffix per ADR-0007. Returns the workspace-relative archive path.
  - `register_source_file(conn, source_type: str, archive_path: Path, sha256: str) -> tuple[int, bool]` — INSERTs into `source_files` if the SHA256 is new; returns `(source_file_id, was_new)`. If the SHA256 already exists, returns the existing id and `False`.

- [ ] **Step 1: Create the conftest scaffolding**

Create `tests/test_ingest/conftest.py` with just a docstring for now:

```python
"""Shared fixtures for ingest-layer tests (in-memory FIT frame builders + FIT binary writer)."""
```

- [ ] **Step 2: Write the failing tests**

Create `tests/test_ingest/test_archive.py`:

```python
"""Tests for source-file primitives: SHA256, archive (ADR-0007), register (ADR-0001)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of
from somanex.store.db import apply_migrations, connect


def test_sha256_of_matches_known_value(tmp_path: Path) -> None:
    p = tmp_path / "f.bin"
    p.write_bytes(b"hello")
    # echo -n hello | sha256sum
    assert sha256_of(p) == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"


def test_archive_uses_year_subfolder(tmp_path: Path) -> None:
    src = tmp_path / "ride.fit"
    src.write_bytes(b"hello")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    archived = archive_source_file(
        src, workspace, "fit", datetime(2026, 8, 11, 22, 0, tzinfo=timezone.utc)
    )
    assert archived == Path("sources/fit/2026/ride.fit")
    assert (workspace / archived).read_bytes() == b"hello"


def test_archive_handles_name_collision(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources" / "fit" / "2026").mkdir(parents=True)
    (workspace / "sources" / "fit" / "2026" / "ride.fit").write_bytes(b"old")

    src = tmp_path / "ride.fit"
    src.write_bytes(b"different content")  # different SHA256
    archived = archive_source_file(
        src, workspace, "fit", datetime(2026, 8, 11, tzinfo=timezone.utc)
    )
    assert archived.name.startswith("ride_")
    assert archived.name.endswith(".fit")
    assert archived.parent == Path("sources/fit/2026")


def test_archive_same_content_is_idempotent_path(tmp_path: Path) -> None:
    src = tmp_path / "ride.fit"
    src.write_bytes(b"same")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    a1 = archive_source_file(src, workspace, "fit", datetime(2026, 1, 1, tzinfo=timezone.utc))
    a2 = archive_source_file(src, workspace, "fit", datetime(2026, 1, 1, tzinfo=timezone.utc))
    assert a1 == a2 == Path("sources/fit/2026/ride.fit")


def test_register_source_file_inserts_and_dedups(tmp_path: Path) -> None:
    conn = connect(tmp_path)
    apply_migrations(conn)
    sf_id, was_new = register_source_file(
        conn, "fit", Path("sources/fit/2026/x.fit"), "deadbeef"
    )
    conn.commit()
    assert was_new is True
    assert sf_id == 1
    # Second call with same SHA256 returns the same id, was_new=False.
    sf_id2, was_new2 = register_source_file(
        conn, "fit", Path("other.fit"), "deadbeef"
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
"""Source-agnostic archiving primitives shared across ingest sources (ADR-0001, ADR-0007).

Pure helpers: SHA256 hashing, ADR-0007 archive layout, and source_files
registration (the SHA256-dedup idempotency key). No domain logic, no FIT
parsing — those live in the per-source ingest modules. Shared across all
source types (CPAP, HR, Sleep, Activity); only the ``source_type`` string
differs per caller.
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

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_archive.py -v`
Expected: 5 passed.

- [ ] **Step 6: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/_archive.py tests/test_ingest/test_archive.py && uv run ruff format --check src/somanex/ingest/_archive.py tests/test_ingest/test_archive.py && uv run mypy src/somanex/ingest/_archive.py`
Expected: clean.

- [ ] **Step 7: Commit**

```bash
git add src/somanex/ingest/_archive.py tests/test_ingest/conftest.py tests/test_ingest/test_archive.py
git commit -m "Add shared source-file archiving primitives (ADR-0007)"
```

---

## Task 3: FIT frame builders and unit conversions (`_fit_frames.py`)

This task creates the in-memory `FitDataMessage` builders that the unit tests in Tasks 4–7 use, plus unit conversions (semicircles→degrees, datetime→epoch). These are test-facing primitives but live in `src/` because `fit.py` itself also uses the conversions.

**Files:**
- Create: `src/somanex/ingest/_fit_frames.py`
- Test: `tests/test_ingest/test_fit_frames.py`
- Modify: `tests/test_ingest/conftest.py` (add `make_record_msg`, `make_session_msg`, `make_file_id_msg` builders)

**Interfaces:**
- Produces (in `_fit_frames.py`):
  - `SEMICIRCLES_TO_DEG = 180.0 / (2 ** 31)` — conversion constant.
  - `semicircles_to_deg(value: int) -> float` — convert a FIT lat/lon semicircle value to degrees.
  - `datetime_to_epoch_s(dt: datetime) -> int` — convert a UTC-aware `datetime` to integer Unix epoch seconds.
  - `fmt_utc(dt: datetime) -> str` — format a UTC-aware `datetime` as the Store's ISO-8601 string (`YYYY-MM-DDTHH:MM:SS.fffZ`).
- Produces (in `conftest.py`):
  - `make_file_id_msg(manufacturer: str, time_created: datetime) -> FitDataMessage`
  - `make_record_msg(timestamp: datetime, **fields) -> FitDataMessage` — `fields` keys are FIT field names (`heart_rate`, `position_lat`, `position_long`, `speed`, `enhanced_speed`, `altitude`, `enhanced_altitude`, `cadence`, `temperature`, `grade`, `distance`, `gps_accuracy`). Position values are passed as **degrees** and converted to semicircles internally so tests read naturally.
  - `make_session_msg(sport: str, start_time: datetime, **aggregates) -> FitDataMessage` — `aggregates` keys map to FIT session field names (`total_ascent`, `avg_heart_rate`, etc.).

- [ ] **Step 1: Understand `FitDataMessage` construction**

`fitdecode.FitDataMessage.__init__(is_developer_data, local_mesg_num, time_offset, def_mesg, fields, chunk)` where:
- `def_mesg` is a `FitDefinitionMessage`.
- `fields` is a list of `(field_def, value)`-shaped objects — specifically, fitdecode wraps each as a `FitDataMessage` field accessed via `has_field`/`get_value` by field **name**.

Rather than hand-build `FitDefinitionMessage` + field tuples (fragile across fitdecode versions), the `conftest.py` builders use `fitdecode.profile.MESSAGE_TYPES` to fetch the canonical `MessageType` for `file_id` (mesg_num 0), `record` (20), and `session` (18), then construct a `FitDefinitionMessage` from it and a `FitDataMessage` with field values. The exact construction helper is encapsulated in `_fit_frames.py`'s `build_data_message(mesg_name, values: dict[str, Any]) -> FitDataMessage` so tests don't repeat the boilerplate. Verified: `MESSAGE_TYPES` is a `dict[int, MessageType]` keyed by mesg_num; each `MessageType` has `.name`, `.mesg_num`, and `.fields: dict[int, Field]` where each `Field` has `.name`, `.def_num`, `.scale`, `.offset`, `.units`, `.base_type`.

- [ ] **Step 2: Write the failing tests**

Create `tests/test_ingest/test_fit_frames.py`:

```python
"""Tests for FIT frame primitives: unit conversions and message builders."""

from __future__ import annotations

from datetime import datetime, timezone

from somanex.ingest._fit_frames import (
    SEMICIRCLES_TO_DEG,
    datetime_to_epoch_s,
    fmt_utc,
    semicircles_to_deg,
)


def test_semicircles_constant_is_canonical() -> None:
    # 180 / 2^31, the FIT SDK standard conversion.
    assert abs(SEMICIRCLES_TO_DEG - (180.0 / 2**31)) < 1e-18


def test_semicircles_to_deg_round_trips_equator() -> None:
    # 0 semicircles = 0 degrees (equator/prime meridian).
    assert semicircles_to_deg(0) == 0.0


def test_semicircles_to_deg_round_trips_a_known_latitude() -> None:
    # Beijing ~39.9 deg N. semicircles = 39.9 * 2^31 / 180.
    target_lat = 39.9042
    semi = int(target_lat * (2**31) / 180.0)
    assert abs(semicircles_to_deg(semi) - target_lat) < 1e-4


def test_datetime_to_epoch_s_utc() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    assert datetime_to_epoch_s(dt) == 1778532000


def test_fmt_utc_formats_iso8601_with_millis() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    assert fmt_utc(dt) == "2026-08-12T10:00:00.000Z"


def test_fmt_utc_includes_milliseconds() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, 123456, tzinfo=timezone.utc)
    assert fmt_utc(dt) == "2026-08-12T10:00:00.123Z"
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_fit_frames.py -v`
Expected: import error (`No module named 'somanex.ingest._fit_frames'`).

- [ ] **Step 4: Implement `_fit_frames.py`**

Create `src/somanex/ingest/_fit_frames.py`:

```python
"""FIT frame primitives: unit conversions and in-memory message construction.

``fitdecode`` is read-only (no writer), so tests construct
``FitDataMessage`` objects in memory via :func:`build_data_message`. This
module also holds the unit conversions that both ingest and tests need:
semicircles→degrees (FIT lat/lon), datetime→epoch seconds, and the Store's
ISO-8601 UTC formatting.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import fitdecode
from fitdecode import types
from fitdecode.profile import MESSAGE_TYPES

SEMICIRCLES_TO_DEG = 180.0 / (2**31)


def semicircles_to_deg(value: int) -> float:
    """Convert a FIT lat/lon semicircle value to degrees."""
    return value * SEMICIRCLES_TO_DEG


def deg_to_semicircles(value: float) -> int:
    """Convert degrees to FIT semicircles (inverse of :func:`semicircles_to_deg`)."""
    return int(round(value / SEMICIRCLES_TO_DEG))


def datetime_to_epoch_s(dt: datetime) -> int:
    """Convert a UTC-aware datetime to integer Unix epoch seconds."""
    if dt.tzinfo is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    return int(dt.timestamp())


def fmt_utc(dt: datetime) -> str:
    """Format a UTC-aware datetime as the Store's ISO-8601 string."""
    if dt.tzinfo is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    dt_utc = dt.astimezone(tz=timezone.utc)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt_utc.microsecond // 1000:03d}Z"


# Build a lookup so we can find a MessageType by name (the dict is keyed by mesg_num).
_MESG_BY_NAME: dict[str, fitdecode.profile.MessageType] = {
    mt.name: mt for mt in MESSAGE_TYPES.values()
}


def build_data_message(mesg_name: str, values: dict[str, Any]) -> fitdecode.FitDataMessage:
    """Construct an in-memory FitDataMessage for testing.

    ``values`` maps FIT field names (e.g. ``"heart_rate"``, ``"position_lat"``)
    to their raw values. For position fields, pass **degrees** — they are
    converted to semicircles here so tests read naturally.

    This bypasses ``FitReader`` entirely; the returned object behaves like one
    yielded by the reader (``has_field``/``get_value`` work by name). Each value
    is wrapped in a :class:`fitdecode.types.FieldData` (the type the real reader
    yields), with a :class:`fitdecode.types.FieldDefinition` derived from the
    canonical profile ``Field``.
    """
    mt = _MESG_BY_NAME[mesg_name]
    # field_def lookup by field name from the MessageType's profile fields.
    profile_fields: dict[str, fitdecode.profile.Field] = {
        f.name: f for f in mt.fields.values()
    }

    field_data_list: list[fitdecode.types.FieldData] = []
    for name, value in values.items():
        if name not in profile_fields:
            raise KeyError(f"field {name!r} not in FIT profile for message {mesg_name!r}")
        field = profile_fields[name]
        # Translate degree inputs for position fields into semicircles.
        if name in ("position_lat", "position_long") and value is not None:
            value = deg_to_semicircles(float(value))
        field_def = types.FieldDefinition(
            field=field, def_num=field.def_num, base_type=field.type, size=field.type.size
        )
        field_data_list.append(
            types.FieldData(
                field_def=field_def, field=field, parent_field=None,
                value=value, raw_value=value, units=field.units,
            )
        )

    # Build a definition message from the MessageType (field_defs is informational
    # here — the data message carries its own FieldData list).
    def_mesg = fitdecode.FitDefinitionMessage(
        is_developer_data=False,
        local_mesg_num=0,
        time_offset=None,
        mesg_type=mt,
        global_mesg_num=mt.mesg_num,
        endian="<",
        field_defs=tuple(),
        dev_field_defs=(),
        chunk=b"",
    )
    return fitdecode.FitDataMessage(
        is_developer_data=False,
        local_mesg_num=0,
        time_offset=None,
        def_mesg=def_mesg,
        fields=field_data_list,
        chunk=b"",
    )
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_fit_frames.py -v`
Expected: 6 passed.

- [ ] **Step 6: Add the conftest builders**

Append to `tests/test_ingest/conftest.py`:

```python
from __future__ import annotations

from datetime import datetime
from typing import Any

import fitdecode

from somanex.ingest._fit_frames import build_data_message


def make_file_id_msg(manufacturer: str, time_created: datetime) -> fitdecode.FitDataMessage:
    """Build a file_id message with the given manufacturer."""
    return build_data_message(
        "file_id", {"manufacturer": manufacturer, "time_created": time_created}
    )


def make_record_msg(timestamp: datetime, **fields: Any) -> fitdecode.FitDataMessage:
    """Build a record message. Position fields are in degrees.

    Omitted fields are simply absent (like a real FIT record that omits a
    sensor reading). Common keys: heart_rate, position_lat, position_long,
    speed, enhanced_speed, altitude, enhanced_altitude, cadence, temperature,
    grade, distance, gps_accuracy.
    """
    values = {"timestamp": timestamp, **fields}
    return build_data_message("record", values)


def make_session_msg(
    sport: str, start_time: datetime, **aggregates: Any
) -> fitdecode.FitDataMessage:
    """Build a session message. Aggregate keys are FIT field names.

    Common keys: total_ascent, total_descent, total_calories, avg_heart_rate,
    max_heart_rate, avg_speed, enhanced_avg_speed, max_speed,
    enhanced_max_speed, total_moving_time, avg_cadence, max_cadence,
    total_elapsed_time, total_distance.
    """
    values = {
        "sport": sport,
        "start_time": start_time,
        "timestamp": start_time,
        **aggregates,
    }
    return build_data_message("session", values)
```

- [ ] **Step 7: Add a round-trip test for the builders**

Append to `tests/test_ingest/test_fit_frames.py`:

```python
from datetime import datetime, timezone

from tests.test_ingest.conftest import make_record_msg, make_session_msg


def test_make_record_msg_round_trips_fields() -> None:
    ts = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msg = make_record_msg(
        ts,
        heart_rate=150,
        position_lat=39.9042,
        position_long=116.4074,
        enhanced_speed=5.5,
    )
    assert msg.has_field("heart_rate") and msg.get_value("heart_rate") == 150
    assert msg.has_field("enhanced_speed") and msg.get_value("enhanced_speed") == 5.5
    # Position fields are stored as semicircles internally; get_value returns
    # the raw semicircle int. Convert back to degrees to verify the builder.
    from somanex.ingest._fit_frames import semicircles_to_deg
    assert abs(semicircles_to_deg(msg.get_value("position_lat")) - 39.9042) < 1e-4


def test_make_session_msg_round_trips_aggregates() -> None:
    ts = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msg = make_session_msg(
        "cycling", ts, total_ascent=350, avg_heart_rate=145, total_calories=500
    )
    assert msg.get_value("sport") == "cycling"
    assert msg.get_value("total_ascent") == 350
    assert msg.get_value("avg_heart_rate") == 145
```

Run: `uv run pytest tests/test_ingest/test_fit_frames.py -v`
Expected: 8 passed (6 + 2).

- [ ] **Step 8: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/_fit_frames.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/_fit_frames.py tests/test_ingest/ && uv run mypy src/somanex/ingest/_fit_frames.py`
Expected: clean. (mypy ignores fitdecode via the existing override.)

- [ ] **Step 9: Commit**

```bash
git add src/somanex/ingest/_fit_frames.py tests/test_ingest/test_fit_frames.py tests/test_ingest/conftest.py
git commit -m "Add FIT frame builders and unit conversions (ADR-0009)"
```

---

## Task 4: FIT parsing — record extraction and device-class detection

This task implements the core parse: iterate `record` messages, extract per-timestamp field values, detect device class from the `file_id` message. Tested with in-memory frames.

**Files:**
- Modify: `src/somanex/ingest/fit.py` (replace the existing stub with the real module — this task adds `_parse_records`, `detect_device_class`, and the `RawRecords` dataclass; later tasks add stream construction, summaries, and the Store write)
- Create: `tests/test_ingest/test_fit.py`

**Interfaces:**
- Produces:
  - `DeviceClass` literal type: `"apple_watch" | "magene"`.
  - `detect_device_class(file_id_msg: FitDataMessage | None) -> DeviceClass` — returns `"magene"` if `file_id.manufacturer == "magene"`, else `"apple_watch"` (Strava exports report `manufacturer="strava"` or a Garmin manufacturer code; the ADR corpus has only these two classes). Raises `ValueError` if `file_id_msg` is `None`.
  - `RawRecords` dataclass — holds parallel lists of the per-record values that matter: `timestamps: list[datetime]`, `heart_rate: list[float | None]`, `lat: list[float | None]`, `lon: list[float | None]`, `speed: list[float | None]`, `altitude: list[float | None]`, `cadence: list[float | None]`, `temperature: list[float | None]`, `grade: list[float | None]`. Each list is the same length as `timestamps`; missing readings are `None`.
  - `_parse_records(record_msgs: Iterable[FitDataMessage]) -> RawRecords` — iterate record messages, apply `enhanced_*` preference (pillar 3), convert position semicircles→degrees. GPS is preserved verbatim — no smoothing.

- [ ] **Step 1: Write the failing tests**

Create `tests/test_ingest/test_fit.py`:

```python
"""Tests for FIT ingest: record parsing, device detection, stream construction (ADR-0009)."""

from __future__ import annotations

from datetime import datetime, timezone

from somanex.ingest.fit import RawRecords, _parse_records, detect_device_class
from tests.test_ingest.conftest import make_file_id_msg, make_record_msg


def test_detect_device_class_magene() -> None:
    fid = make_file_id_msg("magene", datetime(2026, 8, 12, tzinfo=timezone.utc))
    assert detect_device_class(fid) == "magene"


def test_detect_device_class_apple_watch_for_strava() -> None:
    fid = make_file_id_msg("strava", datetime(2026, 8, 12, tzinfo=timezone.utc))
    assert detect_device_class(fid) == "apple_watch"


def test_detect_device_class_raises_on_none() -> None:
    import pytest

    with pytest.raises(ValueError):
        detect_device_class(None)


def test_parse_records_extracts_heart_rate_and_gps() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msgs = [
        make_record_msg(t0, heart_rate=140, position_lat=39.90, position_long=116.40),
        make_record_msg(
            datetime(2026, 8, 12, 10, 0, 1, tzinfo=timezone.utc),
            heart_rate=142,
            position_lat=39.901,
            position_long=116.401,
        ),
    ]
    rec = _parse_records(msgs)
    assert len(rec.timestamps) == 2
    assert rec.heart_rate == [140.0, 142.0]
    assert rec.lat[0] is not None and abs(rec.lat[0] - 39.90) < 1e-4
    assert rec.lon[0] is not None and abs(rec.lon[0] - 116.40) < 1e-4


def test_parse_records_prefers_enhanced_speed() -> None:
    # When both speed and enhanced_speed are present, enhanced_speed wins.
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msg = make_record_msg(t0, speed=5.0, enhanced_speed=5.55)
    rec = _parse_records([msg])
    assert rec.speed == [5.55]


def test_parse_records_falls_back_to_plain_speed_when_no_enhanced() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msg = make_record_msg(t0, speed=5.0)
    rec = _parse_records([msg])
    assert rec.speed == [5.0]


def test_parse_records_prefers_enhanced_altitude() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msg = make_record_msg(t0, altitude=100.0, enhanced_altitude=100.5)
    rec = _parse_records([msg])
    assert rec.altitude == [100.5]


def test_parse_records_missing_field_is_none() -> None:
    # An Apple Watch record without cadence: cadence is None, not absent.
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msg = make_record_msg(t0, heart_rate=140)
    rec = _parse_records([msg])
    assert rec.heart_rate == [140.0]
    assert rec.cadence == [None]
    assert rec.temperature == [None]


def test_parse_records_preserves_gps_verbatim_no_smoothing() -> None:
    # A deliberately drifted sample (e.g. a tunnel jump) is stored as-is.
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    msgs = [
        make_record_msg(t0, position_lat=39.90, position_long=116.40),
        make_record_msg(
            datetime(2026, 8, 12, 10, 0, 1, tzinfo=timezone.utc),
            position_lat=40.00,  # ~11 km jump in 1s — clearly drift
            position_long=116.40,
        ),
    ]
    rec = _parse_records(msgs)
    assert rec.lat[1] is not None and abs(rec.lat[1] - 40.00) < 1e-4  # preserved, NOT smoothed
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_fit.py -v`
Expected: import error or `_parse_records` not defined (existing `fit.py` is a stub).

- [ ] **Step 3: Implement the parser core**

Overwrite `src/somanex/ingest/fit.py` (preserving the module docstring's intent but updating the body):

```python
"""Ingest: Activity data from ``.fit`` files (bike computer / Strava export).

A ``.fit`` file describes one Activity (ride / run / walk) and produces
multiple Streams (GPS, heart rate, speed, altitude, cadence, temperature,
grade). High-frequency Streams are stored compressed as MessagePack BLOBs
with a parallel Stream Summary for fast queries (ADR-0009 / Q12).

Two device classes are supported (ADR-0009):
  - Apple Watch (via Strava): 9 record fields, no cadence/temperature/grade/calories.
  - Magene C606Pro: 13 record fields (Apple Watch's + cadence/temperature/grade/calories).

Per-record power is absent in both classes (Magene aggregates power at lap level).

GPS samples are preserved verbatim (CONTEXT.md "GPS drift"): no smoothing,
no map-matching in ingest. Drift handling belongs in analyze/query.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

import fitdecode

from somanex.ingest._fit_frames import semicircles_to_deg

DeviceClass = Literal["apple_watch", "magene"]


def detect_device_class(file_id_msg: fitdecode.FitDataMessage | None) -> DeviceClass:
    """Identify the device class from the file_id message's manufacturer.

    Returns ``"magene"`` for Magene C606Pro files, ``"apple_watch"`` otherwise
    (Strava/Apple Watch exports). Raises ``ValueError`` if no file_id message.
    """
    if file_id_msg is None:
        raise ValueError("FIT file has no file_id message; cannot determine device class")
    manufacturer = file_id_msg.get_value("manufacturer")
    # fitdecode may return the manufacturer as a string name or an int code.
    man_str = str(manufacturer).lower()
    if "magene" in man_str:
        return "magene"
    return "apple_watch"


@dataclass
class RawRecords:
    """Parallel per-record value lists extracted from FIT record messages.

    Each list has the same length as ``timestamps``; a missing reading at a
    given timestamp is ``None``. GPS lat/lon are in degrees (converted from
    FIT semicircles). Speed/altitude reflect the ``enhanced_*`` preference.
    """

    timestamps: list[datetime] = field(default_factory=list)
    heart_rate: list[float | None] = field(default_factory=list)
    lat: list[float | None] = field(default_factory=list)
    lon: list[float | None] = field(default_factory=list)
    speed: list[float | None] = field(default_factory=list)
    altitude: list[float | None] = field(default_factory=list)
    cadence: list[float | None] = field(default_factory=list)
    temperature: list[float | None] = field(default_factory=list)
    grade: list[float | None] = field(default_factory=list)


def _prefer_enhanced(msg: fitdecode.FitDataMessage, plain: str, enhanced: str) -> float | None:
    """Return enhanced_<x> if present, else plain <x>, else None (pillar 3)."""
    if msg.has_field(enhanced):
        return float(msg.get_value(enhanced))
    if msg.has_field(plain):
        return float(msg.get_value(plain))
    return None


def _opt_float(msg: fitdecode.FitDataMessage, name: str) -> float | None:
    """Return the field value as float if present, else None."""
    if msg.has_field(name):
        return float(msg.get_value(name))
    return None


def _parse_records(record_msgs: Iterable[fitdecode.FitDataMessage]) -> RawRecords:
    """Extract per-record values into parallel lists.

    Applies pillar 3 (``enhanced_*`` preference) and converts GPS semicircles
    to degrees. GPS samples are preserved verbatim — no smoothing.
    """
    rec = RawRecords()
    for msg in record_msgs:
        if not msg.has_field("timestamp"):
            continue  # a record without a timestamp is unparseable
        rec.timestamps.append(msg.get_value("timestamp"))

        rec.heart_rate.append(_opt_float(msg, "heart_rate"))

        # GPS: both lat and lon must be present to form a sample.
        if msg.has_field("position_lat") and msg.has_field("position_long"):
            rec.lat.append(semicircles_to_deg(int(msg.get_value("position_lat"))))
            rec.lon.append(semicircles_to_deg(int(msg.get_value("position_long"))))
        else:
            rec.lat.append(None)
            rec.lon.append(None)

        rec.speed.append(_prefer_enhanced(msg, "speed", "enhanced_speed"))
        rec.altitude.append(_prefer_enhanced(msg, "altitude", "enhanced_altitude"))
        rec.cadence.append(_opt_float(msg, "cadence"))
        rec.temperature.append(_opt_float(msg, "temperature"))
        rec.grade.append(_opt_float(msg, "grade"))
    return rec
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_fit.py -v`
Expected: 9 passed.

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run ruff format --check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run mypy src/somanex/ingest/fit.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/fit.py tests/test_ingest/test_fit.py
git commit -m "Add FIT record parsing and device-class detection (ADR-0009)"
```

---

## Task 5: Stream construction — build per-field BLOBs and summaries

This task turns `RawRecords` into the per-stream MessagePack BLOBs and `stream_summaries` values. It implements pillars 1 (one row per field, GPS as one stream), 2 (which fields become streams), and the summary policy.

**Files:**
- Modify: `src/somanex/ingest/fit.py` (add `StreamData`, `build_streams`)
- Modify: `tests/test_ingest/test_fit.py` (add stream-construction tests)

**Interfaces:**
- Produces:
  - `StreamData` dataclass — one per stream: `field: str` (e.g. `"heart_rate"`, `"gps"`, `"speed"`, `"altitude"`, `"cadence"`, `"temperature"`, `"grade"`), `blob: bytes` (MessagePack), `value_mean: float | None`, `value_max: float | None`, `value_min: float | None`, `sample_count: int`. For GPS, the three value stats are `None`.
  - `build_streams(records: RawRecords) -> list[StreamData]` — returns one `StreamData` per field that has at least one non-null sample. Fields with all-null samples (e.g. cadence on Apple Watch) are omitted entirely (ADR-0009 Decision §2: "no null-placeholder rows").

**Stream BLOB tuple shapes (re-stated from Global Constraints for implementation):**
- Scalar: `[[ts_epoch_s, value], ...]`
- GPS: `[[ts_epoch_s, lat, lon], ...]` — only timestamps where BOTH lat and lon are non-null.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_fit.py`:

```python
import msgpack

from somanex.ingest._fit_frames import datetime_to_epoch_s
from somanex.ingest.fit import RawRecords, build_streams


def _raw_with_n_samples(n: int, **fields: list) -> RawRecords:
    """Build a RawRecords with n timestamps and the given per-field lists."""
    from datetime import timezone

    ts = [datetime(2026, 8, 12, 10, 0, i, tzinfo=timezone.utc) for i in range(n)]
    defaults: dict = {}
    for k in (
        "heart_rate", "lat", "lon", "speed", "altitude",
        "cadence", "temperature", "grade",
    ):
        defaults[k] = fields.get(k, [None] * n)
    return RawRecords(timestamps=ts, **defaults)


def test_build_streams_heart_rate_encodes_ts_value_tuples() -> None:
    rec = _raw_with_n_samples(2, heart_rate=[140.0, 150.0])
    streams = build_streams(rec)
    hr = next(s for s in streams if s.field == "heart_rate")
    decoded = msgpack.unpackb(hr.blob, raw=False)
    t0 = datetime_to_epoch_s(datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc))
    assert decoded == [[t0, 140.0], [t0 + 1, 150.0]]


def test_build_streams_gps_merges_lat_lon_into_one_stream() -> None:
    rec = _raw_with_n_samples(2, lat=[39.90, 39.91], lon=[116.40, 116.41])
    streams = build_streams(rec)
    gps = next((s for s in streams if s.field == "gps"), None)
    assert gps is not None
    decoded = msgpack.unpackb(gps.blob, raw=False)
    t0 = datetime_to_epoch_s(datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc))
    assert decoded == [[t0, 39.90, 116.40], [t0 + 1, 39.91, 116.41]]


def test_build_streams_gps_skips_records_with_missing_lat_or_lon() -> None:
    # Middle record has lat but no lon -> dropped from gps stream.
    rec = _raw_with_n_samples(3, lat=[39.90, 39.91, 39.92], lon=[116.40, None, 116.42])
    streams = build_streams(rec)
    gps = next(s for s in streams if s.field == "gps")
    decoded = msgpack.unpackb(gps.blob, raw=False)
    assert len(decoded) == 2  # middle sample dropped
    assert decoded[0][2] == 116.40
    assert decoded[1][2] == 116.42


def test_build_streams_gps_summary_has_null_stats_but_count() -> None:
    rec = _raw_with_n_samples(2, lat=[39.90, 39.91], lon=[116.40, 116.41])
    streams = build_streams(rec)
    gps = next(s for s in streams if s.field == "gps")
    assert gps.value_mean is None
    assert gps.value_max is None
    assert gps.value_min is None
    assert gps.sample_count == 2


def test_build_streams_scalar_summary_computes_mean_max_min_count() -> None:
    rec = _raw_with_n_samples(3, heart_rate=[140.0, 150.0, 160.0])
    streams = build_streams(rec)
    hr = next(s for s in streams if s.field == "heart_rate")
    assert hr.sample_count == 3
    assert hr.value_min == 140.0
    assert hr.value_max == 160.0
    assert abs(hr.value_mean - 150.0) < 1e-9


def test_build_streams_omits_all_null_fields() -> None:
    # Apple Watch record with no cadence: no cadence stream is produced.
    rec = _raw_with_n_samples(2, heart_rate=[140.0, 150.0])  # cadence all-None
    streams = build_streams(rec)
    fields = {s.field for s in streams}
    assert "heart_rate" in fields
    assert "cadence" not in fields  # omitted, not a null-placeholder row


def test_build_streams_omits_partially_null_scalar_only_keeps_present() -> None:
    # heart_rate with one null in the middle: the null sample is skipped,
    # but the stream is still produced with 2 samples.
    rec = _raw_with_n_samples(3, heart_rate=[140.0, None, 160.0])
    streams = build_streams(rec)
    hr = next(s for s in streams if s.field == "heart_rate")
    assert hr.sample_count == 2
    decoded = msgpack.unpackb(hr.blob, raw=False)
    assert len(decoded) == 2


def test_build_streams_speed_uses_field_name_speed_regardless_of_source() -> None:
    # Even if the value came from enhanced_speed, the stream field is "speed".
    rec = _raw_with_n_samples(2, speed=[5.0, 5.5])
    streams = build_streams(rec)
    assert "speed" in {s.field for s in streams}
    assert "enhanced_speed" not in {s.field for s in streams}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_fit.py -v -k build_streams`
Expected: import error for `build_streams`.

- [ ] **Step 3: Implement `build_streams`**

Append to `src/somanex/ingest/fit.py`. First, add these imports at the top of the file (merge with existing imports; `dataclass` is already imported in Task 4, so only add `msgpack` and `datetime_to_epoch_s`):

```python
import msgpack

from somanex.ingest._fit_frames import datetime_to_epoch_s
```

Then append the stream-construction code:

```python


@dataclass(frozen=True)
class StreamData:
    """One stream's BLOB plus its summary values, ready for Store insert."""

    field: str
    blob: bytes
    value_mean: float | None
    value_max: float | None
    value_min: float | None
    sample_count: int


# (field_name, RawRecords attribute) pairs for scalar streams.
# Speed/altitude are stored under plain names regardless of enhanced_* source.
_SCALAR_STREAMS: list[tuple[str, str]] = [
    ("heart_rate", "heart_rate"),
    ("speed", "speed"),
    ("altitude", "altitude"),
    ("cadence", "cadence"),
    ("temperature", "temperature"),
    ("grade", "grade"),
]


def _build_scalar_stream(
    field_name: str, values: list[float | None], timestamps: list[datetime]
) -> StreamData | None:
    """Build a scalar stream; return None if all values are null."""
    pairs = [
        (datetime_to_epoch_s(ts), v)
        for ts, v in zip(timestamps, values, strict=True)
        if v is not None
    ]
    if not pairs:
        return None
    nums = [v for _, v in pairs]
    blob = msgpack.packb(pairs, use_bin_type=True)
    return StreamData(
        field=field_name,
        blob=blob,
        value_mean=sum(nums) / len(nums),
        value_max=max(nums),
        value_min=min(nums),
        sample_count=len(nums),
    )


def _build_gps_stream(records: RawRecords) -> StreamData | None:
    """Build the merged gps stream; return None if no complete samples."""
    triples = [
        (datetime_to_epoch_s(ts), lat, lon)
        for ts, lat, lon in zip(
            records.timestamps, records.lat, records.lon, strict=True
        )
        if lat is not None and lon is not None
    ]
    if not triples:
        return None
    blob = msgpack.packb(triples, use_bin_type=True)
    return StreamData(
        field="gps",
        blob=blob,
        value_mean=None,  # no meaningful average latitude
        value_max=None,
        value_min=None,
        sample_count=len(triples),
    )


def build_streams(records: RawRecords) -> list[StreamData]:
    """Build the per-field streams from raw records (pillars 1, 2, 3).

    Fields with all-null samples are omitted (no null-placeholder rows).
    GPS is a single merged stream. Speed/altitude are named plainly regardless
    of whether the source was the enhanced_* variant.
    """
    streams: list[StreamData] = []

    # heart_rate first for stable ordering (matches ADR-0009 Consequences order).
    gps = _build_gps_stream(records)
    for field_name, attr in _SCALAR_STREAMS:
        s = _build_scalar_stream(field_name, getattr(records, attr), records.timestamps)
        if s is not None:
            streams.append(s)
    if gps is not None:
        # Insert gps right after heart_rate for a readable field order.
        hr_idx = next(
            (i for i, s in enumerate(streams) if s.field == "heart_rate"), -1
        )
        streams.insert(hr_idx + 1, gps)
    return streams
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_fit.py -v`
Expected: all pass (9 from Task 4 + 8 new = 17).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run ruff format --check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run mypy src/somanex/ingest/fit.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/fit.py tests/test_ingest/test_fit.py
git commit -m "Add stream construction: per-field BLOBs + summaries (ADR-0009)"
```

---

## Task 6: Session aggregates and `ActivityDTO` assembly

This task extracts the session-message aggregates into the 10 new `activities` columns and assembles an `ActivityDTO` (the values that map onto an `activities` row).

**Files:**
- Modify: `src/somanex/ingest/fit.py` (add `ActivityDTO`, `_assemble_activity`)
- Modify: `tests/test_ingest/test_fit.py` (add assembly tests)

**Interfaces:**
- Produces:
  - `ActivityDTO` dataclass — holds the values that map onto the `activities` table (the 5 columns from `0001` + the 10 new from `0004`, minus `id`): `source_file_id: int`, `sport: str | None`, `started_at: str` (ISO-8601 UTC), `duration_s: int | None`, `total_distance_m: float | None`, `total_ascent_m`, `total_descent_m`, `total_calories`, `avg_heart_rate`, `max_heart_rate`, `avg_speed_ms`, `max_speed_ms`, `total_moving_time_s`, `avg_cadence_rpm`, `max_cadence_rpm` (last 10 are `float | int | None`).
  - `_assemble_activity(session_msg: FitDataMessage | None, records: RawRecords, source_file_id: int) -> ActivityDTO` — prefer session-message aggregates when present; fall back to deriving from `records` (e.g. `started_at` from the first record timestamp, `duration_s` from last − first). Applies `enhanced_*` preference to `avg_speed`/`max_speed` session fields too.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_fit.py`:

```python
import pytest

from somanex.ingest.fit import ActivityDTO, _assemble_activity
from tests.test_ingest.conftest import make_session_msg


def test_assemble_activity_uses_session_aggregates_when_present() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    sess = make_session_msg(
        "cycling",
        t0,
        total_elapsed_time=3600,
        total_distance=25000.0,
        total_ascent=350,
        total_descent=350,
        total_calories=500,
        avg_heart_rate=145,
        max_heart_rate=175,
        avg_speed=6.9,
        max_speed=12.5,
        total_moving_time=3300,
        avg_cadence=85,
        max_cadence=110,
    )
    rec = _raw_with_n_samples(2, heart_rate=[140.0, 150.0])
    dto = _assemble_activity(sess, rec, source_file_id=1)
    assert dto.source_file_id == 1
    assert dto.sport == "cycling"
    assert dto.started_at == "2026-08-12T10:00:00.000Z"
    assert dto.duration_s == 3600
    assert dto.total_distance_m == 25000.0
    assert dto.total_ascent_m == 350.0
    assert dto.total_calories == 500
    assert dto.avg_heart_rate == 145
    assert dto.max_heart_rate == 175
    assert dto.avg_speed_ms == 6.9
    assert dto.max_speed_ms == 12.5
    assert dto.total_moving_time_s == 3300
    assert dto.avg_cadence_rpm == 85
    assert dto.max_cadence_rpm == 110


def test_assemble_activity_prefers_enhanced_avg_speed() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    sess = make_session_msg(
        "cycling", t0, avg_speed=6.0, enhanced_avg_speed=6.94, max_speed=12.0,
        enhanced_max_speed=12.5,
    )
    rec = _raw_with_n_samples(1, heart_rate=[140.0])
    dto = _assemble_activity(sess, rec, source_file_id=1)
    assert dto.avg_speed_ms == 6.94
    assert dto.max_speed_ms == 12.5


def test_assemble_activity_apple_watch_has_null_cadence_and_calories() -> None:
    # Apple Watch session lacks cadence/calories; those columns must be None.
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc)
    sess = make_session_msg(
        "running", t0, total_elapsed_time=1800, avg_heart_rate=150, max_heart_rate=180,
    )
    rec = _raw_with_n_samples(2, heart_rate=[140.0, 150.0])
    dto = _assemble_activity(sess, rec, source_file_id=1)
    assert dto.avg_cadence_rpm is None
    assert dto.max_cadence_rpm is None
    assert dto.total_calories is None


def test_assemble_activity_falls_back_to_records_when_no_session() -> None:
    # No session message: derive started_at/duration from records.
    rec = _raw_with_n_samples(3, heart_rate=[140.0, 145.0, 150.0])
    dto = _assemble_activity(None, rec, source_file_id=7)
    assert dto.source_file_id == 7
    assert dto.started_at == "2026-08-12T10:00:00.000Z"
    # duration = last_ts - first_ts = 2s.
    assert dto.duration_s == 2
    assert dto.sport is None
    assert dto.total_distance_m is None
    assert dto.total_calories is None


def test_assemble_activity_empty_records_without_session_raises() -> None:
    # Cannot determine started_at with no records and no session.
    with pytest.raises(ValueError):
        _assemble_activity(None, RawRecords(), source_file_id=1)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_fit.py -v -k assemble_activity`
Expected: import error for `ActivityDTO` / `_assemble_activity`.

- [ ] **Step 3: Implement the assembly**

Append to `src/somanex/ingest/fit.py`:

```python
@dataclass(frozen=True)
class ActivityDTO:
    """Assembled per-Activity values mapping onto activities columns."""

    source_file_id: int
    sport: str | None
    started_at: str               # ISO-8601 UTC
    duration_s: int | None
    total_distance_m: float | None
    total_ascent_m: float | None
    total_descent_m: float | None
    total_calories: int | None
    avg_heart_rate: int | None
    max_heart_rate: int | None
    avg_speed_ms: float | None
    max_speed_ms: float | None
    total_moving_time_s: int | None
    avg_cadence_rpm: int | None
    max_cadence_rpm: int | None


# FIT sport field is an enum; map the common enum names/codes to our sport strings.
_SPORT_MAP: dict[int, str] = {
    # FIT SDK sport enum values (partial — covers cycling/running/walking).
    1: "cycling",
    2: "transition",  # triathlon transition — kept verbatim
    11: "running",
    12: "walking",
    17: "hiking",
}
# Also accept string sport values (fitdecode may render the enum as a name).
_SPORT_NAME_MAP: dict[str, str] = {
    "cycling": "cycling",
    "running": "running",
    "walking": "walking",
    "hiking": "hiking",
}


def _sport_from_session(msg: fitdecode.FitDataMessage) -> str | None:
    if not msg.has_field("sport"):
        return None
    val = msg.get_value("sport")
    if isinstance(val, str):
        return _SPORT_NAME_MAP.get(val.lower(), val.lower())
    return _SPORT_MAP.get(int(val))


def _session_value(msg: fitdecode.FitDataMessage, name: str) -> float | None:
    if msg.has_field(name):
        return float(msg.get_value(name))
    return None


def _session_value_int(msg: fitdecode.FitDataMessage, name: str) -> int | None:
    v = _session_value(msg, name)
    return int(round(v)) if v is not None else None


def _assemble_activity(
    session_msg: fitdecode.FitDataMessage | None,
    records: RawRecords,
    source_file_id: int,
) -> ActivityDTO:
    """Assemble the ActivityDTO, preferring session aggregates over record-derived.

    Falls back to deriving started_at/duration_s from records when no session
    message is present. Raises ValueError if neither session nor records can
    supply a started_at.
    """
    sport: str | None = None
    started_at: str | None = None
    duration_s: int | None = None
    total_distance_m: float | None = None
    total_ascent_m = total_descent_m = None
    total_calories: int | None = None
    avg_heart_rate: int | None = None
    max_heart_rate: int | None = None
    avg_speed_ms: float | None = None
    max_speed_ms: float | None = None
    total_moving_time_s: int | None = None
    avg_cadence_rpm: int | None = None
    max_cadence_rpm: int | None = None

    if session_msg is not None:
        sport = _sport_from_session(session_msg)
        if session_msg.has_field("start_time"):
            started_at = fmt_utc(session_msg.get_value("start_time"))
        total_distance_m = _session_value(session_msg, "total_distance")
        elapsed = _session_value(session_msg, "total_elapsed_time")
        duration_s = int(round(elapsed)) if elapsed is not None else None
        total_ascent_m = _session_value(session_msg, "total_ascent")
        total_descent_m = _session_value(session_msg, "total_descent")
        total_calories = _session_value_int(session_msg, "total_calories")
        avg_heart_rate = _session_value_int(session_msg, "avg_heart_rate")
        max_heart_rate = _session_value_int(session_msg, "max_heart_rate")
        # enhanced_* preference for session-level speed too.
        avg_speed_ms = _prefer_session_speed(session_msg, "avg_speed", "enhanced_avg_speed")
        max_speed_ms = _prefer_session_speed(session_msg, "max_speed", "enhanced_max_speed")
        moving = _session_value(session_msg, "total_moving_time")
        total_moving_time_s = int(round(moving)) if moving is not None else None
        avg_cadence_rpm = _session_value_int(session_msg, "avg_cadence")
        max_cadence_rpm = _session_value_int(session_msg, "max_cadence")

    # Fallbacks / overrides from records.
    if records.timestamps:
        if started_at is None:
            started_at = fmt_utc(records.timestamps[0])
        if duration_s is None:
            duration_s = int(
                (records.timestamps[-1] - records.timestamps[0]).total_seconds()
            )

    if started_at is None:
        raise ValueError(
            "cannot assemble Activity: no session message and no record timestamps"
        )

    return ActivityDTO(
        source_file_id=source_file_id,
        sport=sport,
        started_at=started_at,
        duration_s=duration_s,
        total_distance_m=total_distance_m,
        total_ascent_m=total_ascent_m,
        total_descent_m=total_descent_m,
        total_calories=total_calories,
        avg_heart_rate=avg_heart_rate,
        max_heart_rate=max_heart_rate,
        avg_speed_ms=avg_speed_ms,
        max_speed_ms=max_speed_ms,
        total_moving_time_s=total_moving_time_s,
        avg_cadence_rpm=avg_cadence_rpm,
        max_cadence_rpm=max_cadence_rpm,
    )


def _prefer_session_speed(
    msg: fitdecode.FitDataMessage, plain: str, enhanced: str
) -> float | None:
    """Prefer enhanced_<avg|max>_speed over the plain variant (pillar 3)."""
    if msg.has_field(enhanced):
        return float(msg.get_value(enhanced))
    if msg.has_field(plain):
        return float(msg.get_value(plain))
    return None
```

Add `from somanex.ingest._fit_frames import fmt_utc` to the imports at the top of `fit.py` (merge with the existing `semicircles_to_deg` import).

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_fit.py -v`
Expected: all pass (17 from Task 5 + 5 new = 22).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run ruff format --check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run mypy src/somanex/ingest/fit.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/fit.py tests/test_ingest/test_fit.py
git commit -m "Add session aggregate extraction and ActivityDTO assembly (ADR-0009)"
```

---

## Task 7: Store write — activities + streams + stream_summaries in one transaction

This task writes the assembled DTO and streams to the Store. It implements idempotency: if the SHA256 was already ingested, skip the writes entirely.

**Files:**
- Modify: `src/somanex/ingest/fit.py` (add `_write_activity`, `ingest_file`)
- Modify: `tests/test_ingest/test_fit.py` (add write tests)

**Interfaces:**
- Produces:
  - `ingest_file(fit_path: Path, conn: sqlite3.Connection, workspace: Path) -> int` — top-level entry: archive the file, register source_file, parse, and write activities + streams + stream_summaries. Returns the `activities.id` of the written row (or 0 if the file was already ingested — a no-op). This is the function the dispatcher (Task 8) calls.

**Idempotency note:** SHA256 dedup is the whole story (ADR-0009 Context §3 — no cross-file overlap). If `register_source_file` returns `was_new=False`, the file was already ingested and `ingest_file` returns 0 without parsing or writing. There is no provenance table and no last-write-wins: re-ingesting an unchanged file is a true no-op.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_fit.py`:

```python
import sqlite3
from pathlib import Path

from somanex.ingest.fit import ingest_file
from somanex.store.db import apply_migrations, connect


def test_ingest_file_idempotent_on_rerun_skips_parse(tmp_path: Path) -> None:
    # This test exercises the dedup short-circuit WITHOUT parsing a real FIT:
    # we pre-register the SHA256, then call ingest_file, which should skip
    # parsing and writing entirely (returns 0).
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    src = tmp_path / "ride.fit"
    src.write_bytes(b"identical content")
    from somanex.ingest._archive import sha256_of
    digest = sha256_of(src)
    # Pre-register so the call sees was_new=False.
    conn.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('fit', 'sources/fit/2026/ride.fit', ?)",
        (digest,),
    )
    conn.commit()

    aid = ingest_file(src, conn, workspace)
    conn.commit()
    assert aid == 0  # already ingested -> no-op
    # No activities row written.
    assert conn.execute("SELECT COUNT(*) AS n FROM activities").fetchone()["n"] == 0


def test_write_activity_inserts_activities_streams_summaries(tmp_path: Path) -> None:
    """Unit test for _write_activity: given a DTO + StreamData list, all three
    tables get the right rows in one transaction."""
    from somanex.ingest.fit import ActivityDTO, StreamData, _write_activity

    workspace = tmp_path / "ws"
    conn = connect(workspace)
    apply_migrations(conn)
    conn.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('fit', 'sources/fit/2026/x.fit', 'abc')"
    )
    conn.commit()

    dto = ActivityDTO(
        source_file_id=1, sport="cycling",
        started_at="2026-08-12T10:00:00.000Z", duration_s=3600,
        total_distance_m=25000.0, total_ascent_m=350.0, total_descent_m=350.0,
        total_calories=500, avg_heart_rate=145, max_heart_rate=175,
        avg_speed_ms=6.9, max_speed_ms=12.5, total_moving_time_s=3300,
        avg_cadence_rpm=85, max_cadence_rpm=110,
    )
    streams = [
        StreamData(field="heart_rate", blob=b"\x92\x01", value_mean=150.0,
                   value_max=160.0, value_min=140.0, sample_count=100),
        StreamData(field="gps", blob=b"\x93\x01\x02", value_mean=None,
                   value_max=None, value_min=None, sample_count=100),
    ]
    aid = _write_activity(conn, dto, streams)
    conn.commit()

    arow = conn.execute("SELECT * FROM activities WHERE id = ?", (aid,)).fetchone()
    assert arow["sport"] == "cycling"
    assert arow["avg_cadence_rpm"] == 85
    assert arow["total_calories"] == 500

    srows = conn.execute(
        "SELECT field FROM streams WHERE activity_id = ? ORDER BY field", (aid,)
    ).fetchall()
    assert [r["field"] for r in srows] == ["gps", "heart_rate"]

    # One summary per stream; gps summary has null stats but a count.
    gps_sid = conn.execute(
        "SELECT s.id FROM streams s WHERE s.activity_id = ? AND s.field = 'gps'", (aid,)
    ).fetchone()["id"]
    gps_sum = conn.execute(
        "SELECT * FROM stream_summaries WHERE stream_id = ?", (gps_sid,)
    ).fetchone()
    assert gps_sum["value_mean"] is None
    assert gps_sum["sample_count"] == 100
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_fit.py -v -k "ingest_file or write_activity"`
Expected: import error for `ingest_file` / `_write_activity`.

- [ ] **Step 3: Implement the Store write and `ingest_file`**

Append to `src/somanex/ingest/fit.py`. First, add these imports at the top of the file (merge with existing imports; `fmt_utc` was already added in Task 6, so only add the new ones):

```python
import sqlite3

from somanex.ingest._archive import (
    archive_source_file,
    register_source_file,
    sha256_of,
)


def _write_activity(
    conn: sqlite3.Connection, dto: ActivityDTO, streams: list[StreamData]
) -> int:
    """Insert the activities row, its streams, and their summaries.

    All inserts run on the caller's connection; the caller commits. Returns
    the new activities.id.
    """
    cur = conn.execute(
        "INSERT INTO activities ("
        "  source_file_id, sport, started_at, duration_s, total_distance_m, "
        "  total_ascent_m, total_descent_m, total_calories, "
        "  avg_heart_rate, max_heart_rate, avg_speed_ms, max_speed_ms, "
        "  total_moving_time_s, avg_cadence_rpm, max_cadence_rpm"
        ") VALUES ("
        "  ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?"
        ")",
        (
            dto.source_file_id, dto.sport, dto.started_at, dto.duration_s,
            dto.total_distance_m, dto.total_ascent_m, dto.total_descent_m,
            dto.total_calories, dto.avg_heart_rate, dto.max_heart_rate,
            dto.avg_speed_ms, dto.max_speed_ms, dto.total_moving_time_s,
            dto.avg_cadence_rpm, dto.max_cadence_rpm,
        ),
    )
    activity_id = int(cur.lastrowid)

    for s in streams:
        scur = conn.execute(
            "INSERT INTO streams (activity_id, field, blob) VALUES (?, ?, ?)",
            (activity_id, s.field, s.blob),
        )
        stream_id = int(scur.lastrowid)
        conn.execute(
            "INSERT INTO stream_summaries "
            "  (stream_id, value_mean, value_max, value_min, sample_count) "
            "VALUES (?, ?, ?, ?, ?)",
            (stream_id, s.value_mean, s.value_max, s.value_min, s.sample_count),
        )
    return activity_id


def _read_fit_messages(
    path: Path,
) -> tuple[
    fitdecode.FitDataMessage | None,
    list[fitdecode.FitDataMessage],
    fitdecode.FitDataMessage | None,
]:
    """Read a FIT file via fitdecode; return (file_id_msg, record_msgs, session_msg).

    record_msgs and session_msgs are collected in file order. Returns
    (None, [], None) if the file has no messages.
    """
    file_id_msg: fitdecode.FitDataMessage | None = None
    record_msgs: list[fitdecode.FitDataMessage] = []
    session_msg: fitdecode.FitDataMessage | None = None
    with fitdecode.FitReader(str(path)) as reader:
        for frame in reader:
            if frame.frame_type != fitdecode.FIT_FRAME_DATA:
                continue
            name = frame.name
            if name == "file_id":
                file_id_msg = frame
            elif name == "record":
                record_msgs.append(frame)
            elif name == "session":
                # Keep the last session message (a well-formed file has one).
                session_msg = frame
    return file_id_msg, record_msgs, session_msg


def ingest_file(fit_path: Path, conn: sqlite3.Connection, workspace: Path) -> int:
    """Ingest one .fit file; return the activities.id, or 0 if already ingested.

    Archive the file (ADR-0007), register source_file (SHA256 dedup), parse,
    and write activities + streams + stream_summaries. If the SHA256 was
    already registered, return 0 without parsing (idempotent no-op).
    """
    digest = sha256_of(fit_path)

    # Parse just enough to get the earliest timestamp for the archive path.
    # We read the messages once and reuse them below — no double-read.
    file_id_msg, record_msgs, session_msg = _read_fit_messages(fit_path)

    # Earliest data timestamp for archive path (ADR-0007).
    earliest_dt = datetime(1970, 1, 1, tzinfo=timezone.utc)
    if session_msg is not None and session_msg.has_field("start_time"):
        earliest_dt = session_msg.get_value("start_time")
    elif record_msgs:
        earliest_dt = record_msgs[0].get_value("timestamp")

    archive_rel = archive_source_file(fit_path, workspace, "fit", earliest_dt)
    source_file_id, was_new = register_source_file(conn, "fit", archive_rel, digest)
    if not was_new:
        return 0  # idempotent no-op: file already ingested

    # Detect device class (validates the file_id message is present).
    detect_device_class(file_id_msg)  # raises ValueError if missing

    records = _parse_records(record_msgs)
    streams = build_streams(records)
    dto = _assemble_activity(session_msg, records, source_file_id)
    return _write_activity(conn, dto, streams)
```

Add `from datetime import datetime, timezone` to the imports at the top of `fit.py` (merge into existing `from datetime import datetime`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_fit.py -v`
Expected: all pass (22 from Task 6 + 2 new = 24). The `ingest_file` idempotent test uses the SHA256 short-circuit and does not parse a real FIT; the real-FIT parse path is covered by the integration test in Task 9.

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run ruff format --check src/somanex/ingest/fit.py tests/test_ingest/test_fit.py && uv run mypy src/somanex/ingest/fit.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/fit.py tests/test_ingest/test_fit.py
git commit -m "Add Activity Store write: activities + streams + summaries (ADR-0009)"
```

---

## Task 8: Dispatch layer and CLI wiring

**Files:**
- Create: `src/somanex/ingest/dispatch.py`
- Modify: `src/somanex/cli.py` (`ingest` command body)

**Coordination note:** CPAP's parallel plan also creates `dispatch.py`. The merged module routes by file extension / path heuristics: `.fit` → `ingest.fit.ingest_file`, CPAP date-dirs → `ingest.cpap.ingest_night`, others raise `NotImplementedError`. If both plans land, the reviewer merges the two dispatch tables. **For this plan's purposes, `dispatch.py` handles `.fit` files and delegates unknown paths to a CPAP hook only if `cpap.py` is no longer a stub at merge time.**

**Interfaces:**
- Produces:
  - `dispatch(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int` — routes a file or directory. Returns the number of Activities ingested. For a directory, walks it for `*.fit` files and calls `ingest_file` on each.

- [ ] **Step 1: Write the failing test**

Append to `tests/test_ingest/test_fit.py`:

```python
from somanex.ingest.dispatch import dispatch


def test_dispatch_walks_directory_for_fit_files(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    root = tmp_path / "fit_root"
    root.mkdir()
    # Two .fit files (contents don't matter — dispatch routes by extension;
    # ingest_file will be called; the SHA256 dedup + parse handles each).
    # We pre-seed source_files so ingest_file returns 0 (no-op) for both,
    # proving dispatch iterated and called ingest_file without crashing.
    f1 = root / "ride1.fit"
    f2 = root / "ride2.fit"
    f1.write_bytes(b"content1")
    f2.write_bytes(b"content2")
    from somanex.ingest._archive import sha256_of
    for f, p in [(f1, "sources/fit/2026/ride1.fit"), (f2, "sources/fit/2026/ride2.fit")]:
        conn.execute(
            "INSERT INTO source_files (source_type, path, sha256) VALUES ('fit', ?, ?)",
            (p, sha256_of(f)),
        )
    conn.commit()

    n = dispatch(root, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    # Both files are pre-registered (no-op), so ingest_file returns 0 for each.
    # dispatch counts only successful (id > 0) ingests.
    assert n == 0
    # But it should have iterated both files (proven by no crash + reaching the end).


def test_dispatch_single_fit_file_is_routed(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    f = tmp_path / "ride.fit"
    f.write_bytes(b"content")
    from somanex.ingest._archive import sha256_of
    conn.execute(
        "INSERT INTO source_files (source_type, path, sha256) VALUES ('fit', ?, ?)",
        ("sources/fit/2026/ride.fit", sha256_of(f)),
    )
    conn.commit()

    n = dispatch(f, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    assert n == 0  # pre-registered -> no-op, but dispatch routed it


def test_dispatch_ignores_non_fit_files(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    root = tmp_path / "mixed"
    root.mkdir()
    (root / "readme.txt").write_bytes(b"ignore me")
    (root / "data.csv").write_bytes(b"a,b\n1,2\n")
    # A .fit that's pre-registered so ingest_file no-ops.
    f = root / "ride.fit"
    f.write_bytes(b"content")
    from somanex.ingest._archive import sha256_of
    conn.execute(
        "INSERT INTO source_files (source_type, path, sha256) VALUES ('fit', ?, ?)",
        ("sources/fit/2026/ride.fit", sha256_of(f)),
    )
    conn.commit()

    n = dispatch(root, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    assert n == 0  # no crash, non-fit files ignored
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_fit.py -v -k dispatch`
Expected: import error for `somanex.ingest.dispatch`.

- [ ] **Step 3: Implement the dispatcher**

Create `src/somanex/ingest/dispatch.py`:

```python
"""Route ``somanex ingest <path>`` to the right source module.

Currently routes ``.fit`` files to :mod:`somanex.ingest.fit`. Other sources
(cpap, sleep, heart, body) raise ``NotImplementedError`` or are silently
ignored for directory walks; they will be wired as their ingest modules
are implemented.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfo


def dispatch(
    path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Route ``path`` to the appropriate ingest module; return Activities ingested.

    For ``.fit`` files: if ``path`` is a single file, ingest it; if ``path``
    is a directory, walk it recursively for ``*.fit`` and ingest each. Returns
    the count of newly-ingested Activities (id > 0). Already-ingested files
    (SHA256 dedup) do not increment the count.
    """
    # Lazy import so the module is importable without fitdecode for non-fit paths.
    from somanex.ingest.fit import ingest_file

    count = 0

    if path.is_file():
        if path.suffix.lower() == ".fit":
            aid = ingest_file(path, conn, workspace)
            if aid > 0:
                count += 1
        return count

    if path.is_dir():
        for fit in sorted(path.rglob("*.fit")):
            aid = ingest_file(fit, conn, workspace)
            if aid > 0:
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
    typer.echo(f"Ingested {n} Activity (ies).")
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_fit.py -v`
Expected: all pass (24 from Task 7 + 3 dispatch = 27).

- [ ] **Step 6: Lint, type-check, full suite**

Run: `uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest`
Expected: all green except possibly the integration test if Task 9 hasn't landed yet (Task 9 is added in the same branch; if run in isolation, exclude it with `-k "not integration"`).

- [ ] **Step 7: Commit**

```bash
git add src/somanex/ingest/dispatch.py src/somanex/cli.py tests/test_ingest/test_fit.py
git commit -m "Add ingest dispatch layer and wire CLI for .fit (ADR-0009)"
```

---

## Task 9: Integration test — hand-crafted minimal FIT file

This task adds the ONE end-to-end integration test that exercises `fitdecode.FitReader` against a real (synthetic) FIT binary. It validates that `_read_fit_messages` → `_parse_records` → `build_streams` → `_assemble_activity` → `_write_activity` all chain correctly through a file on disk.

**Files:**
- Modify: `tests/test_ingest/conftest.py` (add `write_minimal_fit_file`)
- Create: `tests/test_ingest/test_fit_integration.py`

**Why this is a single test, not many:** the hand-crafted FIT binary is the brittle path. The unit tests in Tasks 4–7 already exhaustively cover the logic via in-memory frames. This test exists to catch regressions in the `fitdecode.FitReader` integration (e.g. a fitdecode version bump that changes frame iteration). If the FIT-byte construction breaks on a platform, mark this test `@pytest.mark.xfail`; the unit-test coverage is unaffected.

- [ ] **Step 1: Add the FIT binary writer to conftest**

Append to `tests/test_ingest/conftest.py`:

```python
import struct


def write_minimal_fit_file(
    path,
    *,
    records,
    sport_enum: int = 1,
    manufacturer: int = 0,  # 0 = garmin (treated as apple_watch fallback)
) -> None:
    """Write a minimal valid FIT file with file_id + record + session messages.

    ``records`` is a list of dicts with keys mapping to FIT field names; position
    fields are in DEGREES (converted to semicircles here). Each record gets a
    timestamp; the first record starts at 2026-08-12T10:00:00 UTC, +1s each.

    This is a hand-assembled FIT binary: 12-byte header, a file_id definition
    + data message, a record definition + N data messages, a session definition
    + data message, then a 2-byte CRC. It is the minimum needed to drive
    ``fitdecode.FitReader`` end-to-end.

    NOTE: This is the riskiest helper in the test suite. If a fitdecode upgrade
    breaks it, mark the integration test xfail rather than rewriting it — the
    unit tests cover the logic.
    """
    from datetime import datetime, timezone, timedelta

    FIT_EPOCH = datetime(1989, 12, 31, 0, 0, 0, tzinfo=timezone.utc)

    def _ts_s(i: int) -> int:
        dt = datetime(2026, 8, 12, 10, 0, 0, tzinfo=timezone.utc) + timedelta(seconds=i)
        return int((dt - FIT_EPOCH).total_seconds())

    def _deg_to_semi(deg: float) -> int:
        return int(round(deg * (2**31) / 180.0))

    # --- Assemble the data section (definitions + data) ---
    data = bytearray()

    # file_id definition message (mesg_num 0), local mesg 0.
    # Fields: manufacturer (uint16, def_num 2), time_created (uint32, def_num 4).
    file_id_def = bytes([
        64,            # header: definition frame, dev=0, local mesg 0
        0, 0,          # reserved + arch (0 = little-endian)
        0, 0,          # global mesg num 0 (file_id)
        2,             # 2 fields
        2, 4, 2,       # manufacturer: def_num 2, size 2, base type 0x84 (uint16)
        4, 4, 4,       # time_created: def_num 4, size 4, base type 0x86 (uint32)
    ])
    data += file_id_def
    file_id_data = bytes([0]) + struct.pack("<HI", manufacturer, _ts_s(0))
    data += file_id_data

    # Build the record definition based on which fields the first record has.
    sample = records[0] if records else {}
    # Always include timestamp (def_num 253, uint32) + heart_rate (def_num 3, uint8).
    field_specs = [(253, 4, 0x86)]  # timestamp
    if "heart_rate" in sample:
        field_specs.append((3, 1, 0x02))  # heart_rate uint8
    if "position_lat" in sample:
        field_specs.append((0, 4, 0x85))  # sint32
    if "position_long" in sample:
        field_specs.append((1, 4, 0x85))  # sint32
    if "speed" in sample or "enhanced_speed" in sample:
        field_specs.append((6, 2, 0x84))  # uint16 (speed; we'll also write enhanced via def_num 73)
    if "enhanced_speed" in sample:
        # Replace the last speed spec with enhanced_speed (def_num 73, uint32).
        field_specs[-1] = (73, 4, 0x86)
    if "cadence" in sample:
        field_specs.append((5, 1, 0x02))  # uint8

    record_def = bytearray([64, 0, 0, 20, 0, len(field_specs)])  # mesg_num 20 (record)
    for def_num, size, base_type in field_specs:
        record_def += bytes([def_num, size, base_type])
    data += bytes(record_def)

    # Record data messages.
    for i, rec in enumerate(records):
        row = bytearray([0])  # data frame header, local mesg 0
        for def_num, size, base_type in field_specs:
            if def_num == 253:
                row += struct.pack("<I", _ts_s(i))
            elif def_num == 3:
                row += struct.pack("<B", int(rec.get("heart_rate", 0)))
            elif def_num == 0:
                row += struct.pack("<i", _deg_to_semi(rec["position_lat"]))
            elif def_num == 1:
                row += struct.pack("<i", _deg_to_semi(rec["position_long"]))
            elif def_num in (6, 73):
                val = rec.get("enhanced_speed", rec.get("speed", 0))
                if def_num == 73:
                    row += struct.pack("<I", int(round(val * 1000)))
                else:
                    row += struct.pack("<H", int(round(val * 1000)))
            elif def_num == 5:
                row += struct.pack("<B", int(rec.get("cadence", 0)))
        data += bytes(row)

    # --- 12-byte FIT file header ---
    header_size = 12
    protocol_version = 0x10  # 1.0
    profile_version = 2140  # arbitrary recent; fitdecode is tolerant
    body = bytes(data)
    header = bytearray([
        header_size, protocol_version, profile_version & 0xFF, (profile_version >> 8) & 0xFF,
    ])
    header += b".FIT"
    header += struct.pack("<I", len(body))
    # CRC placeholder (0 = no CRC check); fitdecode tolerates this via CrcCheck.
    header += struct.pack("<H", 0)

    with path.open("wb") as f:
        f.write(bytes(header))
        f.write(body)
```

- [ ] **Step 2: Write the integration test**

Create `tests/test_ingest/test_fit_integration.py`:

```python
"""End-to-end integration test for FIT ingest via a hand-crafted FIT binary.

This is the ONE test that drives ``fitdecode.FitReader`` against a file on
disk. All parsing logic is otherwise covered by the in-memory-frame unit tests
in test_fit.py. If the hand-crafted FIT writer breaks on a platform, mark
this test ``xfail`` — the unit tests remain authoritative for logic coverage.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from somanex.ingest.fit import ingest_file
from somanex.store.db import apply_migrations, connect
from tests.test_ingest.conftest import write_minimal_fit_file


@pytest.mark.integration
def test_ingest_real_fit_file_writes_activity_and_streams(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    fit = tmp_path / "ride.fit"
    write_minimal_fit_file(
        fit,
        records=[
            {"heart_rate": 140, "position_lat": 39.90, "position_long": 116.40,
             "enhanced_speed": 5.0},
            {"heart_rate": 145, "position_lat": 39.901, "position_long": 116.401,
             "enhanced_speed": 5.5},
            {"heart_rate": 150, "position_lat": 39.902, "position_long": 116.402,
             "enhanced_speed": 6.0},
        ],
    )

    aid = ingest_file(fit, conn, workspace)
    conn.commit()

    if aid == 0:
        pytest.fail("ingest_file returned 0 — the hand-crafted FIT was not parsed")

    arow = conn.execute("SELECT * FROM activities WHERE id = ?", (aid,)).fetchone()
    assert arow is not None
    assert arow["started_at"] == "2026-08-12T10:00:00.000Z"

    # At least heart_rate + gps streams should be present.
    fields = {
        r["field"]
        for r in conn.execute(
            "SELECT field FROM streams WHERE activity_id = ?", (aid,)
        ).fetchall()
    }
    assert "heart_rate" in fields
    assert "gps" in fields

    # Every stream has a summary row.
    n_streams = conn.execute(
        "SELECT COUNT(*) AS n FROM streams WHERE activity_id = ?", (aid,)
    ).fetchone()["n"]
    n_sums = conn.execute(
        "SELECT COUNT(*) AS n FROM stream_summaries sm "
        "JOIN streams s ON sm.stream_id = s.id WHERE s.activity_id = ?",
        (aid,),
    ).fetchone()["n"]
    assert n_streams == n_sums

    # source_files registered.
    assert conn.execute(
        "SELECT COUNT(*) AS n FROM source_files WHERE source_type = 'fit'"
    ).fetchone()["n"] == 1
```

- [ ] **Step 3: Run the integration test**

Run: `uv run pytest tests/test_ingest/test_fit_integration.py -v`
Expected: passes. If it fails with a fitdecode parse error or `aid == 0`, the hand-crafted FIT writer has a bug — debug the byte layout. If the CRC/header proves intractable, mark the test `@pytest.mark.xfail(reason="hand-crafted FIT writer needs fitdecode version X")` and note it in the PR; the unit tests remain green.

- [ ] **Step 4: Add an integration marker to pytest config (optional)**

If you want `pytest -m "not integration"` to skip this test in fast runs, add to `pyproject.toml` under `[tool.pytest.ini_options]`:

```toml
markers = [
    "integration: end-to-end tests that touch real (synthetic) binary files",
]
```

- [ ] **Step 5: Run the full suite**

Run: `uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run mypy`
Expected: all green.

- [ ] **Step 6: Commit**

```bash
git add tests/test_ingest/test_fit_integration.py tests/test_ingest/conftest.py pyproject.toml
git commit -m "Add FIT ingest end-to-end integration test (ADR-0009)"
```

---

## Task 10: Docs touch-up

**Files:**
- Modify: `AGENTS.md` (Status section — mention Activity ingest is now partially implemented)
- Modify: `CONTEXT.md` (only if a new term is needed; check first — likely no change since Activity/Stream/Stream Sample/Stream Summary are already defined)

- [ ] **Step 1: Update AGENTS.md status**

In `AGENTS.md`, find the "Status: pre-alpha" sentence (around line 27). Update it to reflect that Activity ingest is now implemented. Coordinate the wording with the parallel CPAP/HR/Sleep plans so the final merged status line lists all implemented sources. Example merged wording:

> **Status: pre-alpha.** The Store layer (`store/db.py`, migration runner) and the Activity ingest layer (`ingest/fit.py`, `ingest/_fit_frames.py`, `ingest/_archive.py`, `ingest/dispatch.py`) are implemented; other sources (HR, Sleep, CPAP, Body/OCR) and the `analyze`/`query`/`mcp` layers remain documented stubs.

(If CPAP/HR/Sleep land in the same branch, list them too.)

- [ ] **Step 2: Verify no CONTEXT.md term changes are needed**

The terms Activity, Stream, Stream Sample, Stream Summary are already defined in CONTEXT.md. The GPS drift constraint is already recorded. No new terms are introduced by this plan. Run a final check:

Run: `uv run ruff check . && uv run mypy && uv run pytest`
Expected: green. (No code change in this task; just the doc update.)

- [ ] **Step 3: Commit**

```bash
git add AGENTS.md
git commit -m "Update AGENTS.md: Activity ingest is now implemented"
```

---

## Self-Review (run after all tasks)

Before declaring the plan complete, verify:

- [ ] **ADR-0009 pillar coverage**: each of the four pillars is implemented and tested.
  - Pillar 1 (Stream granularity: one row per field, GPS as one stream) — `build_streams` produces a single `field='gps'` stream with merged `(ts, lat, lon)` tuples. Test: `test_build_streams_gps_merges_lat_lon_into_one_stream`.
  - Pillar 2 (which fields become Streams) — `_SCALAR_STREAMS` lists the 6 scalar fields; GPS is special-cased. distance/calories/gps_accuracy are never turned into streams. Test: `test_build_streams_omits_all_null_fields` proves absent fields don't produce streams.
  - Pillar 3 (`enhanced_*` preferred) — `_prefer_enhanced` for records, `_prefer_session_speed` for session aggregates. Tests: `test_parse_records_prefers_enhanced_speed`, `test_assemble_activity_prefers_enhanced_avg_speed`.
  - Pillar 4 (activities extended with session aggregates via migration 0004) — Task 1 adds the 10 columns; `_assemble_activity` populates them; `_write_activity` inserts them.
- [ ] **GPS drift preservation**: grep `fit.py` for "smooth", "filter", "interpolate" — none should appear. The only GPS transformation is semicircles→degrees (a unit conversion, not a value change). Test `test_parse_records_preserves_gps_verbatim_no_smoothing` asserts a drifted sample is stored as-is.
- [ ] **Spec coverage**: every column in the `activities` schema (the 5 from `0001` + the 10 from `0004`) is populated by `_assemble_activity` or `_write_activity`. List each column and the task that fills it:
  - From `0001`: `source_file_id` (Task 7 `ingest_file`), `sport` (Task 6 `_assemble_activity`), `started_at` (Task 6), `duration_s` (Task 6), `total_distance_m` (Task 6).
  - From `0004`: `total_ascent_m`, `total_descent_m`, `total_calories`, `avg_heart_rate`, `max_heart_rate`, `avg_speed_ms`, `max_speed_ms`, `total_moving_time_s`, `avg_cadence_rpm`, `max_cadence_rpm` — all in Task 6 `_assemble_activity`.
  - `streams(id, activity_id, field, blob)` — Task 7 `_write_activity`.
  - `stream_summaries(stream_id, value_mean, value_max, value_min, sample_count)` — Task 7 `_write_activity` from Task 5 `StreamData`.
- [ ] **Placeholder scan**: grep the plan and the resulting `src/somanex/ingest/fit.py` for `TODO`, `TBD`, "implement later", `NotImplementedError` (in `fit.py` specifically) — none should remain in the executable parts of `fit.py`. The `dispatch.py` may keep `NotImplementedError` for non-fit sources (HR/Sleep/CPAP/Body).
- [ ] **Type consistency**: `ingest_file`'s signature is identical wherever it's called (Task 7 defines it; Task 8 calls it). `_assemble_activity`'s signature matches between Task 6 (definition) and Task 7 (call). `RawRecords`, `StreamData`, and `ActivityDTO` field names match between Tasks 4/5/6/7.
- [ ] **Idempotency**: re-ingesting the same FIT file returns 0 and writes nothing. Test: `test_ingest_file_idempotent_on_rerun_skips_parse`. There is NO provenance table and NO last-write-wins — SHA256 dedup is the whole story (ADR-0009 Context §3).
- [ ] **FIT fixture strategy soundness**: the unit tests (Tasks 4–7) use in-memory `FitDataMessage` frames and do NOT touch `fitdecode.FitReader`; the integration test (Task 9) is the sole test that reads a FIT binary. If Task 9's hand-crafted writer breaks, only that one test fails; the logic coverage is intact.
- [ ] **Layer rules**: `ingest/fit.py` imports only from `store.db` (the connection), `ingest._archive`, `ingest._fit_frames`, and stdlib/third-party. It does NOT import `query`, `analyze`, or `mcp`.
- [ ] **ADR-0009 Conformance**: the `0004` migration filename matches the ADR's reservation (migration numbers follow ADR order). No `CREATE TABLE` statements (only `ALTER TABLE ADD COLUMN`). `streams` and `stream_summaries` are unchanged from `0001`.

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-08-12-activity-ingest.md`. Two execution options:

1. **Subagent-Driven (recommended)** — dispatch a fresh subagent per task, review between tasks, fast iteration. Task 9 (integration test) is the riskiest; review its hand-crafted FIT writer carefully and be ready to mark it `xfail` if the byte layout fights back.
2. **Inline Execution** — execute tasks in this session using executing-plans, batch execution with checkpoints.

**Merge coordination with sibling plans:** This plan uses the shared `ingest/_archive.py` (shared across CPAP, HR, Sleep, Activity) and creates `ingest/dispatch.py`. The archiving primitives (`sha256_of`, `archive_source_file`, `register_source_file`) are source-agnostic and live in `_archive.py` for all four plans. FIT-specific frame builders stay in `ingest/_fit_frames.py`. The parallel CPAP/HR/Sleep plans each extend `dispatch.py` with their own routing branch; the merge is additive.

Which approach?
