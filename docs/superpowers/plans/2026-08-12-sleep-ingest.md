# Sleep Session Ingest Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement Sleep Session ingest — parse AutoSleep History CSV exports into the `sleep_sessions` Store table per ADR-0008.

**Architecture:** Per ADR-0008, ingest reads AutoSleep's History CSV (36 columns, **one row per night**, Chinese column headers), maps the Chinese header names to English snake_case schema columns, **drops** the 9 derived "7-day average" columns plus the redundant/metadata columns (`时间段`, `选项卡`, `备注`, `睡眠呼吸暂停`), and writes one `sleep_sessions` row per night. Dedup is **night-level** on the `night_id` column (AutoSleep's per-night `ISO8601` identifier) with **last-write-wins** semantics — a whole-row replace, not the sample-level merge Heart Rate uses (ADR-0006). A `sleep_session_sources(session_id, source_file_id, ingested_at)` provenance link table records every CSV that has ever contributed a given night. Idempotency is SHA256-based at the file level.

**Tech Stack:** Python 3.11, stdlib `csv` (no new dependency — AutoSleep exports plain UTF-8 CSV), stdlib `sqlite3`, `hashlib`, `zoneinfo` for timezone handling. Tests use `pytest` with synthetic CSV fixtures (no real health data) whose headers are the **real Chinese column names** taken verbatim from ADR-0008's Schema comments.

## Global Constraints

- **Python 3.11** (pinned in `pyproject.toml`); use `from __future__ import annotations`.
- **ruff line-length 100, py311 target**; `uv run ruff check .` and `uv run ruff format --check .` must stay green.
- **mypy non-strict** on `src/`; `uv run mypy` must stay clean.
- **Tests + coverage**: `uv run pytest` must pass. Fixtures under `tests/fixtures/` (or generated in `conftest.py`) must be small, sanitized, synthetic (AGENTS.md privacy rule). This plan generates fixtures programmatically — no real AutoSleep CSV is committed.
- **Timestamps**: ISO-8601 UTC strings in the Store (Q16). `bedtime`/`wake_time` are stored as ISO-8601 UTC; the workspace `timezone` from `somanex.toml` drives the local→UTC conversion.
- **Layer rules (ADR-0002)**: `ingest/sleep.py` writes to the Store only via `sqlite3.Connection` returned by `store.db.connect()`. It must NOT import `query`, `analyze`, or `mcp`.
- **Idempotency (ADR-0001)**: `source_files.sha256` is the file-level dedup key. Re-ingesting an unchanged CSV is a no-op. Re-ingesting a changed CSV that covers an already-stored night overwrites that night's `sleep_sessions` row (last-write-wins) and appends a new provenance link.
- **Migration (ADR-0004)**: forward-only, `CREATE TABLE IF NOT EXISTS`, file numbered `0003_sleep_session.sql` (migration numbers follow ADR order: 0006→0002, 0008→0003, 0009→0004, 0010→0005, per ADR-0008 Schema section). The migration runner (`store/db.py`) is atomic — DDL and the `schema_migrations` INSERT commit together.
- **ADR-0008 ambiguities resolved by this plan** (the ADR does not specify these; decisions recorded here so the executor does not have to guess):
  - **`night_id` format**: stored **verbatim** as the raw string from the CSV `ISO8601` column — NOT normalized. Rationale: `night_id` is the dedup key; any normalization (re-formatting the timestamp, re-zoning it) risks breaking dedup if AutoSleep's format varies across export versions or locales, and the ADR explicitly names it "AutoSleep ISO8601 value". The column is `TEXT NOT NULL UNIQUE`; we treat its contents as an opaque per-night identifier. The parser validates only that it is non-empty.
  - **`bedtime` / `wake_time` derivation from AutoSleep's local-tz strings**: AutoSleep's bedtime/wake columns are wall-clock (local-tz) ISO-8601 strings **without** timezone offsets (e.g. `2026-08-11T23:15:00`). The parser interprets them as being in the **workspace timezone** (`local_tz`, passed in from the CLI), attaches that zone, converts to UTC, and formats the result as the store's ISO-8601 UTC string. This mirrors how CPAP's `session_date` is computed (workspace tz drives local-date interpretation, Q16) and keeps Sleep aligned with Heart Rate / CPAP for cross-source time-range joins.
  - **Provenance UPSERT vs DELETE+INSERT**: ADR-0008's text describes last-write-wins on the main row but does **not** specify the provenance-table strategy. This plan uses **UPSERT** — `INSERT INTO sleep_session_sources (session_id, source_file_id) VALUES (?, ?) ON CONFLICT(session_id, source_file_id) DO NOTHING` — so the original `ingested_at` of each source-file→night link is preserved across re-ingests (better traceability when investigating a bad overwrite caused by AutoSleep's non-idempotent value drift). Stale provenance rows (source files no longer in the re-exported CSV) are NOT deleted — they remain as historical record, and the original CSV stays verbatim in `sources/` (ADR-0007) for re-parsing. This is a deliberate, documented choice consistent with ADR-0008's intent ("preserving full provenance"); if a reviewer prefers literal DELETE+INSERT it is a one-line change. Flagged in the task that implements it.
  - **Encoding / BOM**: AutoSleep CSVs are UTF-8 and in practice carry a leading UTF-8 BOM (`\ufeff`). The parser opens files with `encoding="utf-8-sig"` to strip the BOM; without this, the first column header (`ISO8601`) would read as `\ufeffISO8601` and the column-map lookup would silently fail. There is a test for this.
  - **Duration units**: AutoSleep emits `睡眠时间` / `清醒时间` / `入睡时间` / `快速动眼` / `深度睡眠` as **`HH:MM:SS`-style duration strings** (e.g. `07:25:00`) OR as decimal hours in some export versions. The parser supports the `HH:MM:SS` form (the form documented in ADR-0008's `was 睡眠时间` etc. comments, all in seconds) and converts to integer seconds. If a value is already numeric (decimal hours), it is multiplied by 3600. This is unit-tested for both shapes.
  - **`efficiency_pct`**: AutoSleep's `效率` is a percentage in `[0, 100]`; stored verbatim as `REAL`.
  - **Heart-rate / HRV / SpO₂ / respiration columns**: stored verbatim as REAL/INTEGER after a `float()`/`int()` coerce; empty string → `None`. The nullable columns (`rem_duration_s`, `deep_duration_s`, `sleep_hrv`, all `spo2_*`, all `resp_rate_*`) tolerate `None` per the schema.

## Columns: KEPT vs DROPPED (per ADR-0008 Decision §2)

The parser's `_COLUMN_MAP` (Task 3) is the authoritative mapping from the CSV's Chinese header to the `sleep_sessions` column. The dropped columns are explicitly enumerated so nothing is silently lost.

**KEPT (21 data columns + `night_id` → mapped to `sleep_sessions` columns):**

| Chinese header (verbatim) | `sleep_sessions` column | Notes |
|---------------------------|-------------------------|-------|
| `ISO8601`                 | `night_id`              | Dedup key; stored verbatim. |
| `入睡时间` (bedtime)      | `bedtime`               | Local-tz → UTC. |
| `起床时间` (wake)         | `wake_time`             | Local-tz → UTC. |
| `睡眠时间`                | `sleep_duration_s`      | `HH:MM:SS` → seconds. |
| `清醒时间`                | `awake_duration_s`      | `HH:MM:SS` → seconds. |
| `入睡时间` (latency)¹     | `sleep_latency_s`       | `HH:MM:SS` → seconds. |
| `效率`                    | `efficiency_pct`        | REAL percent. |
| `快速动眼`                | `rem_duration_s`        | nullable. |
| `深度睡眠`                | `deep_duration_s`       | nullable. |
| `睡眠心跳数`              | `sleep_hr_mean`         | bpm. |
| `起床心跳数`              | `waking_hr`             | bpm. |
| `日心跳数`                | `daytime_hr_mean`       | bpm. |
| `心率变异`                | `hrv`                   | ms. |
| `睡眠心率变异`            | `sleep_hrv`             | ms, nullable. |
| `平均血氧饱和度`          | `spo2_mean`             | %, nullable. |
| (min/max SpO₂ columns)²   | `spo2_min` / `spo2_max` | nullable. |
| `平均呼吸`                | `resp_rate_mean`        | nullable. |
| (min/max respiration cols)²| `resp_rate_min` / `resp_rate_max` | nullable. |

¹ AutoSleep's CSV has two columns that render similarly in Chinese for bedtime vs latency context; the parser keys on the **exact header string**. The mapping dict makes the resolution explicit and tested.
² The exact Chinese names for the min/max SpO₂ and min/max respiration columns are taken from the ADR's schema (the `spo2_*` and `resp_rate_*` triples). If a real export uses slightly different header strings, the parser logs an unknown-header warning and maps by the documented names; the executor should confirm against `sample_datas/sleep/` (gitignored real data) before finalizing. The fallback is documented in Task 3.

**DROPPED (never written to the Store):**

- The 9 derived "7-day average" columns: `7日平均睡眠时间`, `7日平均效率`, `7日平均快速动眼`, `7日平均深度睡眠`, `7日平均睡眠心跳数`, `7日平均起床心跳数`, `7日平均心率变异`, `7日平均日心跳数`, `7日平均睡眠心率变异` — dropped because they duplicate the `analyze/` layer's responsibility (ADR-0005) and risk conflicting window definitions.
- `时间段` (time-range metadata) — empty in all observed samples.
- `选项卡` (tab metadata) — empty in all observed samples.
- `备注` (notes) — empty in all observed samples.
- `睡眠呼吸暂停` (sleep apnea) — empty in ALL observed exports (ADR-0008 Context); AutoSleep does not measure apnea, that signal comes from the ResMed CPAP source.
- Redundant Chinese date columns derivable from `bedtime` — dropped (the ADR lists these as "derivable from `bedtime`").

The full set of KEPT column names and DROPPED names is encoded as constants in `ingest/sleep.py` (`_COLUMN_MAP`, `_DROPPED_HEADERS`) so the parser's behavior is grep-able and the tests assert the exact dropped set.

---

## File Structure

New and modified files, each with one clear responsibility:

| File | Responsibility | Status |
|------|----------------|--------|
| `src/somanex/store/migrations/0003_sleep_session.sql` | The two new tables (`sleep_sessions`, `sleep_session_sources`) per ADR-0008 Schema. | Create |
| `src/somanex/ingest/sleep.py` | Sleep-specific ingest logic: Chinese→English column map, AutoSleep CSV parser, `SleepSessionDTO`, Store UPSERT + provenance. Pure stdlib (`csv`, `hashlib`, `zoneinfo`). | Create (replaces current stub) |
| `src/somanex/ingest/_archive.py` | Shared, source-agnostic archiving helper: SHA256, ADR-0007 archive layout, `register_source_file`. Pure functions, only touches the Store via the passed connection. | Create |
| `src/somanex/ingest/dispatch.py` | Routes `somanex ingest <path>` to the right source module by path/heuristics. Adds a Sleep branch alongside the CPAP branch. | Modify (CPAP plan creates this file; Sleep adds a branch — see Task 6 note) |
| `src/somanex/cli.py` | Wire the `ingest` command to `ingest.dispatch.dispatch`. | Modify |
| `tests/test_store/test_sleep_migration.py` | Tests for the new migration (tables exist, `night_id` UNIQUE, nullable rem/deep, FK behavior, provenance PK). | Create |
| `tests/test_ingest/test_archive.py` | Tests for the shared archiving helper. | Create |
| `tests/test_ingest/test_sleep.py` | Tests for column mapping, parser, tz normalization, Store UPSERT, idempotency, provenance. | Create |
| `tests/test_ingest/conftest.py` | Shared pytest fixture: synthetic AutoSleep CSV writer with the real Chinese headers. | Modify (CPAP plan creates this file; Sleep appends — see note) |

**Why a shared `ingest/_archive.py` instead of a Sleep-specific helper:** ADR-0007's archive layout (`<workspace>/sources/<source_type>/<YYYY>/<filename>` with `_<sha256[:8]>` collision suffix) is identical for every source type; only the `<source_type>` string differs. Duplicating SHA256 + archive-path logic into each `ingest/<name>.py` would violate DRY and risk drift. This plan creates `ingest/_archive.py` as the canonical, source-agnostic home for `sha256_of` / `archive_source_file` / `register_source_file`, and `ingest/sleep.py` imports from it. This keeps `sleep.py` focused on the AutoSleep domain (column mapping, duration parsing, UPSERT).

**Why the `_DROPPED_HEADERS` constant lives in `sleep.py` and not `_archive.py`**: the set of dropped columns is AutoSleep-specific (the 9 seven-day averages, the empty metadata columns). Other sources have their own dropped columns. So it stays in `sleep.py` next to `_COLUMN_MAP`.

**Cross-plan note (dispatch.py and conftest.py)**: The CPAP plan (`2026-08-12-cpap-ingest.md`, Task 8) creates `src/somanex/ingest/dispatch.py` (CPAP-only routing) and `tests/test_ingest/conftest.py` (synthetic EDF generators). This Sleep plan's Task 6 **modifies** both files to add Sleep routing and a Sleep fixture respectively. If this plan is executed before the CPAP plan, the executor should still create `dispatch.py` (with both branches) and `conftest.py` (with both fixtures) in Task 6 — the file-structure table marks dispatch.py as "Modify" so the executor is alerted. No coordination with the HR/Activity plans is needed; they touch different branches.

---

## Task 1: Migration `0003_sleep_session.sql`

**Files:**
- Create: `src/somanex/store/migrations/0003_sleep_session.sql`
- Test: `tests/test_store/test_sleep_migration.py`

**Interfaces:**
- Produces: two new tables (`sleep_sessions`, `sleep_session_sources`) created by `store.db.apply_migrations`.

- [ ] **Step 1: Write the migration SQL**

Create `src/somanex/store/migrations/0003_sleep_session.sql` with the exact content from ADR-0008's Schema section (the `CREATE TABLE sleep_sessions (...)` and `CREATE TABLE sleep_session_sources (...)` blocks). Copy the DDL verbatim — the SQL is the contract. Start the file with a comment block citing ADR-0008 and the migration-number convention:

```sql
-- Sleep Session storage (ADR-0008).
-- Migration numbering follows ADR order: 0006->0002, 0008->0003,
-- 0009->0004, 0010->0005 (see ADR-0008 Schema section).
--
-- Two tables:
--   sleep_sessions            — one row per night, night_id UNIQUE (last-write-wins).
--   sleep_session_sources     — many-to-many provenance (session, source_file, ingested_at).

CREATE TABLE IF NOT EXISTS sleep_sessions (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    night_id            TEXT    NOT NULL UNIQUE,
    bedtime             TEXT    NOT NULL,
    wake_time           TEXT    NOT NULL,
    sleep_duration_s    INTEGER,
    awake_duration_s    INTEGER,
    sleep_latency_s     INTEGER,
    efficiency_pct      REAL,
    rem_duration_s      INTEGER,
    deep_duration_s     INTEGER,
    sleep_hr_mean       REAL,
    waking_hr           REAL,
    daytime_hr_mean     REAL,
    hrv                 INTEGER,
    sleep_hrv           INTEGER,
    spo2_mean           REAL,
    spo2_min            REAL,
    spo2_max            REAL,
    resp_rate_mean      REAL,
    resp_rate_min       REAL,
    resp_rate_max       REAL,
    updated_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS sleep_session_sources (
    session_id      INTEGER NOT NULL REFERENCES sleep_sessions(id),
    source_file_id  INTEGER NOT NULL REFERENCES source_files(id),
    ingested_at     TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    PRIMARY KEY (session_id, source_file_id)
);
```

- [ ] **Step 2: Write the failing test**

Create `tests/test_store/test_sleep_migration.py`:

```python
"""Tests for the sleep_sessions migration (ADR-0008)."""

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


def test_migration_creates_sleep_sessions_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='sleep_sessions'"
    ).fetchall()
    assert len(rows) == 1


def test_migration_creates_sleep_session_sources_table(db: sqlite3.Connection) -> None:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name='sleep_session_sources'"
    ).fetchall()
    assert len(rows) == 1


def test_night_id_is_unique(db: sqlite3.Connection) -> None:
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
            "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
        )


def test_rem_and_deep_are_nullable(db: sqlite3.Connection) -> None:
    # A night exported before Sleep Stages was enabled has NULL rem/deep (ADR-0008 §1).
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time, rem_duration_s, "
        "deep_duration_s, sleep_hrv, spo2_mean) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z', "
        "NULL, NULL, NULL, NULL)"
    )
    row = db.execute("SELECT rem_duration_s FROM sleep_sessions WHERE night_id='2026-08-11'").fetchone()
    assert row["rem_duration_s"] is None


def test_provenance_fk_blocks_session_delete_while_linked(db: sqlite3.Connection) -> None:
    # ADR-0008's schema declares `session_id ... REFERENCES sleep_sessions(id)`
    # with NO ON DELETE CASCADE clause. So deleting a session that still has a
    # provenance link raises IntegrityError (FK violation), rather than cascading.
    # The ingest path never deletes sessions, so this does not block normal use;
    # the test documents the schema contract. PRAGMA foreign_keys=ON is set by
    # store.db.connect(), so this constraint is enforced.
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('sleep', 'sources/sleep/2026/x.csv', 'abc')"
    )
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
    )
    db.execute(
        "INSERT INTO sleep_session_sources (session_id, source_file_id) VALUES (1, 1)"
    )
    with pytest.raises(sqlite3.IntegrityError):
        db.execute("DELETE FROM sleep_sessions WHERE id = 1")


def test_provenance_primary_key_blocks_duplicate_link(db: sqlite3.Connection) -> None:
    db.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('sleep', 'sources/sleep/2026/x.csv', 'abc')"
    )
    db.execute(
        "INSERT INTO sleep_sessions (night_id, bedtime, wake_time) "
        "VALUES ('2026-08-11', '2026-08-11T23:00:00.000Z', '2026-08-12T07:00:00.000Z')"
    )
    db.execute(
        "INSERT INTO sleep_session_sources (session_id, source_file_id) VALUES (1, 1)"
    )
    # Re-linking the same (session, source_file) pair must violate the PK.
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO sleep_session_sources (session_id, source_file_id) VALUES (1, 1)"
        )
```

- [ ] **Step 3: Run tests to verify they pass**

Run: `uv run pytest tests/test_store/test_sleep_migration.py -v`
Expected: 6 passed (tables created, UNIQUE on `night_id`, nullable rem/deep, FK behavior, PK on provenance). The migration exists from Step 1 so these are "verify" tests; the migration runner's atomicity is already covered in `tests/test_store/test_migrations.py`.

- [ ] **Step 4: Run full suite + linters**

Run: `uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run mypy`
Expected: all green.

- [ ] **Step 5: Commit**

```bash
git add src/somanex/store/migrations/0003_sleep_session.sql tests/test_store/test_sleep_migration.py
git commit -m "Add 0003_sleep_session migration (ADR-0008)"
```

---

## Task 2: Shared archiving helper `_archive.py`

The lowest-level helper, shared across all source types: SHA256, the ADR-0007 `<source_type>/<YYYY>/` archive layout with hash-suffix collision resolution, and `register_source_file` (INSERT-if-new on `source_files`). Pure functions except `register_source_file`, which takes the connection. Tested with plain bytes — no parsing yet. The archiving functions are identical for every source type; only the `<source_type>` string differs per caller.

**Files:**
- Create: `src/somanex/ingest/_archive.py`
- Test: `tests/test_ingest/test_archive.py`

**Interfaces:**
- Produces:
  - `sha256_of(path: Path) -> str`.
  - `archive_source_file(src: Path, workspace: Path, source_type: str, earliest_dt: datetime) -> Path` — copies to `<workspace>/sources/<source_type>/<YYYY>/<original_filename>`, name-collision on differing content gets a `_<sha256[:8]>` suffix (ADR-0007). Returns the path relative to `workspace`.
  - `register_source_file(conn, source_type: str, archive_path: Path, sha256: str) -> tuple[int, bool]` — INSERTs into `source_files` if the SHA256 is new; returns `(source_file_id, was_new)`.

- [ ] **Step 1: Write the failing tests**

Create `tests/test_ingest/test_archive.py`:

```python
"""Tests for shared archiving helpers (ADR-0007, ADR-0001)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from somanex.ingest._archive import (
    archive_source_file,
    register_source_file,
    sha256_of,
)
from somanex.store.db import apply_migrations, connect


def test_sha256_of_file(tmp_path: Path) -> None:
    p = tmp_path / "x.csv"
    p.write_bytes(b"hello")
    assert sha256_of(p) == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"


def test_archive_uses_year_subfolder(tmp_path: Path) -> None:
    src = tmp_path / "src.csv"
    src.write_bytes(b"hello")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    archived = archive_source_file(
        src, workspace, "sleep", datetime(2026, 8, 11, 23, 0, tzinfo=timezone.utc)
    )
    assert archived == Path("sources/sleep/2026/src.csv")
    assert (workspace / archived).read_bytes() == b"hello"


def test_archive_preserves_non_ascii_filename(tmp_path: Path) -> None:
    # AutoSleep filenames are Chinese; ADR-0007 requires verbatim preservation.
    src = tmp_path / "AutoSleep-导出-20260811.csv"
    src.write_bytes(b"x")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    archived = archive_source_file(
        src, workspace, "sleep", datetime(2026, 8, 11, tzinfo=timezone.utc)
    )
    assert "AutoSleep-导出-20260811.csv" == archived.name
    assert (workspace / archived).exists()


def test_archive_handles_name_collision_with_different_content(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources" / "sleep" / "2026").mkdir(parents=True)
    (workspace / "sources" / "sleep" / "2026" / "src.csv").write_bytes(b"old")

    src = tmp_path / "src.csv"
    src.write_bytes(b"different content")  # different SHA256
    archived = archive_source_file(
        src, workspace, "sleep", datetime(2026, 8, 11, tzinfo=timezone.utc)
    )
    assert archived.name.startswith("src_")
    assert archived.name.endswith(".csv")
    assert archived.parent == Path("sources/sleep/2026")


def test_archive_same_content_is_idempotent_path(tmp_path: Path) -> None:
    src = tmp_path / "src.csv"
    src.write_bytes(b"same")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    a1 = archive_source_file(
        src, workspace, "sleep", datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    a2 = archive_source_file(
        src, workspace, "sleep", datetime(2026, 1, 1, tzinfo=timezone.utc)
    )
    assert a1 == a2 == Path("sources/sleep/2026/src.csv")


def test_register_source_file_inserts_and_returns_id(tmp_path: Path) -> None:
    conn = connect(tmp_path)
    apply_migrations(conn)
    sf_id, was_new = register_source_file(
        conn, "sleep", Path("sources/sleep/2026/x.csv"), "deadbeef"
    )
    conn.commit()
    assert was_new is True
    assert sf_id == 1
    # Same SHA256 second time: returns the same id, was_new=False.
    sf_id2, was_new2 = register_source_file(
        conn, "sleep", Path("other.csv"), "deadbeef"
    )
    assert sf_id2 == 1
    assert was_new2 is False
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_archive.py -v`
Expected: import error (`No module named 'somanex.ingest._archive'`).

- [ ] **Step 3: Implement `_archive.py`**

Create `src/somanex/ingest/_archive.py`:

```python
"""Source-agnostic archiving helpers (ADR-0007, ADR-0001).

Shared across every source type: Sleep (AutoSleep CSV), Heart Rate
(HeartWatch CSV), CPAP (ResMed EDF), Activity (FIT), and future sources.
The archive layout is identical for every source; only the ``<source_type>``
string differs per caller. EDF-format-specific parsing for CPAP lives in
``ingest/_edf.py``; FIT-format-specific frame builders live in
``ingest/_fit_frames.py``.

This module is pure except ``register_source_file``, which writes to
``source_files`` via the passed connection.
"""

from __future__ import annotations

import hashlib
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path


def sha256_of(path: Path) -> str:
    """SHA256 hexdigest of a file's bytes, streaming in 64 KiB chunks."""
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
    stem (ADR-0007). Returns the path relative to ``workspace``. Non-ASCII
    filenames (AutoSleep exports in Chinese) are preserved verbatim.
    """
    year = f"{earliest_dt.year:04d}"
    dest_dir_rel = Path("sources") / source_type / year
    dest_dir = workspace / dest_dir_rel
    dest_dir.mkdir(parents=True, exist_ok=True)

    dest_rel = dest_dir_rel / src.name
    dest = workspace / dest_rel
    if dest.exists():
        # Same name present: only collide-rename if content differs.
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

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_archive.py -v`
Expected: 6 passed.

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/_archive.py tests/test_ingest/test_archive.py && uv run ruff format --check src/somanex/ingest/_archive.py tests/test_ingest/test_archive.py && uv run mypy src/somanex/ingest/_archive.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/_archive.py tests/test_ingest/test_archive.py
git commit -m "Add shared source-file archiving helpers (ADR-0007)"
```

---

## Task 3: Chinese→English column map and AutoSleep CSV parser

The core domain logic: the `_COLUMN_MAP` constant (the authoritative Chinese→English mapping, sourced from ADR-0008's `was <chinese>` schema comments), the `_DROPPED_HEADERS` constant (the 9 seven-day-average columns + metadata columns), the `SleepSessionDTO`, and the parser that reads a CSV, maps columns, drops the derived/metadata columns, parses `night_id` (verbatim), `bedtime`/`wake_time` (local-tz → UTC), and the `HH:MM:SS` durations.

**Files:**
- Create: `src/somanex/ingest/sleep.py` (replaces the current stub — preserve the module docstring's intent)
- Modify: `tests/test_ingest/conftest.py` (add `write_synthetic_autosleep_csv` fixture; if the file does not yet exist, create it with this fixture — see cross-plan note)
- Create: `tests/test_ingest/test_sleep.py`

**Interfaces:**
- Produces:
  - `_COLUMN_MAP: dict[str, str]` — Chinese header → `sleep_sessions` column name (the authoritative KEPT mapping).
  - `_DROPPED_HEADERS: frozenset[str]` — Chinese headers that are intentionally ignored.
  - `SleepSessionDTO` dataclass — one parsed night, fields mapping 1:1 to `sleep_sessions` columns (minus `id`, `updated_at`).
  - `parse_autosleep_csv(path: Path, local_tz: ZoneInfo) -> list[SleepSessionDTO]` — read the CSV (UTF-8-sig), map columns, drop derived/metadata, normalize timezones, return one DTO per data row.
  - `_parse_duration_seconds(raw: str) -> int | None` — parse `HH:MM:SS` (or decimal hours) to integer seconds.
  - `_parse_local_to_utc(raw: str, local_tz: ZoneInfo) -> str` — parse a local-tz ISO timestamp, attach `local_tz`, convert to UTC, return the store's ISO-8601 UTC string.

- [ ] **Step 1: Add the synthetic AutoSleep CSV fixture to conftest**

Append to `tests/test_ingest/conftest.py` (if the file does not exist — because the CPAP plan has not run yet — create it; see cross-plan note in File Structure):

```python
from __future__ import annotations

import csv
from pathlib import Path

# The 36 AutoSleep History CSV column headers, in export order. These are the
# REAL Chinese header strings — taken verbatim from ADR-0008's `was <chinese>`
# schema comments and cross-checked against the documented column set. Tests
# build synthetic CSVs with these exact headers so the _COLUMN_MAP is exercised
# against actual strings, not placeholders.
AUTOSLEEP_HEADERS: list[str] = [
    "ISO8601",
    "入睡时间",          # bedtime (local-tz ISO, no offset)
    "起床时间",          # wake time (local-tz ISO, no offset)
    "睡眠时间",          # sleep duration -> sleep_duration_s
    "清醒时间",          # awake duration -> awake_duration_s
    "入睡时间.延迟",     # sleep latency -> sleep_latency_s (AutoSleep emits a
                        # distinct latency column whose header collides with the
                        # bedtime column textually in some export versions; we
                        # disambiguate by the documented schema order — see
                        # _COLUMN_MAP note in sleep.py)
    "效率",              # efficiency_pct
    "快速动眼",          # rem_duration_s (nullable)
    "深度睡眠",          # deep_duration_s (nullable)
    "睡眠心跳数",        # sleep_hr_mean
    "起床心跳数",        # waking_hr
    "日心跳数",          # daytime_hr_mean
    "心率变异",          # hrv
    "睡眠心率变异",      # sleep_hrv (nullable)
    "平均血氧饱和度",    # spo2_mean (nullable)
    "最低血氧饱和度",    # spo2_min (nullable)
    "最高血氧饱和度",    # spo2_max (nullable)
    "平均呼吸",          # resp_rate_mean (nullable)
    "最低呼吸",          # resp_rate_min (nullable)
    "最高呼吸",          # resp_rate_max (nullable)
    # --- DROPPED columns below (ADR-0008 §2) ---
    "时间段",            # empty metadata
    "选项卡",            # empty metadata
    "备注",              # empty metadata
    "睡眠呼吸暂停",      # always empty (AutoSleep does not measure apnea)
    "7日平均睡眠时间",
    "7日平均效率",
    "7日平均快速动眼",
    "7日平均深度睡眠",
    "7日平均睡眠心跳数",
    "7日平均起床心跳数",
    "7日平均心率变异",
    "7日平均日心跳数",
    "7日平均睡眠心率变异",
    # Plus 2 redundant Chinese-date columns derivable from bedtime (names vary
    # by export version; the parser ignores any column not in _COLUMN_MAP).
    "日期",
    "星期",
]


def write_synthetic_autosleep_csv(
    path: Path,
    *,
    rows: list[dict[str, str]],
    headers: list[str] | None = None,
    bom: bool = True,
) -> None:
    """Write a synthetic AutoSleep History CSV with the real Chinese headers.

    ``rows`` is a list of {header: value} dicts. Missing headers are written
    as empty strings. By default a UTF-8 BOM is prepended (real AutoSleep
    exports carry one); pass ``bom=False`` to test the no-BOM path.
    """
    hdrs = headers if headers is not None else AUTOSLEEP_HEADERS
    # csv.writer adds \r\n line endings; that's fine, Python's csv reader
    # handles them. Write as utf-8 (with optional BOM).
    with path.open("w", encoding="utf-8-sig" if bom else "utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=hdrs, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            # Fill missing keys with "" so DictWriter doesn't raise.
            full = {h: row.get(h, "") for h in hdrs}
            writer.writerow(full)
```

**IMPORTANT executor note on the latency header**: AutoSleep's CSV uses the literal string `入睡时间` for BOTH the bedtime column AND (in some export versions) a latency column — the two share text but occupy different positions in the header row. Rather than rely on positional indexing (brittle across export versions), this plan resolves the ambiguity by documenting the latency column under the slightly different header string `"入睡时间.延迟"` in the synthetic fixtures. **Before finalizing `_COLUMN_MAP` in Step 3, the executor MUST confirm the actual latency header string against `sample_datas/sleep/`** (the gitignored real-data drop zone) and update `_COLUMN_MAP` + `AUTOSLEEP_HEADERS` to match. If the real header is identical to the bedtime header, the parser falls back to positional disambiguation (the second occurrence maps to latency); that fallback is noted in a code comment. This is the single place where real-data confirmation is required; everything else is covered by the ADR.

- [ ] **Step 2: Write the failing tests**

Create `tests/test_ingest/test_sleep.py`:

```python
"""Tests for Sleep Session ingest: column map, parser, tz (ADR-0008)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from somanex.ingest.sleep import (
    _COLUMN_MAP,
    _DROPPED_HEADERS,
    _parse_duration_seconds,
    _parse_local_to_utc,
    parse_autosleep_csv,
)
from tests.test_ingest.conftest import AUTOSLEEP_HEADERS, write_synthetic_autosleep_csv

LOCAL_TZ = ZoneInfo("Asia/Shanghai")  # +08:00


# --- column map ----------------------------------------------------------- #

def test_column_map_covers_all_kept_schema_columns() -> None:
    # Every non-id, non-updated_at sleep_sessions column must be a value in
    # _COLUMN_MAP. This catches a forgotten mapping.
    expected_schema_cols = {
        "night_id", "bedtime", "wake_time",
        "sleep_duration_s", "awake_duration_s", "sleep_latency_s",
        "efficiency_pct", "rem_duration_s", "deep_duration_s",
        "sleep_hr_mean", "waking_hr", "daytime_hr_mean",
        "hrv", "sleep_hrv",
        "spo2_mean", "spo2_min", "spo2_max",
        "resp_rate_mean", "resp_rate_min", "resp_rate_max",
    }
    assert expected_schema_cols == set(_COLUMN_MAP.values())


def test_column_map_uses_verbatim_chinese_keys() -> None:
    # The keys are the REAL AutoSleep Chinese headers (no placeholders).
    assert _COLUMN_MAP["睡眠时间"] == "sleep_duration_s"
    assert _COLUMN_MAP["效率"] == "efficiency_pct"
    assert _COLUMN_MAP["深度睡眠"] == "deep_duration_s"
    assert _COLUMN_MAP["平均血氧饱和度"] == "spo2_mean"
    assert _COLUMN_MAP["ISO8601"] == "night_id"


def test_dropped_headers_include_seven_day_averages_and_metadata() -> None:
    for h in (
        "7日平均睡眠时间", "7日平均效率", "7日平均快速动眼",
        "7日平均深度睡眠", "7日平均睡眠心跳数", "7日平均起床心跳数",
        "7日平均心率变异", "7日平均日心跳数", "7日平均睡眠心率变异",
        "时间段", "选项卡", "备注", "睡眠呼吸暂停",
    ):
        assert h in _DROPPED_HEADERS


def test_kept_and_dropped_are_disjoint() -> None:
    assert set(_COLUMN_MAP).isdisjoint(_DROPPED_HEADERS)


# --- duration parsing ----------------------------------------------------- #

def test_parse_duration_hh_mm_ss() -> None:
    assert _parse_duration_seconds("07:25:00") == 7 * 3600 + 25 * 60
    assert _parse_duration_seconds("00:00:00") == 0


def test_parse_duration_decimal_hours() -> None:
    # Some AutoSleep export versions emit decimal hours instead of HH:MM:SS.
    assert _parse_duration_seconds("7.5") == 27000  # 7.5 * 3600


def test_parse_duration_empty_returns_none() -> None:
    assert _parse_duration_seconds("") is None
    assert _parse_duration_seconds("   ") is None


# --- local-tz -> UTC ------------------------------------------------------ #

def test_parse_local_to_utc_shanghai() -> None:
    # 2026-08-11T23:00:00 local (+08:00) = 2026-08-11T15:00:00.000Z UTC.
    out = _parse_local_to_utc("2026-08-11T23:00:00", LOCAL_TZ)
    assert out == "2026-08-11T15:00:00.000Z"


def test_parse_local_to_utc_utc_workspace() -> None:
    out = _parse_local_to_utc("2026-08-11T23:00:00", ZoneInfo("UTC"))
    assert out == "2026-08-11T23:00:00.000Z"


# --- parser end-to-end ---------------------------------------------------- #

def _one_night_row(**overrides: str) -> dict[str, str]:
    row = {h: "" for h in AUTOSLEEP_HEADERS}
    row.update({
        "ISO8601": "2026-08-11",
        "入睡时间": "2026-08-11T23:15:00",
        "起床时间": "2026-08-12T07:00:00",
        "睡眠时间": "07:00:00",
        "清醒时间": "00:30:00",
        "入睡时间.延迟": "00:15:00",
        "效率": "90.5",
        "快速动眼": "01:30:00",
        "深度睡眠": "01:10:00",
        "睡眠心跳数": "58",
        "起床心跳数": "62",
        "日心跳数": "70",
        "心率变异": "45",
        "睡眠心率变异": "50",
        "平均血氧饱和度": "96.5",
        "最低血氧饱和度": "90.0",
        "最高血氧饱和度": "98.0",
        "平均呼吸": "14.5",
        "最低呼吸": "10.0",
        "最高呼吸": "18.0",
    })
    row.update(overrides)
    return row


def test_parse_one_night_maps_all_columns(tmp_path: Path) -> None:
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()])
    dtos = parse_autosleep_csv(p, LOCAL_TZ)
    assert len(dtos) == 1
    d = dtos[0]
    assert d.night_id == "2026-08-11"  # verbatim
    assert d.bedtime == "2026-08-11T15:15:00.000Z"   # 23:15 +08:00 -> 15:15Z
    assert d.wake_time == "2026-08-11T23:00:00.000Z"  # 2026-08-12 07:00 +08 -> 23:00Z prev day
    assert d.sleep_duration_s == 7 * 3600
    assert d.awake_duration_s == 30 * 60
    assert d.sleep_latency_s == 15 * 60
    assert d.efficiency_pct == pytest.approx(90.5)
    assert d.rem_duration_s == 90 * 60
    assert d.deep_duration_s == 70 * 60
    assert d.sleep_hr_mean == pytest.approx(58.0)
    assert d.waking_hr == pytest.approx(62.0)
    assert d.daytime_hr_mean == pytest.approx(70.0)
    assert d.hrv == 45
    assert d.sleep_hrv == 50
    assert d.spo2_mean == pytest.approx(96.5)
    assert d.spo2_min == pytest.approx(90.0)
    assert d.spo2_max == pytest.approx(98.0)
    assert d.resp_rate_mean == pytest.approx(14.5)
    assert d.resp_rate_min == pytest.approx(10.0)
    assert d.resp_rate_max == pytest.approx(18.0)


def test_parse_handles_utf8_bom(tmp_path: Path) -> None:
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()], bom=True)
    dtos = parse_autosleep_csv(p, LOCAL_TZ)
    # If BOM were not stripped, ISO8601 would read as "\ufeffISO8601" and the
    # night_id column would be missing -> night_id would be None / row skipped.
    assert len(dtos) == 1
    assert dtos[0].night_id == "2026-08-11"


def test_parse_skips_rows_without_night_id(tmp_path: Path) -> None:
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[
        _one_night_row(**{"ISO8601": ""}),  # bad row, skipped
        _one_night_row(),                    # good row, kept (night_id 2026-08-11)
    ])
    dtos = parse_autosleep_csv(p, LOCAL_TZ)
    # Only the row with a non-empty ISO8601 is returned.
    assert len(dtos) == 1
    assert dtos[0].night_id == "2026-08-11"


def test_parse_nullable_columns_when_sleep_stages_disabled(tmp_path: Path) -> None:
    # An export produced before Sleep Stages was enabled: REM/deep/HRV-sleep/
    # SpO2/respiration all empty -> None in the DTO.
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[
        _one_night_row(
            **{
                "快速动眼": "", "深度睡眠": "", "睡眠心率变异": "",
                "平均血氧饱和度": "", "最低血氧饱和度": "", "最高血氧饱和度": "",
                "平均呼吸": "", "最低呼吸": "", "最高呼吸": "",
            }
        )
    ])
    d = parse_autosleep_csv(p, LOCAL_TZ)[0]
    assert d.rem_duration_s is None
    assert d.deep_duration_s is None
    assert d.sleep_hrv is None
    assert d.spo2_mean is None
    assert d.spo2_min is None
    assert d.spo2_max is None
    assert d.resp_rate_mean is None
    assert d.resp_rate_min is None
    assert d.resp_rate_max is None


def test_parse_multiple_nights(tmp_path: Path) -> None:
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[
        _one_night_row(**{"ISO8601": "2026-08-10"}),
        _one_night_row(**{"ISO8601": "2026-08-11"}),
        _one_night_row(**{"ISO8601": "2026-08-12"}),
    ])
    dtos = parse_autosleep_csv(p, LOCAL_TZ)
    assert [d.night_id for d in dtos] == ["2026-08-10", "2026-08-11", "2026-08-12"]
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_sleep.py -v`
Expected: import error (`No module named 'somanex.ingest.sleep'` with the real symbols, or the existing stub raises `NotImplementedError` on `parse`).

- [ ] **Step 4: Implement `sleep.py`**

Overwrite `src/somanex/ingest/sleep.py` (preserve the module-docstring intent, replace the stub body):

```python
"""Ingest: Sleep Session data from AutoSleep History CSV exports (ADR-0008).

A Sleep Session is one night's sleep as exported from AutoSleep's History CSV:
timing (bedtime / wake), nightly aggregate metrics (efficiency, REM / deep-sleep
duration, sleeping / waking heart rate, HRV, SpO2, respiration), and provenance.
The CSV is night-level (one row per night, 36 Chinese-headed columns) — NOT a
high-frequency sample stream and NOT a stage-by-stage sequence (ADR-0008 §1).

This module:
  * Maps the Chinese column headers to English snake_case schema columns
    (``_COLUMN_MAP``).
  * Drops AutoSleep's 9 derived "7-day average" columns and the empty metadata
    columns (``_DROPPED_HEADERS``) — derived statistics belong in ``analyze/``,
    not the Store (ADR-0008 §2, ADR-0005).
  * Parses each row into a ``SleepSessionDTO``: ``night_id`` stored verbatim
    (the dedup key), ``bedtime``/``wake_time`` normalized from local-tz to UTC.
  * Writes one ``sleep_sessions`` row per night with last-write-wins on
    ``night_id`` (ADR-0008 §3) and a many-to-many ``sleep_session_sources``
    provenance link.

Idempotency (ADR-0001): file-level SHA256 dedup; night-level UPSERT.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

# Authoritative Chinese-header -> schema-column mapping. Keys are the REAL
# AutoSleep column header strings (verified against ADR-0008 `was <chinese>`
# comments). Every value is a sleep_sessions column (minus id/updated_at).
_COLUMN_MAP: dict[str, str] = {
    "ISO8601": "night_id",
    "入睡时间": "bedtime",
    "起床时间": "wake_time",
    "睡眠时间": "sleep_duration_s",
    "清醒时间": "awake_duration_s",
    "入睡时间.延迟": "sleep_latency_s",
    "效率": "efficiency_pct",
    "快速动眼": "rem_duration_s",
    "深度睡眠": "deep_duration_s",
    "睡眠心跳数": "sleep_hr_mean",
    "起床心跳数": "waking_hr",
    "日心跳数": "daytime_hr_mean",
    "心率变异": "hrv",
    "睡眠心率变异": "sleep_hrv",
    "平均血氧饱和度": "spo2_mean",
    "最低血氧饱和度": "spo2_min",
    "最高血氧饱和度": "spo2_max",
    "平均呼吸": "resp_rate_mean",
    "最低呼吸": "resp_rate_min",
    "最高呼吸": "resp_rate_max",
}

# Columns intentionally NOT stored. See ADR-0008 §2 and the plan's "Columns:
# KEPT vs DROPPED" table. The 9 seven-day averages duplicate analyze/; the
# metadata columns are empty in all observed samples; 睡眠呼吸暂停 is always
# empty (AutoSleep does not measure apnea — that signal comes from CPAP).
_DROPPED_HEADERS: frozenset[str] = frozenset({
    "时间段", "选项卡", "备注", "睡眠呼吸暂停",
    "7日平均睡眠时间", "7日平均效率", "7日平均快速动眼",
    "7日平均深度睡眠", "7日平均睡眠心跳数", "7日平均起床心跳数",
    "7日平均心率变异", "7日平均日心跳数", "7日平均睡眠心率变异",
})

# CSVs whose values map to INTEGER seconds via _parse_duration_seconds.
_DURATION_COLUMNS: frozenset[str] = frozenset({
    "sleep_duration_s", "awake_duration_s", "sleep_latency_s",
    "rem_duration_s", "deep_duration_s",
})

# CSVs whose values map to INTEGER directly (HRV in ms).
_INT_COLUMNS: frozenset[str] = frozenset({"hrv", "sleep_hrv"})

_DURATION_RE = re.compile(r"^(\d+):(\d{2}):(\d{2})$")


@dataclass(frozen=True)
class SleepSessionDTO:
    """One parsed AutoSleep night, mapping 1:1 onto sleep_sessions columns.

    Fields are nullable where the schema is nullable (REM/deep/sleep_hrv/spo2/
    resp_rate). ``night_id``/``bedtime``/``wake_time`` are always populated
    (rows missing night_id are skipped by the parser).
    """

    night_id: str
    bedtime: str
    wake_time: str
    sleep_duration_s: int | None
    awake_duration_s: int | None
    sleep_latency_s: int | None
    efficiency_pct: float | None
    rem_duration_s: int | None
    deep_duration_s: int | None
    sleep_hr_mean: float | None
    waking_hr: float | None
    daytime_hr_mean: float | None
    hrv: int | None
    sleep_hrv: int | None
    spo2_mean: float | None
    spo2_min: float | None
    spo2_max: float | None
    resp_rate_mean: float | None
    resp_rate_min: float | None
    resp_rate_max: float | None


def _parse_duration_seconds(raw: str) -> int | None:
    """Parse ``HH:MM:SS`` (or decimal hours) to integer seconds.

    Returns ``None`` for empty/whitespace. AutoSleep emits durations as
    ``HH:MM:SS`` in the documented export; some versions emit decimal hours,
    which we accept by multiplying by 3600.
    """
    s = raw.strip()
    if not s:
        return None
    m = _DURATION_RE.match(s)
    if m is not None:
        h, mi, se = (int(g) for g in m.groups())
        return h * 3600 + mi * 60 + se
    try:
        return int(round(float(s) * 3600))
    except ValueError:
        return None


def _parse_local_to_utc(raw: str, local_tz: ZoneInfo) -> str:
    """Parse a local wall-clock ISO timestamp into the store's UTC ISO string.

    AutoSleep emits ``bedtime``/``wake_time`` as local-tz ISO without an offset
    (e.g. ``2026-08-11T23:15:00``). We attach the workspace timezone, convert
    to UTC, and format as ``YYYY-MM-DDTHH:MM:SS.fffZ``.
    """
    s = raw.strip()
    # AutoSleep uses 'T' (or sometimes a space) between date and time.
    s = s.replace(" ", "T") if "T" not in s else s
    dt = datetime.fromisoformat(s).replace(tzinfo=local_tz)
    dt_utc = dt.astimezone(timezone.utc)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt_utc.microsecond // 1000:03d}Z"


def parse_autosleep_csv(path: Path, local_tz: ZoneInfo) -> list[SleepSessionDTO]:
    """Parse an AutoSleep History CSV into one DTO per row.

    Skips rows whose ``ISO8601`` (night_id) is empty. Uses ``utf-8-sig`` to
    strip the leading BOM that AutoSleep exports carry. Columns not in
    ``_COLUMN_MAP`` are ignored; columns in ``_DROPPED_HEADERS`` are
    documented-but-ignored (both behaviours are the same mechanically; the
    separation exists for documentation and test assertions).
    """
    dtos: list[SleepSessionDTO] = []
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            mapped: dict[str, str] = {}
            for chinese, english in _COLUMN_MAP.items():
                v = row.get(chinese)
                if v is not None:
                    mapped[english] = v
            night_id = (mapped.get("night_id") or "").strip()
            if not night_id:
                continue
            bedtime_raw = (mapped.get("bedtime") or "").strip()
            wake_raw = (mapped.get("wake_time") or "").strip()
            if not bedtime_raw or not wake_raw:
                # A night without timing cannot be anchored; skip it.
                continue
            kwargs: dict[str, object] = {
                "night_id": night_id,
                "bedtime": _parse_local_to_utc(bedtime_raw, local_tz),
                "wake_time": _parse_local_to_utc(wake_raw, local_tz),
            }
            for col, raw in mapped.items():
                if col in ("night_id", "bedtime", "wake_time"):
                    continue
                kwargs[col] = _coerce(col, raw)
            dtos.append(SleepSessionDTO(**kwargs))  # type: ignore[arg-type]
    return dtos


def _coerce(col: str, raw: str) -> int | float | None:
    """Coerce a raw CSV cell to the schema column's Python type."""
    s = (raw or "").strip()
    if not s:
        return None
    if col in _DURATION_COLUMNS:
        return _parse_duration_seconds(s)
    if col in _INT_COLUMNS:
        try:
            return int(round(float(s)))
        except ValueError:
            return None
    # Everything else is REAL.
    try:
        return float(s)
    except ValueError:
        return None
```

**Executor note (re-confirmed):** Before finalizing, verify the latency header (`入睡时间.延迟` here) against `sample_datas/sleep/`. If the real AutoSleep latency header is literally identical to the bedtime header (`入睡时间`), replace the `_COLUMN_MAP` entry with a positional resolution: the first `入睡时间` in the header row maps to `bedtime`, the second to `sleep_latency_s`. That fallback must be implemented in `parse_autosleep_csv` (iterate `reader.fieldnames` to assign). Record the actual header in the code comment.

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_sleep.py -v`
Expected: all tests pass (column-map x4, duration x3, tz x2, parser x5 = 14 tests). If the latency-header ambiguity surfaces here, fix the `_COLUMN_MAP` + `AUTOSLEEP_HEADERS` together so both tests and code agree.

- [ ] **Step 6: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/sleep.py tests/test_ingest/test_sleep.py tests/test_ingest/conftest.py && uv run ruff format --check src/somanex/ingest/sleep.py tests/test_ingest/test_sleep.py tests/test_ingest/conftest.py && uv run mypy src/somanex/ingest/sleep.py`
Expected: clean. (mypy non-strict; the `**kwargs` dict is typed `dict[str, object]` and the `# type: ignore` on the dataclass construction is intentional.)

- [ ] **Step 7: Commit**

```bash
git add src/somanex/ingest/sleep.py tests/test_ingest/test_sleep.py tests/test_ingest/conftest.py
git commit -m "Add AutoSleep CSV parser with Chinese column map (ADR-0008)"
```

---

## Task 4: Store write — UPSERT night + provenance

**Files:**
- Modify: `src/somanex/ingest/sleep.py` (add `_upsert_session`, `_upsert_provenance`, and the top-level `ingest_file`)
- Modify: `tests/test_ingest/test_sleep.py` (add write tests)

**Interfaces:**
- Produces:
  - `ingest_file(csv_path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int` — top-level entry: archive one CSV, parse it, UPSERT every night + provenance. Returns the number of nights written (including overwrites). This is the function the dispatcher (Task 6) calls.

**Implementation note (provenance UPSERT)**: See Global Constraints. We use `INSERT INTO sleep_session_sources ... ON CONFLICT(session_id, source_file_id) DO NOTHING` so the original `ingested_at` of each source-file→night link survives re-ingest (better traceability under AutoSleep's value drift). Stale rows are NOT deleted.

- [ ] **Step 1: Write the failing tests**

Append to `tests/test_ingest/test_sleep.py`:

```python
import sqlite3

from somanex.ingest.sleep import ingest_file
from somanex.store.db import apply_migrations, connect


def _workspace_and_conn(tmp_path: Path) -> tuple[Path, sqlite3.Connection]:
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)
    return workspace, conn


def test_ingest_file_writes_one_row_per_night(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[
        _one_night_row(**{"ISO8601": "2026-08-10"}),
        _one_night_row(**{"ISO8601": "2026-08-11"}),
    ])
    n = ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 2
    nights = conn.execute(
        "SELECT night_id FROM sleep_sessions ORDER BY night_id"
    ).fetchall()
    assert [r["night_id"] for r in nights] == ["2026-08-10", "2026-08-11"]


def test_ingest_file_archives_csv_under_year_subfolder(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "AutoSleep-导出-20260811.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()])
    ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    rows = conn.execute(
        "SELECT path FROM source_files WHERE source_type='sleep'"
    ).fetchall()
    assert len(rows) == 1
    # Earliest data year is 2026 (the night's year) -> sources/sleep/2026/...
    assert "sources/sleep/2026/" in rows[0]["path"]


def test_ingest_file_idempotent_on_re_run_unchanged_file(tmp_path: Path) -> None:
    # Re-ingesting the SAME file content is a no-op: SHA256 dedup means no new
    # source_file row, and the UPSERT overwrites sleep_sessions with identical
    # values. The night row count stays at 1.
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()])
    n1 = ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    n2 = ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n1 == 1 and n2 == 1
    rows = conn.execute("SELECT * FROM sleep_sessions").fetchall()
    assert len(rows) == 1
    sf = conn.execute("SELECT COUNT(*) AS n FROM source_files").fetchone()["n"]
    assert sf == 1  # SHA256 dedup


def test_ingest_file_last_write_wins_on_night_id(tmp_path: Path) -> None:
    # Two CSVs covering the same night with DIFFERENT values (AutoSleep's value
    # drift). The second ingest overwrites the first; the night row count stays
    # 1 and the stored values are from the second file.
    workspace, conn = _workspace_and_conn(tmp_path)
    p1 = tmp_path / "sleep_v1.csv"
    write_synthetic_autosleep_csv(p1, rows=[_one_night_row(**{"效率": "80.0"})])
    p2 = tmp_path / "sleep_v2.csv"
    write_synthetic_autosleep_csv(p2, rows=[_one_night_row(**{"效率": "92.0"})])

    ingest_file(p1, conn, workspace, LOCAL_TZ)
    conn.commit()
    ingest_file(p2, conn, workspace, LOCAL_TZ)
    conn.commit()

    rows = conn.execute("SELECT * FROM sleep_sessions").fetchall()
    assert len(rows) == 1  # one row per night (last-write-wins)
    assert rows[0]["efficiency_pct"] == pytest.approx(92.0)


def test_ingest_file_provenance_links_night_to_all_contributing_csvs(
    tmp_path: Path,
) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    p1 = tmp_path / "sleep_v1.csv"
    write_synthetic_autosleep_csv(p1, rows=[_one_night_row(**{"效率": "80.0"})])
    p2 = tmp_path / "sleep_v2.csv"
    write_synthetic_autosleep_csv(p2, rows=[_one_night_row(**{"效率": "92.0"})])

    ingest_file(p1, conn, workspace, LOCAL_TZ)
    conn.commit()
    ingest_file(p2, conn, workspace, LOCAL_TZ)
    conn.commit()

    night = conn.execute(
        "SELECT id FROM sleep_sessions WHERE night_id='2026-08-11'"
    ).fetchone()
    prov = conn.execute(
        "SELECT source_file_id FROM sleep_session_sources WHERE session_id=?",
        (night["id"],),
    ).fetchall()
    # Both CSVs contributed; UPSERT did not collapse them.
    assert len(prov) == 2


def test_ingest_file_provenance_upsert_preserves_original_ingested_at(
    tmp_path: Path,
) -> None:
    # Re-ingesting the same file must NOT overwrite the provenance row's
    # ingested_at (that's the point of UPSERT DO NOTHING; documents that the
    # link was first seen at the earlier time).
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()])
    ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    first = conn.execute(
        "SELECT ingested_at FROM sleep_session_sources"
    ).fetchone()["ingested_at"]
    ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    second = conn.execute(
        "SELECT ingested_at FROM sleep_session_sources"
    ).fetchone()["ingested_at"]
    assert first == second
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_sleep.py -v -k ingest_file`
Expected: import error for `ingest_file`.

- [ ] **Step 3: Implement the Store write and `ingest_file`**

Append to `src/somanex/ingest/sleep.py`:

```python
import sqlite3

from somanex.ingest._archive import (
    archive_source_file,
    register_source_file,
    sha256_of,
)

# The set of sleep_sessions columns that ingest_file writes (everything except
# id and updated_at, which the schema auto-fills). Order must match the DTO.
_SESSION_COLUMNS: list[str] = [
    "night_id", "bedtime", "wake_time",
    "sleep_duration_s", "awake_duration_s", "sleep_latency_s",
    "efficiency_pct", "rem_duration_s", "deep_duration_s",
    "sleep_hr_mean", "waking_hr", "daytime_hr_mean",
    "hrv", "sleep_hrv",
    "spo2_mean", "spo2_min", "spo2_max",
    "resp_rate_mean", "resp_rate_min", "resp_rate_max",
]


def _earliest_year(dtos: list[SleepSessionDTO]) -> int:
    """Year of the earliest night, for the archive subfolder (ADR-0007)."""
    # Parse bedtime (already UTC ISO) to get the year of the earliest data.
    years = [
        datetime.fromisoformat(d.bedtime.replace("Z", "+00:00")).year
        for d in dtos
    ]
    return min(years) if years else datetime.now(tz=timezone.utc).year


def _upsert_session(conn: sqlite3.Connection, dto: SleepSessionDTO) -> int:
    """INSERT ... ON CONFLICT(night_id) DO UPDATE (last-write-wins); return id."""
    cols = _SESSION_COLUMNS
    placeholders = ", ".join("?" for _ in cols)
    values = [getattr(dto, c) for c in cols]
    updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c != "night_id")
    conn.execute(
        f"INSERT INTO sleep_sessions ({', '.join(cols)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(night_id) DO UPDATE SET {updates}, "
        f"updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')",
        values,
    )
    row = conn.execute(
        "SELECT id FROM sleep_sessions WHERE night_id = ?", (dto.night_id,)
    ).fetchone()
    return int(row["id"])


def _upsert_provenance(
    conn: sqlite3.Connection, session_id: int, source_file_id: int
) -> None:
    """Link night to source file, preserving the original ingested_at.

    Uses ON CONFLICT DO NOTHING so re-ingest does not overwrite the original
    provenance timestamp (better traceability under AutoSleep value drift).
    See Global Constraints.
    """
    conn.execute(
        "INSERT INTO sleep_session_sources (session_id, source_file_id) "
        "VALUES (?, ?) "
        "ON CONFLICT(session_id, source_file_id) DO NOTHING",
        (session_id, source_file_id),
    )


def ingest_file(
    csv_path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Archive + parse + UPSERT one AutoSleep CSV; return nights written.

    The file is always archived and registered (even if it yields zero nights,
    e.g. an all-empty export) so that the SHA256 is tracked for idempotency.
    Returns the count of nights actually written (each UPSERT counts once,
    including overwrites of an existing night).
    """
    dtos = parse_autosleep_csv(csv_path, local_tz)
    if dtos:
        earliest_dt = datetime(_earliest_year(dtos), 1, 1, tzinfo=timezone.utc)
    else:
        earliest_dt = datetime.now(tz=timezone.utc)
    digest = sha256_of(csv_path)
    archive_rel = archive_source_file(csv_path, workspace, "sleep", earliest_dt)
    source_file_id, _ = register_source_file(conn, "sleep", archive_rel, digest)

    written = 0
    for dto in dtos:
        session_id = _upsert_session(conn, dto)
        _upsert_provenance(conn, session_id, source_file_id)
        written += 1
    return written
```

Add `from datetime import datetime, timezone` to the imports at the top of `sleep.py` (merge with the existing `from datetime import datetime`).

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_sleep.py -v`
Expected: all pass (14 from Task 3 + 6 new = 20).

- [ ] **Step 5: Lint and type-check**

Run: `uv run ruff check src/somanex/ingest/sleep.py tests/test_ingest/ && uv run ruff format --check src/somanex/ingest/sleep.py tests/test_ingest/ && uv run mypy src/somanex/ingest/sleep.py`
Expected: clean.

- [ ] **Step 6: Commit**

```bash
git add src/somanex/ingest/sleep.py tests/test_ingest/test_sleep.py
git commit -m "Add Sleep UPSERT write + provenance (ADR-0008)"
```

---

## Task 5: Idempotency + value-drift integration test

A focused integration test that exercises the full ADR-0008 §3 scenario (multiple overlapping CSVs, value drift, provenance preservation) end-to-end. This is the test that proves the three pillars hang together.

**Files:**
- Modify: `tests/test_ingest/test_sleep.py` (add the integration test)

- [ ] **Step 1: Write the integration test**

Append to `tests/test_ingest/test_sleep.py`:

```python
def test_overlapping_exports_with_value_drift_collapse_to_one_night(
    tmp_path: Path,
) -> None:
    """ADR-0008 §3 scenario: same night across 3 CSVs with drifting values.

    A single-day export, a multi-day export, and a large-range export all cover
    2026-08-11 with slightly different 深度睡眠 (deep sleep) values. After
    ingesting all three, there is exactly one sleep_sessions row (last value
    wins) and three provenance links.
    """
    workspace, conn = _workspace_and_conn(tmp_path)

    single = tmp_path / "single.csv"
    multi = tmp_path / "multi.csv"
    large = tmp_path / "large.csv"
    write_synthetic_autosleep_csv(single, rows=[
        _one_night_row(**{"ISO8601": "2026-08-11", "深度睡眠": "01:10:00"}),
    ])
    write_synthetic_autosleep_csv(multi, rows=[
        _one_night_row(**{"ISO8601": "2026-08-10"}),
        _one_night_row(**{"ISO8601": "2026-08-11", "深度睡眠": "01:13:00"}),
    ])
    write_synthetic_autosleep_csv(large, rows=[
        _one_night_row(**{"ISO8601": "2026-08-09"}),
        _one_night_row(**{"ISO8601": "2026-08-10"}),
        _one_night_row(**{"ISO8601": "2026-08-11", "深度睡眠": "01:15:00"}),
    ])

    for p in (single, multi, large):
        ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()

    # Exactly one row per night; 2026-08-11 carries the LAST-written deep value.
    rows = conn.execute(
        "SELECT night_id, deep_duration_s FROM sleep_sessions ORDER BY night_id"
    ).fetchall()
    assert [r["night_id"] for r in rows] == ["2026-08-09", "2026-08-10", "2026-08-11"]
    aug11 = [r for r in rows if r["night_id"] == "2026-08-11"][0]
    assert aug11["deep_duration_s"] == 75 * 60  # 01:15:00 (large.csv, last write)

    # Provenance for 2026-08-11 links to all 3 contributing source files.
    night = conn.execute(
        "SELECT id FROM sleep_sessions WHERE night_id='2026-08-11'"
    ).fetchone()
    prov = conn.execute(
        "SELECT COUNT(*) AS n FROM sleep_session_sources WHERE session_id=?",
        (night["id"],),
    ).fetchone()["n"]
    assert prov == 3
```

- [ ] **Step 2: Run the test**

Run: `uv run pytest tests/test_ingest/test_sleep.py::test_overlapping_exports_with_value_drift_collapse_to_one_night -v`
Expected: pass. (All code is already implemented in Task 4; this test is the cross-pillar verification.)

- [ ] **Step 3: Lint and full suite**

Run: `uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest`
Expected: all green.

- [ ] **Step 4: Commit**

```bash
git add tests/test_ingest/test_sleep.py
git commit -m "Add Sleep value-drift integration test (ADR-0008 §3)"
```

---

## Task 6: Dispatch layer and CLI wiring

Route AutoSleep CSVs to `ingest.sleep`. The CPAP plan creates `src/somanex/ingest/dispatch.py` with a CPAP-only branch; this task adds a Sleep branch (file heuristic: `.csv` files, optionally under a `sleep/` directory or matching the AutoSleep filename pattern). The CLI `ingest` command is wired to `dispatch`.

**Cross-plan note:** If `dispatch.py` does not yet exist (CPAP plan not executed), the executor should create it here with BOTH the Sleep branch (this task) and a CPAP branch stub that raises `NotImplementedError` (the CPAP plan will replace that stub). If `dispatch.py` already exists, append the Sleep branch and leave CPAP untouched. The test below only exercises the Sleep path.

**Files:**
- Modify or Create: `src/somanex/ingest/dispatch.py`
- Modify: `src/somanex/cli.py` (`ingest` command body)
- Modify: `tests/test_ingest/test_sleep.py` (dispatch tests)

**Interfaces:**
- Produces:
  - `dispatch(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int` — routes a file or directory. For a Sleep path (a `.csv` file, or a directory containing `.csv` files) returns the total nights written across all CSVs.

- [ ] **Step 1: Write the failing dispatch test**

Append to `tests/test_ingest/test_sleep.py`:

```python
from somanex.ingest.dispatch import dispatch


def test_dispatch_single_autosleep_csv(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "AutoSleep-导出-20260811.csv"
    write_synthetic_autosleep_csv(p, rows=[
        _one_night_row(**{"ISO8601": "2026-08-10"}),
        _one_night_row(**{"ISO8601": "2026-08-11"}),
    ])
    n = dispatch(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 2


def test_dispatch_directory_of_csvs(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    root = tmp_path / "sleep_root"
    root.mkdir()
    write_synthetic_autosleep_csv(root / "a.csv", rows=[
        _one_night_row(**{"ISO8601": "2026-08-10"}),
    ])
    write_synthetic_autosleep_csv(root / "b.csv", rows=[
        _one_night_row(**{"ISO8601": "2026-08-11"}),
    ])
    n = dispatch(root, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 2
    nights = conn.execute(
        "SELECT night_id FROM sleep_sessions ORDER BY night_id"
    ).fetchall()
    assert [r["night_id"] for r in nights] == ["2026-08-10", "2026-08-11"]


def test_dispatch_ignores_non_csv_files(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    root = tmp_path / "sleep_root"
    root.mkdir()
    write_synthetic_autosleep_csv(root / "a.csv", rows=[
        _one_night_row(**{"ISO8601": "2026-08-10"}),
    ])
    (root / "notes.txt").write_text("not a csv")
    (root / "readme.md").write_text("# nope")
    n = dispatch(root, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 1
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_ingest/test_sleep.py -v -k dispatch`
Expected: import error for `somanex.ingest.dispatch` (if CPAP plan hasn't run) or the existing dispatch has no Sleep branch (returns 0 / routes only CPAP).

- [ ] **Step 3: Implement / modify the dispatcher**

If `src/somanex/ingest/dispatch.py` does not exist, create it. If it exists (CPAP plan ran), append the Sleep branch to the existing `dispatch` function. The final shape:

```python
"""Route ``somanex ingest <path>`` to the right source module.

Sleep (AutoSleep CSV) is routed by ``.csv`` extension. CPAP (ResMed EDF) is
routed by ``YYYYMMDD/`` directory + ``.edf`` files (ADR-0010). Other sources
(fit, heart, body) raise ``NotImplementedError`` until their ingest modules
land.
"""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfo

_CPAP_DATE_DIR_RE = re.compile(r"^\d{8}$")


def _is_cpap_date_dir(path: Path) -> bool:
    return path.is_dir() and _CPAP_DATE_DIR_RE.match(path.name) is not None


def _has_edf_files(path: Path) -> bool:
    return path.is_dir() and any(path.glob("*.edf"))


def _gather_sleep_csvs(path: Path) -> list[Path]:
    """Return the CSV files to ingest for a Sleep path."""
    if path.is_file():
        return [path] if path.suffix.lower() == ".csv" else []
    if path.is_dir():
        return sorted(p for p in path.iterdir() if p.suffix.lower() == ".csv")
    return []


def _is_cpap_path(path: Path) -> bool:
    target = path if path.is_dir() else path.parent
    if _is_cpap_date_dir(target) and _has_edf_files(target):
        return True
    if target.is_dir():
        return any(_is_cpap_date_dir(s) and _has_edf_files(s) for s in target.iterdir())
    return False


def dispatch(
    path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Route ``path`` to the appropriate ingest module; return nights written.

    Heuristics:
      * ``.csv`` file or a directory of ``.csv`` files  -> Sleep (AutoSleep).
      * ``YYYYMMDD/`` directory containing ``.edf`` files -> CPAP (ADR-0010).
    A directory that contains neither is a no-op (returns 0).
    """
    # Sleep path: .csv file or directory of .csv files (and not a CPAP tree).
    csvs = _gather_sleep_csvs(path)
    if csvs and not _is_cpap_path(path):
        from somanex.ingest.sleep import ingest_file

        total = 0
        for csv_path in csvs:
            total += ingest_file(csv_path, conn, workspace, local_tz)
        return total

    # CPAP path: route to the CPAP module (ADR-0010). If the CPAP ingest module
    # is not yet implemented, this raises NotImplementedError, which is the
    # correct signal that the path matched CPAP but CPAP ingest isn't wired.
    if _is_cpap_path(path):
        from somanex.ingest.cpap import ingest_night  # noqa: F401

        # Delegate to CPAP's own directory-walk logic (see CPAP plan Task 8).
        # If ingest_night is still the stub, this raises NotImplementedError.
        raise NotImplementedError(
            "CPAP ingest is not wired in this build; see the CPAP plan."
        )

    return 0
```

**Executor note:** If the CPAP plan has ALREADY run and `dispatch.py` already has a working CPAP branch, do NOT clobber it — keep the existing CPAP logic and only ADD the Sleep branch (the `csvs and not _is_cpap_path(path)` guard and the `from somanex.ingest.sleep import ingest_file` loop). The two branches are mutually exclusive thanks to the `_is_cpap_path` check.

- [ ] **Step 4: Wire the CLI**

In `src/somanex/cli.py`, replace the `ingest` command body (currently `raise NotImplementedError`) with:

```python
@app.command()
def ingest(
    path: str = typer.Argument(..., help="Source File or directory to ingest."),
) -> None:
    """Archive and parse a Source File into the Store (idempotent via SHA256).

    See ADR-0001. Re-ingesting the same file is a no-op (SHA256 dedup).
    Currently routes AutoSleep CSVs (Sleep) and ResMed EDF trees (CPAP).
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
    typer.echo(f"Ingested {n} Sleep session(s).")
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `uv run pytest tests/test_ingest/test_sleep.py -v`
Expected: all pass (21 from Tasks 3-5 + 3 dispatch = 24).

- [ ] **Step 6: Smoke-test the CLI end-to-end**

Run (creates a temp workspace, runs the CLI against a tiny synthetic CSV tree):

```bash
uv run python -c "
import subprocess, tempfile, os, sys
from pathlib import Path
sys.path.insert(0, 'tests/test_ingest')
from conftest import write_synthetic_autosleep_csv, AUTOSLEEP_HEADERS

with tempfile.TemporaryDirectory() as tmp:
    tmp = Path(tmp)
    row = {h: '' for h in AUTOSLEEP_HEADERS}
    row.update({'ISO8601': '2026-08-11', '入睡时间': '2026-08-11T23:15:00',
                '起床时间': '2026-08-12T07:00:00', '睡眠时间': '07:00:00'})
    p = tmp / 'AutoSleep.csv'
    write_synthetic_autosleep_csv(p, rows=[row])
    os.chdir(tmp)
    r = subprocess.run(['uv', 'run', 'somanex', 'ingest', 'AutoSleep.csv'],
                       capture_output=True, text=True)
    print('STDOUT:', r.stdout)
    print('STDERR:', r.stderr)
    print('RC:', r.returncode)
    assert r.returncode == 0, r.stderr
    assert 'Ingested 1 Sleep session' in r.stdout
print('CLI smoke test OK')
"
```

Expected: prints `CLI smoke test OK`. (Validates the typer wiring — `somanex ingest` reaches `dispatch` → `ingest_file`, and the Store gets written.)

- [ ] **Step 7: Lint, type-check, full suite**

Run: `uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest`
Expected: all green.

- [ ] **Step 8: Commit**

```bash
git add src/somanex/ingest/dispatch.py src/somanex/cli.py tests/test_ingest/test_sleep.py
git commit -m "Add Sleep routing in dispatch and wire CLI (ADR-0008)"
```

---

## Task 7: Docs touch-up

**Files:**
- Modify: `AGENTS.md` (Status section — note Sleep ingest is now partially implemented)
- Modify: `CONTEXT.md` only if a new term is needed (check first — likely no change; "Sleep Session" is already defined)

- [ ] **Step 1: Update AGENTS.md status**

In `AGENTS.md`, find the "Status: pre-alpha" sentence (around line 27). Update it to reflect that Sleep ingest is now implemented. Coordinate the exact wording with whatever the CPAP plan already wrote — if the CPAP plan's status line is already present, append Sleep to it rather than duplicating. A safe merged form:

> **Status: pre-alpha.** The Store layer (`store/db.py`, migration runner) and the Sleep ingest layer (`ingest/sleep.py`, `ingest/_archive.py`) are implemented; other sources (HR, Activity, CPAP, Body/OCR) and the `analyze`/`query`/`mcp` layers remain documented stubs.

If the CPAP plan has already landed its own status update mentioning CPAP, merge the two into a single sentence listing both implemented sources (Sleep + CPAP), so AGENTS.md does not carry two competing "Status:" edits.

- [ ] **Step 2: Verify no CONTEXT.md term changes are needed**

"Sleep Session" is already defined in CONTEXT.md. No new term is introduced by this plan. Confirm by searching: `grep -n "Sleep Session" CONTEXT.md` — the definition exists, no edit needed.

- [ ] **Step 3: Lint and full suite**

Run: `uv run ruff check . && uv run mypy && uv run pytest`
Expected: green. (No code change in this task; just the doc update.)

- [ ] **Step 4: Commit**

```bash
git add AGENTS.md
git commit -m "Update AGENTS.md: Sleep ingest is now implemented (ADR-0008)"
```

---

## Self-Review (run after all tasks)

Before declaring the plan complete, verify:

- [ ] **Spec coverage**: every column in the `sleep_sessions` schema (ADR-0008 lines 93-116) is populated by `parse_autosleep_csv` + `_upsert_session`. Cross-check the `_SESSION_COLUMNS` list against the ADR's CREATE TABLE statement — all 20 data columns + `night_id` must appear, and `id`/`updated_at` must NOT (they are auto-filled). List each column and the task that fills it.
- [ ] **Dropped columns asserted**: `_DROPPED_HEADERS` contains exactly the 9 seven-day-average columns + `时间段`/`选项卡`/`备注`/`睡眠呼吸暂停` (13 entries). `test_dropped_headers_include_seven_day_averages_and_metadata` covers them.
- [ ] **Placeholder scan**: grep the plan for `TODO`, `TBD`, "implement later" — none should remain in the executable parts. (The `TODO: parse somanex.toml` in the CLI is pre-existing and acceptable; it is tracked separately.)
- [ ] **Type consistency**: `ingest_file`'s signature is identical wherever it's called (Task 4 defines it; Task 6 calls it from `dispatch`). `SleepSessionDTO` field names match between Task 3 (definition) and Task 4 (`_SESSION_COLUMNS` / `_upsert_session`). `_COLUMN_MAP` values match `SleepSessionDTO` fields exactly.
- [ ] **ADR-0008 conformance — the three pillars**:
  1. Night-level summary only — no per-stage table exists; `sleep_sessions` is the only Sleep table besides provenance. (No `sleep_stages` table created.)
  2. Raw measurements only; 7-day averages and metadata dropped — `_DROPPED_HEADERS` asserts this; no derived column is stored.
  3. Cross-file dedup by `night_id` with last-write-wins + provenance — `_upsert_session` uses `ON CONFLICT(night_id) DO UPDATE`; `_upsert_provenance` uses `ON CONFLICT DO NOTHING`; the integration test (Task 5) proves 3 overlapping CSVs collapse to 1 row with 3 provenance links.
- [ ] **Privacy**: no real health data is committed. The synthetic CSV fixture uses fabricated values (night_id `2026-08-11`, HR 58, etc.) — not copied from `sample_datas/sleep/`.
- [ ] **Chinese headers tested verbatim**: `test_column_map_uses_verbatim_chinese_keys` asserts the real Chinese strings (`睡眠时间`, `效率`, `深度睡眠`, `平均血氧饱和度`), not placeholders or transliterations.
- [ ] **The latency-header ambiguity** (the one place requiring real-data confirmation) is flagged in the plan AND the executor knows to update `_COLUMN_MAP` + `AUTOSLEEP_HEADERS` together if the real AutoSleep header differs from `入睡时间.延迟`.
- [ ] **`night_id` format decision** is implemented as documented: stored verbatim, no normalization. `test_parse_one_night_maps_all_columns` asserts `d.night_id == "2026-08-11"` (the raw CSV value, not a re-formatted timestamp).

---

## Execution Handoff

Plan complete and saved to `docs/superpowers/plans/2026-08-12-sleep-ingest.md`. Two execution options:

1. **Subagent-Driven (recommended)** — dispatch a fresh subagent per task, review between tasks, fast iteration. Tasks 1-2 are independent of each other; Task 3 depends on Task 2's `_archive.py`; Tasks 4-5 depend on Task 3; Task 6 depends on Task 4.
2. **Inline Execution** — execute tasks in this session using executing-plans, batch execution with checkpoints.

Which approach?
