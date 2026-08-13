"""Tests for Sleep Session ingest: column map, parser, tz, Store write (ADR-0008)."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from somanex.ingest.sleep import (
    _COLUMN_MAP,
    _DROPPED_HEADERS,
    _parse_duration_seconds,
    _parse_local_to_utc,
    ingest_file,
    parse_autosleep_csv,
)
from somanex.store.db import apply_migrations, connect
from tests.test_ingest.conftest import AUTOSLEEP_HEADERS, write_synthetic_autosleep_csv

LOCAL_TZ = ZoneInfo("Asia/Shanghai")  # +08:00


# --- column map ----------------------------------------------------------- #


def test_column_map_covers_all_kept_schema_columns() -> None:
    # Every non-id, non-updated_at sleep_sessions column must be a value in
    # _COLUMN_MAP. This catches a forgotten mapping.
    expected_schema_cols = {
        "night_id",
        "bedtime",
        "wake_time",
        "sleep_duration_s",
        "awake_duration_s",
        "sleep_latency_s",
        "efficiency_pct",
        "rem_duration_s",
        "deep_duration_s",
        "sleep_hr_mean",
        "waking_hr",
        "daytime_hr_mean",
        "hrv",
        "sleep_hrv",
        "spo2_mean",
        "spo2_min",
        "spo2_max",
        "resp_rate_mean",
        "resp_rate_min",
        "resp_rate_max",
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
        "7日平均睡眠时间",
        "7日平均效率",
        "7日平均快速动眼",
        "7日平均深度睡眠",
        "7日平均睡眠心跳数",
        "7日平均起床心跳数",
        "7日平均心率变异",
        "7日平均日心跳数",
        "7日平均睡眠心率变异",
        "时间段",
        "选项卡",
        "备注",
        "睡眠呼吸暂停",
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
    row.update(
        {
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
        }
    )
    row.update(overrides)
    return row


def test_parse_one_night_maps_all_columns(tmp_path: Path) -> None:
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()])
    dtos = parse_autosleep_csv(p, LOCAL_TZ)
    assert len(dtos) == 1
    d = dtos[0]
    assert d.night_id == "2026-08-11"  # verbatim
    assert d.bedtime == "2026-08-11T15:15:00.000Z"  # 23:15 +08:00 -> 15:15Z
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
    write_synthetic_autosleep_csv(
        p,
        rows=[
            _one_night_row(**{"ISO8601": ""}),  # bad row, skipped
            _one_night_row(),  # good row, kept (night_id 2026-08-11)
        ],
    )
    dtos = parse_autosleep_csv(p, LOCAL_TZ)
    # Only the row with a non-empty ISO8601 is returned.
    assert len(dtos) == 1
    assert dtos[0].night_id == "2026-08-11"


def test_parse_nullable_columns_when_sleep_stages_disabled(tmp_path: Path) -> None:
    # An export produced before Sleep Stages was enabled: REM/deep/HRV-sleep/
    # SpO2/respiration all empty -> None in the DTO.
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(
        p,
        rows=[
            _one_night_row(
                **{
                    "快速动眼": "",
                    "深度睡眠": "",
                    "睡眠心率变异": "",
                    "平均血氧饱和度": "",
                    "最低血氧饱和度": "",
                    "最高血氧饱和度": "",
                    "平均呼吸": "",
                    "最低呼吸": "",
                    "最高呼吸": "",
                }
            )
        ],
    )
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
    write_synthetic_autosleep_csv(
        p,
        rows=[
            _one_night_row(**{"ISO8601": "2026-08-10"}),
            _one_night_row(**{"ISO8601": "2026-08-11"}),
            _one_night_row(**{"ISO8601": "2026-08-12"}),
        ],
    )
    dtos = parse_autosleep_csv(p, LOCAL_TZ)
    assert [d.night_id for d in dtos] == ["2026-08-10", "2026-08-11", "2026-08-12"]


# --- Store write path (ingest_file) --------------------------------------- #


def _workspace_and_conn(tmp_path: Path) -> tuple[Path, sqlite3.Connection]:
    """Create a fresh workspace dir + migrated Store connection (caller commits)."""
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)
    return workspace, conn


def test_ingest_file_writes_one_row_per_night(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(
        p,
        rows=[
            _one_night_row(**{"ISO8601": "2026-08-10"}),
            _one_night_row(**{"ISO8601": "2026-08-11"}),
        ],
    )
    n = ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 2
    nights = conn.execute("SELECT night_id FROM sleep_sessions ORDER BY night_id").fetchall()
    assert [r["night_id"] for r in nights] == ["2026-08-10", "2026-08-11"]


def test_ingest_file_archives_csv_under_year_subfolder(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "AutoSleep-导出-20260811.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()])
    ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    rows = conn.execute("SELECT path FROM source_files WHERE source_type='sleep'").fetchall()
    assert len(rows) == 1
    # Earliest data year is 2026 (the night's year) -> sources/sleep/2026/...
    assert "sources/sleep/2026/" in rows[0]["path"]


def test_ingest_file_idempotent_on_re_run_unchanged_file(tmp_path: Path) -> None:
    # Re-ingesting the SAME file content short-circuits at the file level
    # (SHA256 dedup) before parsing — a TRUE no-op. The night row and the
    # single source_file row are unchanged.
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "sleep.csv"
    write_synthetic_autosleep_csv(p, rows=[_one_night_row()])
    n1 = ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    n2 = ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n1 == 1
    assert n2 == 0  # SHA256 dedup short-circuits the re-ingest (no re-parse)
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

    night = conn.execute("SELECT id FROM sleep_sessions WHERE night_id='2026-08-11'").fetchone()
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
    first = conn.execute("SELECT ingested_at FROM sleep_session_sources").fetchone()["ingested_at"]
    ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    second = conn.execute("SELECT ingested_at FROM sleep_session_sources").fetchone()["ingested_at"]
    assert first == second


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
    write_synthetic_autosleep_csv(
        single, rows=[_one_night_row(**{"ISO8601": "2026-08-11", "深度睡眠": "01:10:00"})]
    )
    write_synthetic_autosleep_csv(
        multi,
        rows=[
            _one_night_row(**{"ISO8601": "2026-08-10"}),
            _one_night_row(**{"ISO8601": "2026-08-11", "深度睡眠": "01:13:00"}),
        ],
    )
    write_synthetic_autosleep_csv(
        large,
        rows=[
            _one_night_row(**{"ISO8601": "2026-08-09"}),
            _one_night_row(**{"ISO8601": "2026-08-10"}),
            _one_night_row(**{"ISO8601": "2026-08-11", "深度睡眠": "01:15:00"}),
        ],
    )

    for p in (single, multi, large):
        ingest_file(p, conn, workspace, LOCAL_TZ)
    conn.commit()

    # Exactly one row per night; 2026-08-11 carries the LAST-written deep value.
    rows = conn.execute(
        "SELECT night_id, deep_duration_s FROM sleep_sessions ORDER BY night_id"
    ).fetchall()
    assert [r["night_id"] for r in rows] == ["2026-08-09", "2026-08-10", "2026-08-11"]
    aug11 = next(r for r in rows if r["night_id"] == "2026-08-11")
    assert aug11["deep_duration_s"] == 75 * 60  # 01:15:00 (large.csv, last write)

    # Provenance for 2026-08-11 links to all 3 contributing source files.
    night = conn.execute("SELECT id FROM sleep_sessions WHERE night_id='2026-08-11'").fetchone()
    prov = conn.execute(
        "SELECT COUNT(*) AS n FROM sleep_session_sources WHERE session_id=?",
        (night["id"],),
    ).fetchone()["n"]
    assert prov == 3


# --- dispatch: routing AutoSleep CSVs (Task 6) ---------------------------- #

from somanex.ingest.dispatch import dispatch  # noqa: E402


def test_dispatch_single_autosleep_csv(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    p = tmp_path / "AutoSleep-导出-20260811.csv"
    write_synthetic_autosleep_csv(
        p,
        rows=[
            _one_night_row(**{"ISO8601": "2026-08-10"}),
            _one_night_row(**{"ISO8601": "2026-08-11"}),
        ],
    )
    n = dispatch(p, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 2


def test_dispatch_directory_of_csvs(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    root = tmp_path / "sleep_root"
    root.mkdir()
    write_synthetic_autosleep_csv(
        root / "a.csv", rows=[_one_night_row(**{"ISO8601": "2026-08-10"})]
    )
    write_synthetic_autosleep_csv(
        root / "b.csv", rows=[_one_night_row(**{"ISO8601": "2026-08-11"})]
    )
    n = dispatch(root, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 2
    nights = conn.execute("SELECT night_id FROM sleep_sessions ORDER BY night_id").fetchall()
    assert [r["night_id"] for r in nights] == ["2026-08-10", "2026-08-11"]


def test_dispatch_ignores_non_csv_files(tmp_path: Path) -> None:
    workspace, conn = _workspace_and_conn(tmp_path)
    root = tmp_path / "sleep_root"
    root.mkdir()
    write_synthetic_autosleep_csv(
        root / "a.csv", rows=[_one_night_row(**{"ISO8601": "2026-08-10"})]
    )
    (root / "notes.txt").write_text("not a csv")
    (root / "readme.md").write_text("# nope")
    n = dispatch(root, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 1


def test_dispatch_skips_corrupt_sleep_csv_and_continues(tmp_path: Path) -> None:
    # A corrupt AutoSleep CSV (a non-empty but unparseable bedtime) makes
    # _parse_local_to_utc raise; the walker must skip it and still ingest the
    # good CSV rather than aborting the whole directory.
    workspace, conn = _workspace_and_conn(tmp_path)
    root = tmp_path / "sleep_root"
    root.mkdir()
    write_synthetic_autosleep_csv(
        root / "bad.csv", rows=[_one_night_row(**{"入睡时间": "not-a-date"})]
    )
    write_synthetic_autosleep_csv(
        root / "good.csv", rows=[_one_night_row(**{"ISO8601": "2026-08-12"})]
    )
    n = dispatch(root, conn, workspace, LOCAL_TZ)
    conn.commit()
    assert n == 1  # good CSV ingested; corrupt one skipped
