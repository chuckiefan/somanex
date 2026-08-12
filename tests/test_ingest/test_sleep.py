"""Tests for Sleep Session ingest: column map, parser, tz (ADR-0008)."""

from __future__ import annotations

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
