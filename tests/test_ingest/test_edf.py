"""Tests for EDF format primitives (ADR-0010)."""

from __future__ import annotations

from pathlib import Path

from somanex.ingest._edf import (
    CpapEvent,
    edf_header_start_datetime,
    parse_edf_plus_annotations,
    resmed_code,
)
from tests.test_ingest.conftest import write_synthetic_eve_edf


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
