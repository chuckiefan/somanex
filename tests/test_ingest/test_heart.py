"""Tests for Heart Rate Sample ingest (ADR-0006)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from somanex.ingest.heart import (
    CATEGORY_PRIORITY,
    HeartSample,
    parse_heartwatch_csv,
)
from tests.test_ingest.conftest import make_heartwatch_csv


def _utc(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=UTC)


def test_parse_reads_basic_rows(tmp_path: Path) -> None:
    p = tmp_path / "x.csv"
    # 2026-08-11 22:00:00 +08:00 == 2026-08-11 14:00:00 UTC
    make_heartwatch_csv(p, [("2026-08-11 22:00:00 +08:00", 60, "睡眠")])
    samples = parse_heartwatch_csv(p)
    assert len(samples) == 1
    assert samples[0] == HeartSample(ts_utc=_utc(2026, 8, 11, 14, 0), bpm=60, category="睡眠")


def test_parse_converts_offset_to_utc(tmp_path: Path) -> None:
    p = tmp_path / "x.csv"
    make_heartwatch_csv(
        p,
        [
            ("2026-08-12 06:30:00 +08:00", 72, "静息"),
            ("2026-08-12 07:00:00 +08:00", 110, "锻炼"),
        ],
    )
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
