"""Tests for Heart Rate Sample ingest (ADR-0006)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from somanex.ingest.heart import (
    CATEGORY_PRIORITY,
    SESSION_GAP_THRESHOLD_S,
    HeartSample,
    HeartSession,
    parse_heartwatch_csv,
    segment_into_sessions,
)
from tests.test_ingest.conftest import make_heartwatch_csv


def _utc(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=UTC)


def _sample_at(y, mo, d, h, mi, bpm=60, category="静息"):
    return HeartSample(ts_utc=_utc(y, mo, d, h, mi), bpm=bpm, category=category)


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
        _sample_at(2026, 8, 12, 0, 0),  # 10 min
        _sample_at(2026, 8, 12, 0, 10),  # 10 min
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


import msgpack  # noqa: E402 (placed late to keep the blob tests grouped)
import pytest  # noqa: E402 (placed late to keep the blob tests grouped)

from somanex.ingest.heart import encode_session_blob  # noqa: E402


def _session(samples):
    """Wrap samples into a HeartSession spanning their min/max timestamps."""
    ordered = sorted(samples, key=lambda s: s.ts_utc)
    return HeartSession(
        started_at=ordered[0].ts_utc,
        ended_at=ordered[-1].ts_utc,
        samples=ordered,
    )


def test_encode_blob_round_trips_samples() -> None:
    session = _session(
        [
            _sample_at(2026, 8, 11, 22, 0, bpm=60, category="睡眠"),
            _sample_at(2026, 8, 11, 22, 5, bpm=62, category="静息"),
        ]
    )
    out = encode_session_blob(session)
    decoded = msgpack.unpackb(out.blob, raw=False)
    # msgpack.unpackb returns lists, not tuples; compare element-wise.
    assert decoded == [
        ["2026-08-11T22:00:00.000Z", 60, "睡眠"],
        ["2026-08-11T22:05:00.000Z", 62, "静息"],
    ]


def test_encode_blob_summary_stats() -> None:
    session = _session(
        [
            _sample_at(2026, 8, 11, 22, 0, bpm=60),
            _sample_at(2026, 8, 11, 22, 5, bpm=80),
            _sample_at(2026, 8, 11, 22, 10, bpm=100),
        ]
    )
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
