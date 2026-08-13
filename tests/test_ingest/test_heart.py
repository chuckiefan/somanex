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


# --- ingest_file: cross-file dedup + Store write + provenance (Task 6) ----- #

from zoneinfo import ZoneInfo  # noqa: E402

from somanex.ingest.heart import ingest_file  # noqa: E402
from somanex.store.db import apply_migrations, connect  # noqa: E402


def _workspace(tmp_path: Path):
    ws = tmp_path / "ws"
    (ws / "sources").mkdir(parents=True)
    conn = connect(ws)
    apply_migrations(conn)
    return ws, conn


def test_ingest_file_writes_one_session_row(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    p = tmp_path / "x.csv"
    make_heartwatch_csv(
        p,
        [
            ("2026-08-11 22:00:00 +08:00", 60, "睡眠"),
            ("2026-08-11 22:05:00 +08:00", 62, "睡眠"),
            ("2026-08-11 22:10:00 +08:00", 58, "睡眠"),
        ],
    )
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
    rows = conn.execute("SELECT source_type, path FROM source_files").fetchall()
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
    decoded = msgpack.unpackb(rows[0]["blob"], raw=False)
    # The single deduped sample overwrote bpm 60 -> 75.
    assert decoded == [["2026-08-11T14:00:00.000Z", 75, "睡眠"]]
    assert rows[0]["bpm_mean"] == 75


def test_ingest_file_provenance_records_per_file_contribution(tmp_path: Path) -> None:
    ws, conn = _workspace(tmp_path)
    # File A: two samples 10 min apart (one session).
    pa = tmp_path / "a.csv"
    make_heartwatch_csv(
        pa,
        [
            ("2026-08-11 22:00:00 +08:00", 60, "睡眠"),
            ("2026-08-11 22:10:00 +08:00", 62, "睡眠"),
        ],
    )
    ingest_file(pa, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    # File B: one new sample within the same session window.
    pb = tmp_path / "b.csv"
    make_heartwatch_csv(
        pb,
        [
            ("2026-08-11 22:05:00 +08:00", 64, "睡眠"),
        ],
    )
    ingest_file(pb, conn, ws, ZoneInfo("UTC"))
    conn.commit()

    session_id = conn.execute("SELECT id FROM heart_rate_sessions").fetchone()["id"]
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


# --- dispatch: routing single CSV + heart dir walk (Task 7) ----------------- #

from somanex.ingest.dispatch import dispatch  # noqa: E402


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


def test_dispatch_skips_corrupt_heart_csv_and_continues(tmp_path: Path) -> None:
    # A corrupt HeartWatch CSV (missing the required 心率 header) makes
    # parse_heartwatch_csv raise; the walker must skip it and still ingest the
    # good CSV rather than aborting the whole directory.
    ws, conn = _workspace(tmp_path)
    heart_dir = tmp_path / "heart"
    heart_dir.mkdir()
    (heart_dir / "bad.csv").write_text("garbage,header\n1,2\n", encoding="utf-8")
    make_heartwatch_csv(
        heart_dir / "good.csv",
        [("2026-08-11 22:00:00 +08:00", 60, "睡眠")],
    )
    n = dispatch(heart_dir, conn, ws, ZoneInfo("UTC"))
    conn.commit()
    assert n == 1  # good CSV ingested; corrupt one skipped
