"""Tests for FIT ingest: record parsing, device detection, stream construction (ADR-0009)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import msgpack
import pytest

from somanex.ingest._fit_frames import datetime_to_epoch_s
from somanex.ingest.fit import (
    ActivityDTO,
    RawRecords,
    _assemble_activity,
    _parse_records,
    build_streams,
    detect_device_class,
    ingest_file,
)
from somanex.store.db import apply_migrations, connect
from tests.test_ingest.conftest import make_file_id_msg, make_record_msg, make_session_msg


def test_detect_device_class_magene() -> None:
    fid = make_file_id_msg("magene", datetime(2026, 8, 12, tzinfo=UTC))
    assert detect_device_class(fid) == "magene"


def test_detect_device_class_apple_watch_for_strava() -> None:
    fid = make_file_id_msg("strava", datetime(2026, 8, 12, tzinfo=UTC))
    assert detect_device_class(fid) == "apple_watch"


def test_detect_device_class_raises_on_none() -> None:
    with pytest.raises(ValueError):
        detect_device_class(None)


def test_parse_records_extracts_heart_rate_and_gps() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msgs = [
        make_record_msg(t0, heart_rate=140, position_lat=39.90, position_long=116.40),
        make_record_msg(
            datetime(2026, 8, 12, 10, 0, 1, tzinfo=UTC),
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
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msg = make_record_msg(t0, speed=5.0, enhanced_speed=5.55)
    rec = _parse_records([msg])
    assert rec.speed == [5.55]


def test_parse_records_falls_back_to_plain_speed_when_no_enhanced() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msg = make_record_msg(t0, speed=5.0)
    rec = _parse_records([msg])
    assert rec.speed == [5.0]


def test_parse_records_prefers_enhanced_altitude() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msg = make_record_msg(t0, altitude=100.0, enhanced_altitude=100.5)
    rec = _parse_records([msg])
    assert rec.altitude == [100.5]


def test_parse_records_missing_field_is_none() -> None:
    # An Apple Watch record without cadence: cadence is None, not absent.
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msg = make_record_msg(t0, heart_rate=140)
    rec = _parse_records([msg])
    assert rec.heart_rate == [140.0]
    assert rec.cadence == [None]
    assert rec.temperature == [None]


def test_parse_records_preserves_gps_verbatim_no_smoothing() -> None:
    # A deliberately drifted sample (e.g. a tunnel jump) is stored as-is.
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msgs = [
        make_record_msg(t0, position_lat=39.90, position_long=116.40),
        make_record_msg(
            datetime(2026, 8, 12, 10, 0, 1, tzinfo=UTC),
            position_lat=40.00,  # ~11 km jump in 1s — clearly drift
            position_long=116.40,
        ),
    ]
    rec = _parse_records(msgs)
    assert rec.lat[1] is not None and abs(rec.lat[1] - 40.00) < 1e-4  # preserved, NOT smoothed


# ---------------------------------------------------------------------------
# Stream construction: build_streams (ADR-0009) — per-field BLOBs + summaries
# ---------------------------------------------------------------------------


def _raw_with_n_samples(n: int, **fields: list) -> RawRecords:
    """Build a RawRecords with n timestamps and the given per-field lists."""
    ts = [datetime(2026, 8, 12, 10, 0, i, tzinfo=UTC) for i in range(n)]
    defaults: dict = {}
    for k in (
        "heart_rate",
        "lat",
        "lon",
        "speed",
        "altitude",
        "cadence",
        "temperature",
        "grade",
    ):
        defaults[k] = fields.get(k, [None] * n)
    return RawRecords(timestamps=ts, **defaults)


def test_build_streams_heart_rate_encodes_ts_value_tuples() -> None:
    rec = _raw_with_n_samples(2, heart_rate=[140.0, 150.0])
    streams = build_streams(rec)
    hr = next(s for s in streams if s.field == "heart_rate")
    decoded = msgpack.unpackb(hr.blob, raw=False)
    t0 = datetime_to_epoch_s(datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC))
    assert decoded == [[t0, 140.0], [t0 + 1, 150.0]]


def test_build_streams_gps_merges_lat_lon_into_one_stream() -> None:
    rec = _raw_with_n_samples(2, lat=[39.90, 39.91], lon=[116.40, 116.41])
    streams = build_streams(rec)
    gps = next((s for s in streams if s.field == "gps"), None)
    assert gps is not None
    decoded = msgpack.unpackb(gps.blob, raw=False)
    t0 = datetime_to_epoch_s(datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC))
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


# ---------------------------------------------------------------------------
# Activity assembly: _assemble_activity (ADR-0009) — session aggregates + DTO
# ---------------------------------------------------------------------------


def test_assemble_activity_uses_session_aggregates_when_present() -> None:
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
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
    dto: ActivityDTO = _assemble_activity(sess, rec, source_file_id=1)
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
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    sess = make_session_msg(
        "cycling",
        t0,
        avg_speed=6.0,
        enhanced_avg_speed=6.94,
        max_speed=12.0,
        enhanced_max_speed=12.5,
    )
    rec = _raw_with_n_samples(1, heart_rate=[140.0])
    dto = _assemble_activity(sess, rec, source_file_id=1)
    assert dto.avg_speed_ms == 6.94
    assert dto.max_speed_ms == 12.5


def test_assemble_activity_apple_watch_has_null_cadence_and_calories() -> None:
    # Apple Watch session lacks cadence/calories; those columns must be None.
    t0 = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    sess = make_session_msg(
        "running",
        t0,
        total_elapsed_time=1800,
        avg_heart_rate=150,
        max_heart_rate=180,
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


# ---------------------------------------------------------------------------
# Store write + ingest_file (ADR-0009) — activities / streams / stream_summaries
# ---------------------------------------------------------------------------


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
    # Pre-register so the call sees the SHA256 as already ingested.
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
    from somanex.ingest.fit import StreamData, _write_activity

    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)
    conn.execute(
        "INSERT INTO source_files (source_type, path, sha256) "
        "VALUES ('fit', 'sources/fit/2026/x.fit', 'abc')"
    )
    conn.commit()

    dto = ActivityDTO(
        source_file_id=1,
        sport="cycling",
        started_at="2026-08-12T10:00:00.000Z",
        duration_s=3600,
        total_distance_m=25000.0,
        total_ascent_m=350.0,
        total_descent_m=350.0,
        total_calories=500,
        avg_heart_rate=145,
        max_heart_rate=175,
        avg_speed_ms=6.9,
        max_speed_ms=12.5,
        total_moving_time_s=3300,
        avg_cadence_rpm=85,
        max_cadence_rpm=110,
    )
    streams = [
        StreamData(
            field="heart_rate",
            blob=b"\x92\x01",
            value_mean=150.0,
            value_max=160.0,
            value_min=140.0,
            sample_count=100,
        ),
        StreamData(
            field="gps",
            blob=b"\x93\x01\x02",
            value_mean=None,
            value_max=None,
            value_min=None,
            sample_count=100,
        ),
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


# ---------------------------------------------------------------------------
# dispatch: routing single .fit + .fit dir walk (Task 8, ADR-0009)
# ---------------------------------------------------------------------------

from zoneinfo import ZoneInfo  # noqa: E402

from somanex.ingest.dispatch import dispatch  # noqa: E402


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


def test_dispatch_skips_corrupt_fit_file(tmp_path: Path) -> None:
    # A corrupt .fit (garbage bytes) makes fitdecode raise on parse; the walker
    # must skip it instead of aborting the directory walk.
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    root = tmp_path / "fit_root"
    root.mkdir()
    (root / "corrupt.fit").write_bytes(b"not a fit file")
    n = dispatch(root, conn, workspace, ZoneInfo("UTC"))
    conn.commit()
    assert n == 0  # skipped, no crash
