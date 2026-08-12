"""Tests for FIT ingest: record parsing, device detection, stream construction (ADR-0009)."""

from __future__ import annotations

from datetime import UTC, datetime

import msgpack

from somanex.ingest._fit_frames import datetime_to_epoch_s
from somanex.ingest.fit import RawRecords, _parse_records, build_streams, detect_device_class
from tests.test_ingest.conftest import make_file_id_msg, make_record_msg


def test_detect_device_class_magene() -> None:
    fid = make_file_id_msg("magene", datetime(2026, 8, 12, tzinfo=UTC))
    assert detect_device_class(fid) == "magene"


def test_detect_device_class_apple_watch_for_strava() -> None:
    fid = make_file_id_msg("strava", datetime(2026, 8, 12, tzinfo=UTC))
    assert detect_device_class(fid) == "apple_watch"


def test_detect_device_class_raises_on_none() -> None:
    import pytest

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
