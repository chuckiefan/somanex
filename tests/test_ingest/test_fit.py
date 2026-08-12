"""Tests for FIT ingest: record parsing, device detection, stream construction (ADR-0009)."""

from __future__ import annotations

from datetime import UTC, datetime

from somanex.ingest.fit import _parse_records, detect_device_class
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
