"""Tests for FIT frame primitives: unit conversions and message builders."""

from __future__ import annotations

from datetime import UTC, datetime

from somanex.ingest._fit_frames import (
    SEMICIRCLES_TO_DEG,
    datetime_to_epoch_s,
    fmt_utc,
    semicircles_to_deg,
)
from tests.test_ingest.conftest import make_record_msg, make_session_msg


def test_semicircles_constant_is_canonical() -> None:
    # 180 / 2^31, the FIT SDK standard conversion.
    assert abs(SEMICIRCLES_TO_DEG - (180.0 / 2**31)) < 1e-18


def test_semicircles_to_deg_round_trips_equator() -> None:
    # 0 semicircles = 0 degrees (equator/prime meridian).
    assert semicircles_to_deg(0) == 0.0


def test_semicircles_to_deg_round_trips_a_known_latitude() -> None:
    # Beijing ~39.9 deg N. semicircles = 39.9 * 2^31 / 180.
    target_lat = 39.9042
    semi = int(target_lat * (2**31) / 180.0)
    assert abs(semicircles_to_deg(semi) - target_lat) < 1e-4


def test_datetime_to_epoch_s_utc() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    # 2026-08-12T10:00:00Z == 1786528800 Unix seconds. (The task brief's stated
    # 1778532000 was incorrect; it corresponds to 2026-05-11T20:40:00Z. The
    # implementation uses standard int(dt.timestamp()).)
    assert datetime_to_epoch_s(dt) == 1786528800


def test_fmt_utc_formats_iso8601_with_millis() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    assert fmt_utc(dt) == "2026-08-12T10:00:00.000Z"


def test_fmt_utc_includes_milliseconds() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, 123456, tzinfo=UTC)
    assert fmt_utc(dt) == "2026-08-12T10:00:00.123Z"


def test_make_record_msg_round_trips_fields() -> None:
    ts = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msg = make_record_msg(
        ts,
        heart_rate=150,
        position_lat=39.9042,
        position_long=116.4074,
        enhanced_speed=5.5,
    )
    assert msg.has_field("heart_rate") and msg.get_value("heart_rate") == 150
    assert msg.has_field("enhanced_speed") and msg.get_value("enhanced_speed") == 5.5
    # Position fields are stored as semicircles internally; get_value returns
    # the raw semicircle int. Convert back to degrees to verify the builder.
    assert abs(semicircles_to_deg(msg.get_value("position_lat")) - 39.9042) < 1e-4


def test_make_session_msg_round_trips_aggregates() -> None:
    ts = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    msg = make_session_msg("cycling", ts, total_ascent=350, avg_heart_rate=145, total_calories=500)
    assert msg.get_value("sport") == "cycling"
    assert msg.get_value("total_ascent") == 350
    assert msg.get_value("avg_heart_rate") == 145
