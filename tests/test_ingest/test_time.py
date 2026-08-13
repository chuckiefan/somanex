"""Tests for the shared ingest time-formatting helper (``ingest/_time.py``)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from somanex.ingest._time import fmt_utc


def test_fmt_utc_formats_iso8601_with_millis() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC)
    assert fmt_utc(dt) == "2026-08-12T10:00:00.000Z"


def test_fmt_utc_includes_milliseconds() -> None:
    dt = datetime(2026, 8, 12, 10, 0, 0, 123456, tzinfo=UTC)
    assert fmt_utc(dt) == "2026-08-12T10:00:00.123Z"


def test_fmt_utc_normalizes_non_utc_offset_to_utc() -> None:
    # An +08:00 wall-clock must be converted to UTC, not echoed with a Z suffix.
    dt = datetime(2026, 8, 12, 18, 0, 0, tzinfo=timezone(timedelta(hours=8)))
    assert fmt_utc(dt) == "2026-08-12T10:00:00.000Z"


def test_fmt_utc_rejects_naive_datetime() -> None:
    # A naive datetime must not be stamped with a misleading ``Z``.
    dt = datetime(2026, 8, 12, 10, 0, 0)
    with pytest.raises(ValueError):
        fmt_utc(dt)
