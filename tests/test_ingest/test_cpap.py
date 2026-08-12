"""Tests for CPAP ingest: PLD parsing + night assembly (ADR-0010).

The PLD tests exercise ``_parse_pld`` against a synthetic EDF+C file produced
by ``write_synthetic_pld_edf``. The assembly tests drive ``_assemble_night``
directly with hand-built :class:`CpapSegment` instances (via ``_seg_with``)
so the AHI/pressure/leak/snore math is checked independently of EDF parsing.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pytest

from somanex.ingest._edf import CpapEvent
from somanex.ingest.cpap import (
    SNORE_THRESHOLD,
    CpapSegment,
    _assemble_night,
    _parse_pld,
)
from tests.test_ingest.conftest import write_synthetic_pld_edf


def test_parse_pld_returns_segment_with_all_signals(tmp_path: Path) -> None:
    p = tmp_path / "20260811_222605_PLD.edf"
    write_synthetic_pld_edf(p, duration_s=600)
    seg = _parse_pld(p)
    assert isinstance(seg, CpapSegment)
    assert seg.duration_s == 600
    assert seg.start_utc == datetime(2026, 8, 11, 22, 26, 5, tzinfo=UTC)
    # All 9 signal arrays present, non-empty, correct length (600s @ 0.5 Hz = 300).
    for field in (
        "mask_press",
        "press",
        "epr_press",
        "leak",
        "resp_rate",
        "tid_vol",
        "min_vent",
        "snore",
        "flow_lim",
    ):
        arr = getattr(seg, field)
        assert isinstance(arr, np.ndarray)
        assert arr.size == 300


def test_parse_pld_signal_values_round_trip(tmp_path: Path) -> None:
    p = tmp_path / "20260811_222605_PLD.edf"
    # Provide known values; leak should be all 0.04, mask_press all 5.0.
    n = 50  # 100s @ 0.5 Hz
    write_synthetic_pld_edf(
        p,
        duration_s=100,
        signals={
            "MaskPress": np.full(n, 5.0),
            "Press": np.full(n, 7.0),
            "EprPress": np.full(n, 4.0),
            "Leak": np.full(n, 0.04),
            "RespRate": np.full(n, 16.0),
            "TidVol": np.full(n, 0.4),
            "MinVent": np.full(n, 6.0),
            "Snore": np.full(n, 0.05),
            "FlowLim": np.zeros(n),
        },
    )
    seg = _parse_pld(p)
    assert np.allclose(seg.mask_press, 5.0, atol=0.1)
    assert np.allclose(seg.leak, 0.04, atol=0.01)
    assert np.allclose(seg.resp_rate, 16.0, atol=0.5)


# ---------------------------------------------------------------------------
# Night assembly (_assemble_night)
#
# These tests build CpapSegment instances directly with synthetic signal arrays
# via ``_seg_with`` so the assembly math is verified without going through EDF.
# ---------------------------------------------------------------------------


def _seg_with(start_utc: datetime, duration_s: int, **signals: np.ndarray) -> CpapSegment:
    """Build a CpapSegment with the given signal arrays (others left empty)."""
    empty = np.empty(0)
    defaults: dict[str, np.ndarray] = dict(
        mask_press=empty,
        press=empty,
        epr_press=empty,
        leak=empty,
        resp_rate=empty,
        tid_vol=empty,
        min_vent=empty,
        snore=empty,
        flow_lim=empty,
    )
    defaults.update(signals)
    return CpapSegment(start_utc=start_utc, duration_s=duration_s, **defaults)


def test_assemble_night_computes_ahi_from_events_and_usage() -> None:
    # 6 hours of usage (360 min), 30 events => AHI = 30 / 6 = 5.0
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=UTC),
        duration_s=360 * 60,
        mask_press=np.full(100, 8.0),
        leak=np.full(100, 0.02),
    )
    events = [
        CpapEvent(onset_s=i * 600, duration_s=10, text="Obstructive Apnea") for i in range(20)
    ] + [CpapEvent(onset_s=i * 700, duration_s=10, text="Hypopnea") for i in range(10)]
    dto = _assemble_night([seg], events, ZoneInfo("America/Los_Angeles"))
    assert dto.usage_minutes == 360
    assert dto.obstructive_count == 20
    assert dto.hypopnea_count == 10
    assert dto.central_count == 0
    assert dto.total_event_count == 30
    assert dto.ahi == pytest.approx(5.0, abs=0.01)


def test_assemble_night_merges_multiple_segments() -> None:
    # Two segments: 2h + 4h = 6h total usage.
    s1 = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=UTC),
        duration_s=2 * 3600,
        mask_press=np.array([5.0, 6.0, 7.0]),
        leak=np.array([0.0, 0.01, 0.02]),
    )
    s2 = _seg_with(
        datetime(2026, 8, 12, 1, 0, tzinfo=UTC),
        duration_s=4 * 3600,
        mask_press=np.array([8.0, 9.0]),
        leak=np.array([0.03, 0.04]),
    )
    dto = _assemble_night([s1, s2], [], ZoneInfo("America/Los_Angeles"))
    assert dto.usage_minutes == 360
    # started_at = earliest segment start, ended_at = latest start + duration.
    assert dto.started_at == "2026-08-11T22:00:00.000Z"
    assert dto.ended_at == "2026-08-12T05:00:00.000Z"
    # session_date = local date of the earliest segment's start.
    # 2026-08-11 22:00 UTC = 2026-08-11 15:00 PDT (-7h).
    assert dto.session_date == "2026-08-11"


def test_assemble_night_session_date_across_midnight_utc() -> None:
    # Segment starts 2026-08-11 23:30 UTC. In Asia/Shanghai (+8) that's
    # 2026-08-12 07:30 local, so session_date should be 2026-08-12.
    seg = _seg_with(
        datetime(2026, 8, 11, 23, 30, tzinfo=UTC),
        duration_s=3600,
        mask_press=np.array([5.0]),
        leak=np.array([0.0]),
    )
    dto = _assemble_night([seg], [], ZoneInfo("Asia/Shanghai"))
    assert dto.session_date == "2026-08-12"


def test_assemble_night_pressure_stats() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=UTC),
        duration_s=3600,
        mask_press=np.array([5.0, 5.0, 5.0, 8.0, 12.0]),  # mode 5.0
        leak=np.zeros(5),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    assert dto.pressure_set == pytest.approx(5.0)
    assert dto.pressure_p95 is not None and dto.pressure_p95 >= 8.0
    assert dto.pressure_max == 12.0


def test_assemble_night_leak_stats() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=UTC),
        duration_s=3600,
        mask_press=np.array([5.0]),
        leak=np.array([0.0, 0.01, 0.02, 0.1, 0.2]),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    assert dto.leak_max == 0.2
    assert dto.leak_median == pytest.approx(0.02)


def test_assemble_night_snore_count_uses_threshold() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=UTC),
        duration_s=3600,
        mask_press=np.array([5.0]),
        leak=np.zeros(1),
        snore=np.array([0.0, 0.05, 0.1, 0.15, 0.2, 0.3]),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    # SNORE_THRESHOLD is 0.1; values > 0.1 are 0.15, 0.2, 0.3 => 3 samples.
    # ("> 0.1" strictly, so 0.1 itself does not count.)
    assert SNORE_THRESHOLD == 0.1
    assert dto.snore_count == 3


def test_assemble_night_no_events_yields_null_ahi() -> None:
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=UTC),
        duration_s=3600,
        mask_press=np.array([5.0]),
        leak=np.zeros(1),
    )
    dto = _assemble_night([seg], [], ZoneInfo("UTC"))
    assert dto.total_event_count == 0
    assert dto.ahi is None  # no events => AHI undefined


def test_assemble_night_no_usage_yields_null_ahi() -> None:
    # Zero-duration segment (degenerate); events present but no usage.
    seg = _seg_with(
        datetime(2026, 8, 11, 22, 0, tzinfo=UTC),
        duration_s=0,
        mask_press=np.array([5.0]),
        leak=np.zeros(1),
    )
    events = [CpapEvent(onset_s=0, duration_s=10, text="Hypopnea")]
    dto = _assemble_night([seg], events, ZoneInfo("UTC"))
    assert dto.ahi is None
