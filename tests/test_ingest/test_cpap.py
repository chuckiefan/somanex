"""Tests for CPAP ingest: PLD parsing (ADR-0010).

Night assembly and the Store write are covered by later tasks; this module
exercises ``_parse_pld`` against a synthetic EDF+C PLD file produced by
``write_synthetic_pld_edf``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from somanex.ingest.cpap import CpapSegment, _parse_pld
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
