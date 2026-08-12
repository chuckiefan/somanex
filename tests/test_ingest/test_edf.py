"""Tests for EDF format primitives (ADR-0010)."""

from __future__ import annotations

from somanex.ingest._edf import resmed_code


def test_resmed_code_extracts_known_codes() -> None:
    assert resmed_code("20260811_120005_SAD.edf") == "SAD"
    assert resmed_code("20260811_222605_BRP.edf") == "BRP"
    assert resmed_code("20260812_015721_PLD.edf") == "PLD"
    assert resmed_code("20260811_120003_EVE.edf") == "EVE"
    assert resmed_code("20260811_120003_CSL.edf") == "CSL"


def test_resmed_code_returns_none_for_unknown() -> None:
    assert resmed_code("random.edf") is None
    assert resmed_code("20260811_120005_XXX.edf") is None
    assert resmed_code("not-an-edf.txt") is None


def test_resmed_code_ignores_crc_sidecar() -> None:
    # .crc files share the naming pattern but are not EDF payloads.
    assert resmed_code("20260811_120005_SAD.crc") is None
