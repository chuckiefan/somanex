"""Ingest: CPAP Session data from ResMed AirSense 10 exports (ADR-0010).

A CPAP Session is one night's device use: usage minutes, events (AHI, leaks),
and settings (pressure). CPAP analysis also reads Sleep and Heart Rate data as
corroborating signals (ADR-0005).

This module parses the PLD (derived signals) and EVE (apnea annotations) EDF
files for a night, merges multiple record segments into one ``cpap_sessions``
row per natural day, and writes the Store. BRP/SAD/CSL are archived but not
parsed (ADR-0010 Decision §2).

This file currently implements PLD parsing only. Night assembly
(``_assemble_night``) and the Store write are added by later tasks.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import numpy as np
import pyedflib

from somanex.ingest._edf import edf_header_start_datetime

# Maps PLD signal labels (minus the ".2s" suffix) to CpapSegment field names.
# The 9 derived channels (ADR-0010): mask pressure, treatment pressure, EPR
# pressure, leak, respiratory rate, tidal volume, minute ventilation, snore,
# and flow limitation. PLD labels them ``<NAME>.2s`` (0.5 Hz).
_PLD_SIGNAL_FIELDS: dict[str, str] = {
    "MaskPress": "mask_press",
    "Press": "press",
    "EprPress": "epr_press",
    "Leak": "leak",
    "RespRate": "resp_rate",
    "TidVol": "tid_vol",
    "MinVent": "min_vent",
    "Snore": "snore",
    "FlowLim": "flow_lim",
}


@dataclass(frozen=True)
class CpapSegment:
    """One parsed PLD record segment.

    Each signal field is a 1-D ``numpy.ndarray`` of physical values at 0.5 Hz,
    ordered from ``start_utc`` for ``duration_s`` seconds. A night that omits a
    channel carries an empty array for that field.
    """

    start_utc: datetime
    duration_s: int
    mask_press: np.ndarray
    press: np.ndarray
    epr_press: np.ndarray
    leak: np.ndarray
    resp_rate: np.ndarray
    tid_vol: np.ndarray
    min_vent: np.ndarray
    snore: np.ndarray
    flow_lim: np.ndarray


def _parse_pld(path: Path) -> CpapSegment:
    """Read a PLD EDF-C file via pyedflib and return a :class:`CpapSegment`.

    The 9 derived signals are located by their ``<NAME>.2s`` label, read as
    physical values (pyedflib applies the phys/digital scaling), and stored on
    the returned segment. ``start_utc`` comes from the EDF header start
    date/time (device-local wall clock stored as UTC, per Q16) and
    ``duration_s`` is the EDF file duration (``num_records * duration_per_record``).
    """
    reader = pyedflib.EdfReader(str(path))
    try:
        headers = reader.getSignalHeaders()
        field_to_array: dict[str, np.ndarray] = {}
        for i, h in enumerate(headers):
            label = str(h["label"]).split(".")[0]  # "MaskPress.2s" -> "MaskPress"
            field = _PLD_SIGNAL_FIELDS.get(label)
            if field is not None:
                field_to_array[field] = np.asarray(reader.readSignal(i), dtype=np.float64)
        start_utc = edf_header_start_datetime(path)
        duration_s = int(reader.getFileDuration())
    finally:
        reader.close()

    # Fill missing channels with empty arrays (a night may lack some signals).
    defaults: dict[str, np.ndarray] = {f: np.empty(0) for f in _PLD_SIGNAL_FIELDS.values()}
    defaults.update(field_to_array)
    return CpapSegment(
        start_utc=start_utc,
        duration_s=duration_s,
        **defaults,
    )
