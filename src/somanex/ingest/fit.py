"""Ingest: Activity data from ``.fit`` files (bike computer / Strava export).

A ``.fit`` file describes one Activity (ride / run / walk) and produces
multiple Streams (GPS, heart rate, speed, altitude, cadence, temperature,
grade). High-frequency Streams are stored compressed as MessagePack BLOBs
with a parallel Stream Summary for fast queries (ADR-0009 / Q12).

Two device classes are supported (ADR-0009):
  - Apple Watch (via Strava): 9 record fields, no cadence/temperature/grade/calories.
  - Magene C606Pro: 13 record fields (Apple Watch's + cadence/temperature/grade/calories).

Per-record power is absent in both classes (Magene aggregates power at lap level).

GPS samples are preserved verbatim (CONTEXT.md "GPS drift"): no smoothing,
no map-matching in ingest. Drift handling belongs in analyze/query.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

import fitdecode

from somanex.ingest._fit_frames import semicircles_to_deg

DeviceClass = Literal["apple_watch", "magene"]


def detect_device_class(file_id_msg: fitdecode.FitDataMessage | None) -> DeviceClass:
    """Identify the device class from the file_id message's manufacturer.

    Returns ``"magene"`` for Magene C606Pro files, ``"apple_watch"`` otherwise
    (Strava/Apple Watch exports). Raises ``ValueError`` if no file_id message.
    """
    if file_id_msg is None:
        raise ValueError("FIT file has no file_id message; cannot determine device class")
    manufacturer = file_id_msg.get_value("manufacturer")
    # fitdecode may return the manufacturer as a string name or an int code.
    man_str = str(manufacturer).lower()
    if "magene" in man_str:
        return "magene"
    return "apple_watch"


@dataclass
class RawRecords:
    """Parallel per-record value lists extracted from FIT record messages.

    Each list has the same length as ``timestamps``; a missing reading at a
    given timestamp is ``None``. GPS lat/lon are in degrees (converted from
    FIT semicircles). Speed/altitude reflect the ``enhanced_*`` preference.
    """

    timestamps: list[datetime] = field(default_factory=list)
    heart_rate: list[float | None] = field(default_factory=list)
    lat: list[float | None] = field(default_factory=list)
    lon: list[float | None] = field(default_factory=list)
    speed: list[float | None] = field(default_factory=list)
    altitude: list[float | None] = field(default_factory=list)
    cadence: list[float | None] = field(default_factory=list)
    temperature: list[float | None] = field(default_factory=list)
    grade: list[float | None] = field(default_factory=list)


def _prefer_enhanced(msg: fitdecode.FitDataMessage, plain: str, enhanced: str) -> float | None:
    """Return enhanced_<x> if present, else plain <x>, else None (pillar 3)."""
    if msg.has_field(enhanced):
        return float(msg.get_value(enhanced))
    if msg.has_field(plain):
        return float(msg.get_value(plain))
    return None


def _opt_float(msg: fitdecode.FitDataMessage, name: str) -> float | None:
    """Return the field value as float if present, else None."""
    if msg.has_field(name):
        return float(msg.get_value(name))
    return None


def _parse_records(record_msgs: Iterable[fitdecode.FitDataMessage]) -> RawRecords:
    """Extract per-record values into parallel lists.

    Applies pillar 3 (``enhanced_*`` preference) and converts GPS semicircles
    to degrees. GPS samples are preserved verbatim — no smoothing.
    """
    rec = RawRecords()
    for msg in record_msgs:
        if not msg.has_field("timestamp"):
            continue  # a record without a timestamp is unparseable
        rec.timestamps.append(msg.get_value("timestamp"))

        rec.heart_rate.append(_opt_float(msg, "heart_rate"))

        # GPS: both lat and lon must be present to form a sample.
        if msg.has_field("position_lat") and msg.has_field("position_long"):
            rec.lat.append(semicircles_to_deg(int(msg.get_value("position_lat"))))
            rec.lon.append(semicircles_to_deg(int(msg.get_value("position_long"))))
        else:
            rec.lat.append(None)
            rec.lon.append(None)

        rec.speed.append(_prefer_enhanced(msg, "speed", "enhanced_speed"))
        rec.altitude.append(_prefer_enhanced(msg, "altitude", "enhanced_altitude"))
        rec.cadence.append(_opt_float(msg, "cadence"))
        rec.temperature.append(_opt_float(msg, "temperature"))
        rec.grade.append(_opt_float(msg, "grade"))
    return rec
