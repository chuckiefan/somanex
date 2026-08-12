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
import msgpack

from somanex.ingest._fit_frames import datetime_to_epoch_s, semicircles_to_deg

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


@dataclass(frozen=True)
class StreamData:
    """One stream's BLOB plus its summary values, ready for Store insert."""

    field: str
    blob: bytes
    value_mean: float | None
    value_max: float | None
    value_min: float | None
    sample_count: int


# (field_name, RawRecords attribute) pairs for scalar streams.
# Speed/altitude are stored under plain names regardless of enhanced_* source.
_SCALAR_STREAMS: list[tuple[str, str]] = [
    ("heart_rate", "heart_rate"),
    ("speed", "speed"),
    ("altitude", "altitude"),
    ("cadence", "cadence"),
    ("temperature", "temperature"),
    ("grade", "grade"),
]


def _build_scalar_stream(
    field_name: str, values: list[float | None], timestamps: list[datetime]
) -> StreamData | None:
    """Build a scalar stream; return None if all values are null.

    Skips timestamps where the value is null (partial-null fields keep only
    their present samples); emits no stream at all for fully-null fields.
    """
    pairs = [
        (datetime_to_epoch_s(ts), v)
        for ts, v in zip(timestamps, values, strict=True)
        if v is not None
    ]
    if not pairs:
        return None
    nums = [v for _, v in pairs]
    blob = msgpack.packb(pairs, use_bin_type=True)
    return StreamData(
        field=field_name,
        blob=blob,
        value_mean=sum(nums) / len(nums),
        value_max=max(nums),
        value_min=min(nums),
        sample_count=len(nums),
    )


def _build_gps_stream(records: RawRecords) -> StreamData | None:
    """Build the merged gps stream; return None if no complete samples.

    Only timestamps where BOTH lat AND lon are non-null form a sample; records
    missing either are skipped (ADR-0009). GPS is preserved verbatim.
    """
    triples = [
        (datetime_to_epoch_s(ts), lat, lon)
        for ts, lat, lon in zip(records.timestamps, records.lat, records.lon, strict=True)
        if lat is not None and lon is not None
    ]
    if not triples:
        return None
    blob = msgpack.packb(triples, use_bin_type=True)
    return StreamData(
        field="gps",
        blob=blob,
        value_mean=None,  # no meaningful average latitude
        value_max=None,
        value_min=None,
        sample_count=len(triples),
    )


def build_streams(records: RawRecords) -> list[StreamData]:
    """Build the per-field streams from raw records (pillars 1, 2, 3).

    Fields with all-null samples are omitted entirely (no null-placeholder
    rows). GPS is a single merged stream. Speed/altitude are named plainly
    regardless of whether the source was the ``enhanced_*`` variant.
    """
    streams: list[StreamData] = []

    gps = _build_gps_stream(records)
    for field_name, attr in _SCALAR_STREAMS:
        s = _build_scalar_stream(field_name, getattr(records, attr), records.timestamps)
        if s is not None:
            streams.append(s)
    if gps is not None:
        # Insert gps right after heart_rate for a readable field order
        # (matches the ADR-0009 Consequences stream order).
        hr_idx = next((i for i, s in enumerate(streams) if s.field == "heart_rate"), -1)
        streams.insert(hr_idx + 1, gps)
    return streams
