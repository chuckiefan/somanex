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

import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import fitdecode
import msgpack

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of
from somanex.ingest._fit_frames import datetime_to_epoch_s, semicircles_to_deg
from somanex.ingest._time import fmt_utc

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


# ---------------------------------------------------------------------------
# Activity assembly (ADR-0009)
#
# ``ActivityDTO`` holds the values that map onto one ``activities`` row: the 5
# base columns from 0001 (source_file_id, sport, started_at, duration_s,
# total_distance_m) plus the 10 session-aggregate columns from 0004. Assembly
# prefers the FIT ``session`` message's aggregates and falls back to deriving
# started_at / duration_s from the record stream when no session is present.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ActivityDTO:
    """Per-Activity values that map onto ``activities`` columns (ADR-0009).

    The 10 trailing aggregate fields mirror the nullable columns added in
    migration 0004; each is ``None`` when the session message omits it (e.g.
    Apple Watch sessions lack cadence and calories).
    """

    source_file_id: int
    sport: str | None
    started_at: str  # ISO-8601 UTC (Q16)
    duration_s: int | None
    total_distance_m: float | None
    total_ascent_m: float | None
    total_descent_m: float | None
    total_calories: int | None
    avg_heart_rate: int | None
    max_heart_rate: int | None
    avg_speed_ms: float | None
    max_speed_ms: float | None
    total_moving_time_s: int | None
    avg_cadence_rpm: int | None
    max_cadence_rpm: int | None


# FIT ``sport`` is an enum field; map the common SDK enum codes to our sport
# strings. Covers the device classes we ingest today (cycling/running/walking).
_SPORT_MAP: dict[int, str] = {
    1: "cycling",
    2: "transition",  # triathlon transition — kept verbatim
    11: "running",
    12: "walking",
    17: "hiking",
}
# fitdecode may render the enum as its name; accept those string values too.
_SPORT_NAME_MAP: dict[str, str] = {
    "cycling": "cycling",
    "running": "running",
    "walking": "walking",
    "hiking": "hiking",
}


def _sport_from_session(msg: fitdecode.FitDataMessage) -> str | None:
    """Map the session ``sport`` field (enum code or name) to our sport string."""
    if not msg.has_field("sport"):
        return None
    val = msg.get_value("sport")
    if isinstance(val, str):
        lower = val.lower()
        return _SPORT_NAME_MAP.get(lower, lower)
    return _SPORT_MAP.get(int(val))


def _session_value(msg: fitdecode.FitDataMessage, name: str) -> float | None:
    """Return the session aggregate as float, or None if the field is absent."""
    if msg.has_field(name):
        return float(msg.get_value(name))
    return None


def _session_value_int(msg: fitdecode.FitDataMessage, name: str) -> int | None:
    """Return the session aggregate as a rounded int, or None if absent."""
    v = _session_value(msg, name)
    return round(v) if v is not None else None


def _assemble_activity(
    session_msg: fitdecode.FitDataMessage | None,
    records: RawRecords,
    source_file_id: int,
) -> ActivityDTO:
    """Assemble an ``ActivityDTO`` from the session message and records.

    Session-message aggregates are preferred (ADR-0009); ``started_at`` and
    ``duration_s`` fall back to the record stream when no session is present.
    Raises ``ValueError`` if neither a session nor records can determine
    ``started_at`` (empty records and no session message).
    """
    sport: str | None = None
    started_at: str | None = None
    duration_s: int | None = None
    total_distance_m: float | None = None
    total_ascent_m: float | None = None
    total_descent_m: float | None = None
    total_calories: int | None = None
    avg_heart_rate: int | None = None
    max_heart_rate: int | None = None
    avg_speed_ms: float | None = None
    max_speed_ms: float | None = None
    total_moving_time_s: int | None = None
    avg_cadence_rpm: int | None = None
    max_cadence_rpm: int | None = None

    if session_msg is not None:
        sport = _sport_from_session(session_msg)
        if session_msg.has_field("start_time"):
            started_at = fmt_utc(session_msg.get_value("start_time"))
        total_distance_m = _session_value(session_msg, "total_distance")
        elapsed = _session_value(session_msg, "total_elapsed_time")
        duration_s = round(elapsed) if elapsed is not None else None
        total_ascent_m = _session_value(session_msg, "total_ascent")
        total_descent_m = _session_value(session_msg, "total_descent")
        total_calories = _session_value_int(session_msg, "total_calories")
        avg_heart_rate = _session_value_int(session_msg, "avg_heart_rate")
        max_heart_rate = _session_value_int(session_msg, "max_heart_rate")
        # enhanced_* preference applies to session-level speed too (pillar 3).
        avg_speed_ms = _prefer_enhanced(session_msg, "avg_speed", "enhanced_avg_speed")
        max_speed_ms = _prefer_enhanced(session_msg, "max_speed", "enhanced_max_speed")
        moving = _session_value(session_msg, "total_moving_time")
        total_moving_time_s = round(moving) if moving is not None else None
        avg_cadence_rpm = _session_value_int(session_msg, "avg_cadence")
        max_cadence_rpm = _session_value_int(session_msg, "max_cadence")

    # Record-derived fallbacks for started_at / duration_s.
    if records.timestamps:
        if started_at is None:
            started_at = fmt_utc(records.timestamps[0])
        if duration_s is None:
            duration_s = int((records.timestamps[-1] - records.timestamps[0]).total_seconds())

    if started_at is None:
        raise ValueError("cannot assemble Activity: no session message and no record timestamps")

    return ActivityDTO(
        source_file_id=source_file_id,
        sport=sport,
        started_at=started_at,
        duration_s=duration_s,
        total_distance_m=total_distance_m,
        total_ascent_m=total_ascent_m,
        total_descent_m=total_descent_m,
        total_calories=total_calories,
        avg_heart_rate=avg_heart_rate,
        max_heart_rate=max_heart_rate,
        avg_speed_ms=avg_speed_ms,
        max_speed_ms=max_speed_ms,
        total_moving_time_s=total_moving_time_s,
        avg_cadence_rpm=avg_cadence_rpm,
        max_cadence_rpm=max_cadence_rpm,
    )


# ---------------------------------------------------------------------------
# Store write + top-level ingest_file (ADR-0009)
#
# ``_write_activity`` inserts the activities row, then for each StreamData its
# streams row and the matching stream_summaries row (FK stream_id, UNIQUE).
# ``ingest_file`` is the dispatcher entry point: SHA256-dedup the file, parse
# once, and write. SHA256 dedup is the WHOLE idempotency story for Activity
# (ADR-0009): there is no provenance table and no last-write-wins. Re-ingesting
# an unchanged file is a TRUE no-op — it returns 0 without opening the reader.
# The caller owns the transaction/commit.
# ---------------------------------------------------------------------------


def _write_activity(conn: sqlite3.Connection, dto: ActivityDTO, streams: list[StreamData]) -> int:
    """Insert the activities row, its streams, and their summaries.

    Inserts run on the caller's connection in order activities -> streams ->
    stream_summaries so each child row can reference its parent's just-assigned
    id. The caller commits. Returns the new ``activities.id``.
    """
    cur = conn.execute(
        "INSERT INTO activities ("
        "  source_file_id, sport, started_at, duration_s, total_distance_m, "
        "  total_ascent_m, total_descent_m, total_calories, "
        "  avg_heart_rate, max_heart_rate, avg_speed_ms, max_speed_ms, "
        "  total_moving_time_s, avg_cadence_rpm, max_cadence_rpm"
        ") VALUES ("
        "  ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?"
        ")",
        (
            dto.source_file_id,
            dto.sport,
            dto.started_at,
            dto.duration_s,
            dto.total_distance_m,
            dto.total_ascent_m,
            dto.total_descent_m,
            dto.total_calories,
            dto.avg_heart_rate,
            dto.max_heart_rate,
            dto.avg_speed_ms,
            dto.max_speed_ms,
            dto.total_moving_time_s,
            dto.avg_cadence_rpm,
            dto.max_cadence_rpm,
        ),
    )
    assert cur.lastrowid is not None
    activity_id = int(cur.lastrowid)

    for s in streams:
        scur = conn.execute(
            "INSERT INTO streams (activity_id, field, blob) VALUES (?, ?, ?)",
            (activity_id, s.field, s.blob),
        )
        assert scur.lastrowid is not None
        stream_id = int(scur.lastrowid)
        conn.execute(
            "INSERT INTO stream_summaries "
            "  (stream_id, value_mean, value_max, value_min, sample_count) "
            "VALUES (?, ?, ?, ?, ?)",
            (stream_id, s.value_mean, s.value_max, s.value_min, s.sample_count),
        )
    return activity_id


def _read_fit_messages(
    path: Path,
) -> tuple[
    fitdecode.FitDataMessage | None,
    list[fitdecode.FitDataMessage],
    fitdecode.FitDataMessage | None,
]:
    """Read a FIT file via fitdecode; return (file_id_msg, record_msgs, session_msg).

    Messages are collected in file order. ``record_msgs`` is the list of all
    ``record`` messages; ``session_msg`` is the last ``session`` message (a
    well-formed file has exactly one). Returns ``(None, [], None)`` if the file
    has no messages.
    """
    file_id_msg: fitdecode.FitDataMessage | None = None
    record_msgs: list[fitdecode.FitDataMessage] = []
    session_msg: fitdecode.FitDataMessage | None = None
    with fitdecode.FitReader(str(path)) as reader:
        for frame in reader:
            if frame.frame_type != fitdecode.FIT_FRAME_DATA:
                continue
            name = frame.name
            if name == "file_id":
                file_id_msg = frame
            elif name == "record":
                record_msgs.append(frame)
            elif name == "session":
                # Keep the last session message (a well-formed file has one).
                session_msg = frame
    return file_id_msg, record_msgs, session_msg


def ingest_file(fit_path: Path, conn: sqlite3.Connection, workspace: Path) -> int:
    """Ingest one ``.fit`` file; return the new ``activities.id``, or 0 if already ingested.

    Parses the file, archives it (ADR-0007), registers its ``source_files`` row
    (SHA256 dedup), and writes ``activities`` + ``streams`` +
    ``stream_summaries``. If the SHA256 was already registered the call is a
    TRUE no-op (ADR-0009): it returns 0 without opening the FIT reader or
    writing any rows.

    The caller owns the connection's transaction; this function does not commit.
    """
    digest = sha256_of(fit_path)

    # SHA256 dedup short-circuit BEFORE parsing (ADR-0009). Re-ingesting an
    # unchanged file must be a true no-op, so we never open the FIT reader on a
    # re-run. We peek at the registry here because ``archive_source_file`` needs
    # the earliest data timestamp (which requires parsing) to compute the year
    # directory — so the archive/register pair cannot itself be the no-op gate.
    existing = conn.execute("SELECT id FROM source_files WHERE sha256 = ?", (digest,)).fetchone()
    if existing is not None:
        return 0

    # New file: read the messages once and reuse them for both the archive
    # path's earliest timestamp and the activity assembly (no double-read).
    file_id_msg, record_msgs, session_msg = _read_fit_messages(fit_path)

    # Earliest data timestamp for the archive path (ADR-0007).
    earliest_dt = datetime(1970, 1, 1, tzinfo=UTC)
    if session_msg is not None and session_msg.has_field("start_time"):
        earliest_dt = session_msg.get_value("start_time")
    elif record_msgs:
        earliest_dt = record_msgs[0].get_value("timestamp")

    archive_rel = archive_source_file(fit_path, workspace, "fit", earliest_dt)
    source_file_id, was_new = register_source_file(conn, "fit", archive_rel, digest)
    if not was_new:
        # Defensive: a concurrent ingest registered the same SHA256 between our
        # peek and the insert. Treat as a no-op and skip the writes.
        return 0

    # Detect device class (validates the file_id message is present).
    detect_device_class(file_id_msg)  # raises ValueError if missing

    records = _parse_records(record_msgs)
    streams = build_streams(records)
    dto = _assemble_activity(session_msg, records, source_file_id)
    return _write_activity(conn, dto, streams)
