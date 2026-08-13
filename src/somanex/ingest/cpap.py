"""Ingest: CPAP Session data from ResMed AirSense 10 exports (ADR-0010).

A CPAP Session is one night's device use: usage minutes, events (AHI, leaks),
and settings (pressure). CPAP analysis also reads Sleep and Heart Rate data as
corroborating signals (ADR-0005).

This module parses the PLD (derived signals) and EVE (apnea annotations) EDF
files for a night, merges multiple record segments into one ``cpap_sessions``
row per natural day, and writes the Store. BRP/SAD/CSL are archived but not
parsed (ADR-0010 Decision §2).

The full pipeline is implemented here: PLD parsing (``_parse_pld``), night
assembly (``_assemble_night``), and the Store write (``ingest_night`` with
UPSERT + provenance). EVE TAL annotation parsing lives in ``ingest/_edf.py``.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pyedflib

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of
from somanex.ingest._edf import (
    CpapEvent,
    edf_header_start_datetime,
    parse_edf_plus_annotations,
    resmed_code,
)
from somanex.ingest._time import fmt_utc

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


# ---------------------------------------------------------------------------
# Night assembly
#
# Merge one night's PLD segments (one ResMed SD-card directory typically yields
# one PLD file, but EDF+D can carry several discontinuous record segments) and
# EVE events into a single CpapSessionDTO that maps 1:1 onto ``cpap_sessions``
# (minus id/updated_at). AHI, pressure/leak/respiratory stats and snore count
# are computed here from the pooled sample arrays (ADR-0010).
# ---------------------------------------------------------------------------

# PLD ``Snore.2s`` is a per-sample intensity in [0, 1]; samples strictly above
# this threshold count toward ``snore_count`` (ADR-0010 Open Questions).
SNORE_THRESHOLD = 0.1


@dataclass(frozen=True)
class CpapSessionDTO:
    """Assembled per-night values mapping 1:1 onto ``cpap_sessions`` columns.

    Field names and types mirror the table (migration 0005) minus ``id`` and
    ``updated_at``. Times are ISO-8601 UTC strings; ``session_date`` is the
    local-tz calendar date of the earliest segment start (Q16: cross-source
    alignment uses the workspace date, not UTC).
    """

    session_date: str  # 'YYYY-MM-DD', local tz of earliest segment start
    started_at: str  # ISO-8601 UTC, earliest segment start
    ended_at: str  # ISO-8601 UTC, latest segment end
    usage_minutes: int
    ahi: float | None
    obstructive_count: int
    central_count: int
    hypopnea_count: int
    total_event_count: int
    pressure_set: float | None
    pressure_p95: float | None
    pressure_max: float | None
    epr_pressure: float | None
    leak_median: float | None
    leak_p95: float | None
    leak_max: float | None
    resp_rate_median: float | None
    tidal_vol_median: float | None
    minute_vent_median: float | None
    snore_count: int
    flow_limit_p95: float | None


def _mode(values: np.ndarray) -> float | None:
    """Most common value, rounded to 1 decimal. ``None`` for empty input.

    Implements the ``pressure_set`` rule (ADR-0010 Open Question): the device
    baseline is the mode of ``MaskPress.2s``. ``np.unique`` is used instead of
    ``np.bincount`` so non-integer physical values (after 1-decimal rounding)
    work without an extra scaling step; ties resolve to the lowest value, which
    is harmless because real MaskPress baselines are stable.
    """
    if values.size == 0:
        return None
    rounded = np.round(values, 1)
    uniq, counts = np.unique(rounded, return_counts=True)
    return float(uniq[int(np.argmax(counts))])


def _pct(values: np.ndarray, q: float) -> float | None:
    """``q``-th percentile, or ``None`` for empty input."""
    if values.size == 0:
        return None
    return float(np.percentile(values, q))


def _median(values: np.ndarray) -> float | None:
    """Median, or ``None`` for empty input."""
    if values.size == 0:
        return None
    return float(np.median(values))


def _assemble_night(
    segments: list[CpapSegment], events: list[CpapEvent], local_tz: ZoneInfo
) -> CpapSessionDTO:
    """Merge one night's PLD segments and EVE events into a per-night DTO.

    - ``session_date`` is the local-tz calendar date of the earliest segment.
    - ``started_at``/``ended_at`` bracket the earliest start and the latest
      ``start + duration`` across segments, as ISO-8601 UTC strings.
    - ``usage_minutes`` is the sum of segment durations, in whole minutes.
    - ``ahi`` is ``total_event_count / (usage_minutes / 60)``; ``None`` when
      there are no events or no usage (the divisor is undefined in both cases).
    - Pressure, leak and respiratory stats are computed via numpy over the
      sample arrays concatenated across segments.

    Raises ``ValueError`` if ``segments`` is empty — a night must have at least
    one PLD segment.
    """
    if not segments:
        raise ValueError("cannot assemble a night with zero segments")

    started_utc = min(s.start_utc for s in segments)
    last_seg = max(segments, key=lambda s: s.start_utc)
    ended_utc = last_seg.start_utc + timedelta(seconds=last_seg.duration_s)

    usage_minutes = sum(s.duration_s for s in segments) // 60
    session_date = started_utc.astimezone(local_tz).strftime("%Y-%m-%d")

    # Pool each signal across segments (skip empty arrays so concatenate works).
    def _pool(field: str) -> np.ndarray:
        arrays = [getattr(s, field) for s in segments]
        non_empty = [a for a in arrays if a.size > 0]
        return np.concatenate(non_empty) if non_empty else np.empty(0)

    mask_press = _pool("mask_press")
    leak = _pool("leak")
    epr = _pool("epr_press")
    resp_rate = _pool("resp_rate")
    tid_vol = _pool("tid_vol")
    min_vent = _pool("min_vent")
    snore = _pool("snore")
    flow_lim = _pool("flow_lim")

    # Apnea event counts by EVE annotation text.
    obstructive = sum(1 for e in events if e.text == "Obstructive Apnea")
    central = sum(1 for e in events if e.text == "Central Apnea")
    hypopnea = sum(1 for e in events if e.text == "Hypopnea")
    total = obstructive + central + hypopnea

    # AHI is undefined when there are no events to count, or no usage to divide
    # by (ADR-0010): in either case the store column stays NULL.
    if total == 0 or usage_minutes <= 0:
        ahi: float | None = None
    else:
        ahi = total / (usage_minutes / 60.0)

    snore_count = int(np.count_nonzero(snore > SNORE_THRESHOLD)) if snore.size else 0

    return CpapSessionDTO(
        session_date=session_date,
        started_at=fmt_utc(started_utc),
        ended_at=fmt_utc(ended_utc),
        usage_minutes=usage_minutes,
        ahi=ahi,
        obstructive_count=obstructive,
        central_count=central,
        hypopnea_count=hypopnea,
        total_event_count=total,
        pressure_set=_mode(mask_press),
        pressure_p95=_pct(mask_press, 95),
        pressure_max=float(mask_press.max()) if mask_press.size else None,
        epr_pressure=_median(epr),
        leak_median=_median(leak),
        leak_p95=_pct(leak, 95),
        leak_max=float(leak.max()) if leak.size else None,
        resp_rate_median=_median(resp_rate),
        tidal_vol_median=_median(tid_vol),
        minute_vent_median=_median(min_vent),
        snore_count=snore_count,
        flow_limit_p95=_pct(flow_lim, 95),
    )


# ---------------------------------------------------------------------------
# Store write
#
# Persist one assembled night as a single ``cpap_sessions`` row (UPSERT on
# ``session_date``: last write wins, matching the ADR-0008 precedent), then link
# every archived source file (PLD, EVE, BRP, .crc sidecars) to it via
# ``cpap_session_sources``. Idempotency at the file level is handled by
# ``source_files.sha256`` dedup in ``register_source_file`` (ADR-0001).
# ---------------------------------------------------------------------------


def _upsert_session(conn: sqlite3.Connection, dto: CpapSessionDTO) -> int:
    """INSERT ... ON CONFLICT(session_date) DO UPDATE; return the row id.

    On re-ingest of the same night the newer assembled values overwrite the
    older (last-write-wins). ``updated_at`` is bumped explicitly because a
    SQLite ``DEFAULT`` only applies on INSERT, not on the conflict path
    (matching the ADR-0008 precedent in ``sleep._upsert_session``).
    """
    cols = [
        "session_date",
        "started_at",
        "ended_at",
        "usage_minutes",
        "ahi",
        "obstructive_count",
        "central_count",
        "hypopnea_count",
        "total_event_count",
        "pressure_set",
        "pressure_p95",
        "pressure_max",
        "epr_pressure",
        "leak_median",
        "leak_p95",
        "leak_max",
        "resp_rate_median",
        "tidal_vol_median",
        "minute_vent_median",
        "snore_count",
        "flow_limit_p95",
    ]
    placeholders = ", ".join("?" for _ in cols)
    values = [getattr(dto, c) for c in cols]
    updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c != "session_date")

    conn.execute(
        f"INSERT INTO cpap_sessions ({', '.join(cols)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(session_date) DO UPDATE SET {updates}, "
        f"updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')",
        values,
    )
    row = conn.execute(
        "SELECT id FROM cpap_sessions WHERE session_date = ?", (dto.session_date,)
    ).fetchone()
    assert row is not None  # the UPSERT above just guaranteed this row exists
    return int(row["id"])


def _upsert_provenance(
    conn: sqlite3.Connection, session_id: int, source_file_ids: list[int]
) -> None:
    """Link the session to its source files, preserving the original ingested_at.

    Uses ``ON CONFLICT DO NOTHING`` so a re-ingest does not overwrite the first
    provenance timestamp (better traceability than the ADR-0010 literal
    "DELETE then INSERT"). Stale links for files no longer in the directory are
    retained as history; the caller is responsible for ``conn.commit()``.
    """
    for sf_id in source_file_ids:
        conn.execute(
            "INSERT INTO cpap_session_sources (session_id, source_file_id) "
            "VALUES (?, ?) "
            "ON CONFLICT(session_id, source_file_id) DO NOTHING",
            (session_id, sf_id),
        )


def ingest_night(
    date_dir: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo
) -> int:
    """Process one ``YYYYMMDD/`` directory; return the ``cpap_sessions.id``, or 0.

    Archives and registers every ``.edf`` and ``.crc`` file in ``date_dir``
    (BRP/SAD/CSL and sidecars are archived but not parsed). Parses the PLD
    segment(s) and EVE events, assembles them into one per-night DTO, UPSERTs the
    ``cpap_sessions`` row, and writes provenance. Returns 0 (writing no session
    row) when the directory has no PLD segment to assemble.

    Idempotency note (ADR-0001): unlike the single-file sources (heart/sleep/fit),
    a CPAP night is a *directory* of several files, so there is no one SHA256 to
    short-circuit on before parsing. File-level dedup still applies —
    ``register_source_file`` skips re-archiving an unchanged EDF — so a re-ingest
    re-parses but cannot duplicate rows (UPSERT on ``session_date`` + provenance
    ``ON CONFLICT DO NOTHING``). A directory-level short-circuit (skip re-parse
    when every file is unchanged) is deferred; nights are few and files small.
    """
    segments: list[CpapSegment] = []
    events: list[CpapEvent] = []
    source_file_ids: list[int] = []

    # Sort for deterministic ordering; .edf first then .crc sidecars.
    for path in sorted(date_dir.glob("*.edf")) + sorted(date_dir.glob("*.crc")):
        # .crc sidecars and non-ResMed names resolve to code=None; still archived.
        code = resmed_code(path.name)
        digest = sha256_of(path)
        # Archive-path year comes from the leading YYYYMMDD of the filename;
        # fall back to a safe sentinel for names that don't match that shape.
        try:
            earliest_year = int(path.name[:4])
        except ValueError:
            earliest_year = 2000
        earliest_dt = datetime(earliest_year, 1, 1, tzinfo=UTC)
        archive_rel = archive_source_file(path, workspace, "cpap", earliest_dt)
        sf_id, _ = register_source_file(conn, "cpap", archive_rel, digest)
        source_file_ids.append(sf_id)

        if code == "PLD":
            segments.append(_parse_pld(path))
        elif code == "EVE":
            events.extend(parse_edf_plus_annotations(path))

    if not segments:
        return 0

    dto = _assemble_night(segments, events, local_tz)
    session_id = _upsert_session(conn, dto)
    _upsert_provenance(conn, session_id, source_file_ids)
    return session_id
