"""EDF format primitives shared across CPAP ingest (ADR-0010).

This module is pure: no Store access. Archiving primitives (SHA256,
archive-path layout, ``register_source_file``) live in the shared
``ingest/_archive.py`` — they are source-agnostic, not EDF-specific.
EDF+ TAL parsing and the header-start-datetime helper are added here in
Task 4.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

VALID_CODES = frozenset({"PLD", "EVE", "BRP", "SAD", "CSL"})

# Matches ResMed AirSense export filenames like "20260811_120005_PLD.edf".
_RESMED_RE = re.compile(r"^\d{8}_\d{6}_([A-Z]{3})\.edf$")


def resmed_code(filename: str) -> str | None:
    """Return the ResMed 3-letter code (``PLD``/``EVE``/...) or ``None``.

    Returns ``None`` for ``.crc`` sidecars and unrecognized names. The code
    is returned only when it is one of the known ResMed export codes in
    :data:`VALID_CODES`.
    """
    m = _RESMED_RE.match(filename)
    if m is None:
        return None
    code = m.group(1)
    return code if code in VALID_CODES else None


# EDF+ annotation text we recognize as apnea events for AHI computation
# (ADR-0010 §2). Other EVE annotations — ``Recording starts``, device
# settings, Snore — are dropped by ``parse_edf_plus_annotations``.
RECOGNIZED_EVENT_TYPES = frozenset({"Obstructive Apnea", "Central Apnea", "Hypopnea"})


@dataclass(frozen=True)
class CpapEvent:
    """One apnea annotation parsed from an EVE EDF+D file.

    ``onset_s`` is seconds from the EDF recording start; ``duration_s`` is the
    annotated event duration (0 for instantaneous events); ``text`` is the
    recognized event type (one of :data:`RECOGNIZED_EVENT_TYPES`).
    """

    onset_s: int
    duration_s: int
    text: str


# Matches ``+<onset>.<duration>.<text>`` EDF+ TAL annotations. The text runs
# until the next TAL separator (\x14) or end-of-record (\x00). A bare record
# onset like ``+0\x14`` (no duration/text) does not match because the regex
# requires a dot after the first digit group.
_TAL_RE = re.compile(rb"\+(\d+)\.(\d+)\.([^\x14\x00]+)")


def _read_edf_header(path: Path) -> dict[str, str]:
    """Read the fixed 256-byte EDF main header fields as a dict.

    Offsets follow the EDF specification and match ``pyedflib``'s
    ``_debug_parse_header``: ``reserved`` is bytes 192-236 (carries the
    ``EDF+C``/``EDF+D`` marker for EDF+ files), ``num_signals`` is bytes
    252-256. The per-signal headers (N x 256 bytes) are not read here.
    """
    with path.open("rb") as f:
        raw = f.read(256)
    if len(raw) < 256:
        raise ValueError(f"{path}: truncated EDF header ({len(raw)} bytes)")
    return {
        "version": raw[0:8].decode("ascii", errors="replace").strip(),
        "patient": raw[8:88].decode("ascii", errors="replace").strip(),
        "recording": raw[88:168].decode("ascii", errors="replace").strip(),
        "startdate": raw[168:176].decode("ascii", errors="replace").strip(),
        "starttime": raw[176:184].decode("ascii", errors="replace").strip(),
        "reserved": raw[192:236].decode("ascii", errors="replace").strip(),
        "num_signals": raw[252:256].decode("ascii", errors="replace").strip(),
    }


def edf_header_start_datetime(path: Path) -> datetime:
    """Parse the EDF header start date/time into a UTC-aware datetime.

    EDF encodes year as 2 digits; this assumes the 2000s (``2000 + yy``),
    consistent with the observed 2025-2026 corpus (ADR-0010 Open Questions).
    The device-local wall-clock time is stored as UTC (Q16: store UTC, render
    in workspace tz); EDF carries no timezone of its own.
    """
    hdr = _read_edf_header(path)
    dd, mm, yy = hdr["startdate"].split(".")
    hh, mi, ss = hdr["starttime"].split(".")
    year = 2000 + int(yy)
    return datetime(year, int(mm), int(dd), int(hh), int(mi), int(ss), tzinfo=UTC)


def parse_edf_plus_annotations(path: Path) -> list[CpapEvent]:
    """Parse an EDF+D discontinuous file into a list of apnea events.

    Skips the main header (256 bytes) and all per-signal headers
    (``num_signals * 256`` bytes), then scans the data region for
    ``+<onset>.<duration>.<text>`` EDF+ TAL annotations. Only annotations
    whose text is in :data:`RECOGNIZED_EVENT_TYPES` are kept; non-apnea
    annotations (``Recording starts``, settings, Snore) are dropped.

    Returns events sorted by ``onset_s``.

    Raises ``ValueError`` if the file is not EDF+ (the ``reserved`` field must
    start with ``EDF+`` — covers both ``EDF+C`` and ``EDF+D``), or if
    ``num_signals`` is unparseable.
    """
    hdr = _read_edf_header(path)
    if not hdr["reserved"].startswith("EDF+"):
        raise ValueError(f"{path}: not an EDF+ file (reserved={hdr['reserved']!r})")
    try:
        num_signals = int(hdr["num_signals"])
    except ValueError as e:
        raise ValueError(f"{path}: bad num_signals field {hdr['num_signals']!r}") from e

    data_region_start = 256 + num_signals * 256
    with path.open("rb") as f:
        f.seek(data_region_start)
        data = f.read()

    events: list[CpapEvent] = []
    for m in _TAL_RE.finditer(data):
        onset = int(m.group(1))
        dur = int(m.group(2))
        text = m.group(3).decode("ascii", errors="replace").strip()
        if text in RECOGNIZED_EVENT_TYPES:
            events.append(CpapEvent(onset_s=onset, duration_s=dur, text=text))
    events.sort(key=lambda e: e.onset_s)
    return events
