"""EDF format primitives shared across CPAP ingest (ADR-0010).

This module is pure: no Store access. Archiving primitives (SHA256,
archive-path layout, ``register_source_file``) live in the shared
``ingest/_archive.py`` — they are source-agnostic, not EDF-specific.
EDF+ TAL parsing and the header-start-datetime helper are added here in
Task 4.
"""

from __future__ import annotations

import re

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
