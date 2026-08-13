"""Shared time-formatting helper for the ingest layer.

Every Source stores timestamps as ISO-8601 UTC strings with millisecond
precision and a trailing ``Z`` (AGENTS.md "Timestamps"). This is the single
canonical formatter; the per-source modules import it rather than each keeping
a private copy with subtly different validation.
"""

from __future__ import annotations

from datetime import UTC, datetime


def fmt_utc(dt: datetime) -> str:
    """Format a timezone-aware datetime as the Store's ISO-8601 UTC string.

    Produces ``YYYY-MM-DDTHH:MM:SS.fffZ`` (millisecond precision, Q16). A naive
    datetime is rejected — every Store timestamp must carry an offset so the
    ``Z`` suffix is truthful (the latent footgun in a bare ``strftime`` helper).
    """
    if dt.tzinfo is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    dt_utc = dt.astimezone(UTC)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt_utc.microsecond // 1000:03d}Z"
