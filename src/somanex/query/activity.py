"""Query: Activity and Stream reads."""

from __future__ import annotations


def get_activity(activity_id: int) -> None:
    """Return one Activity with its summaries."""
    raise NotImplementedError


def list_activities(
    *, sport: str | None = None, since: str | None = None, until: str | None = None
) -> None:
    """List Activities, optionally filtered by sport and/or date range."""
    raise NotImplementedError
