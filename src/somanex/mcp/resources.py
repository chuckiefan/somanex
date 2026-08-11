"""MCP resources — semi-static context the LLM reads directly (Q14).

Exposes ``workspace://overview`` so that at the start of a session the LLM
can learn what data exists (which sources, time range, record counts,
last ingest time) without guessing.
"""

from __future__ import annotations


def workspace_overview() -> str:
    """Return a markdown summary of the workspace for the LLM.

    Includes: data source list, coverage time range, per-source record
    counts, and last ingest timestamp. Read from the Store's
    ``source_files`` table and per-domain tables.

    TODO: implement.
    """
    raise NotImplementedError
