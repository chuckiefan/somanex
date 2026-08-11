"""MCP tools — what the LLM can call (Q13).

Two tiers:

* **Query tools** (fine-grained): thin wrappers over :mod:`somanex.query`.
  Return raw or lightly-processed data from a single Source domain.
* **Analysis tools** (coarse-grained): wrappers over :mod:`somanex.analyze`.
  Return interpreted, deterministic results for the LLM to narrate.

Plus a minimal ``ingest`` tool so the user can import data mid-conversation.
"""

from __future__ import annotations

# Query tools — to be registered with the MCP server.
#   get_activity(id | date)
#   list_activities(type?, range?)
#   get_sleep_session(date)
#   get_cpap_session(date)
#   get_body_measurements(range?)
#
# Analysis tools — deterministic conclusions + disclaimer (ADR-0005).
#   analyze_training_load(period?)
#   analyze_cpap_tuning()
#   correlate(period?, sources?)
#
# Ingest tool.
#   ingest(path)
#
# TODO: implement registrations once the SDK wiring lands in server.py.
