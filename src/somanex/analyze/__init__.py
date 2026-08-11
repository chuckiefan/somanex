"""Analysis layer: deterministic health/fitness reasoning (ADR-0005).

All reasoning here is *deterministic* — rules and statistics on the user's
own data. The LLM's job (via MCP) is to narrate these results, never to
reason about raw data. Every analyze entry point returns structured
conclusions plus a fixed non-medical-advice disclaimer.

Modules are organized by *theme*, not by source, because the headline value
of somanex is cross-source synthesis (e.g. training load reads Activity +
Heart Rate + Sleep; CPAP tuning reads CPAP + Sleep + Heart Rate).
"""
