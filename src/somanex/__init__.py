"""somanex — local-first personal health and exercise data analysis.

The package is organized in four strictly downward-only layers (see ADR-0002):

    ingest  →  store  →  query  →  analyze
                                        ↑
                            mcp  (protocol boundary)

Layers depend only downward. The ``mcp`` package wraps the analyze/query
layers for LLM clients; ``cli`` is the single user-facing entry point.
"""

__version__ = "0.0.1"
