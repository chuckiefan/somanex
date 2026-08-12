"""somanex — local-first personal health and exercise data analysis.

The package is organized in strictly downward-only layers (see ADR-0002):

    cli / mcp  ← entry points (protocol / user boundary)
        ↓
    analyze    ← deterministic health reasoning
        ↓
    query      ← thin reads over the Store
        ↓
    store      ← SQLite + Source File archive
        ↑           ↑
    ingest        ocr   ← parse Source Files / OCR results → Store

Layers depend only downward. The ``mcp`` package wraps the analyze/query
layers for LLM clients; ``cli`` is the single user-facing entry point.
``ingest`` and ``ocr`` are the only writers to the Store besides migrations.
"""

__version__ = "0.0.1"
