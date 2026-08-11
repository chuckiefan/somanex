"""Ingest: Body Measurement images from 薄荷健康 (Boohee).

Ingest for this source is **archive-only**: it stores the original image
verbatim and records its existence, but performs no parsing. Structured
extraction happens in a separate ``somanex ocr`` step (ADR-0005, Q18),
which allows re-runs and human review before anything enters the Store.
"""

from __future__ import annotations


def archive(file_path: str) -> None:
    """Archive a Body Measurement image into the workspace (no parsing).

    TODO: implement alongside ``store/schema.py``. The OCR step lives in
    :mod:`somanex.ocr.body`.
    """
    raise NotImplementedError
