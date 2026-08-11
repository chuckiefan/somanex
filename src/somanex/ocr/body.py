"""OCR for 薄荷健康 (Boohee) body-measurement images.

Invoked via ``somanex ocr <image>``. The image must already be archived by
``somanex ingest``. Output is reviewed/writable before entering the Store.
"""

from __future__ import annotations


def recognize(file_path: str) -> None:
    """Run OCR on an archived Body Measurement image.

    TODO: choose and integrate an OCR engine, define the output schema,
    and wire the human-reviewable write into the Store.
    """
    raise NotImplementedError
