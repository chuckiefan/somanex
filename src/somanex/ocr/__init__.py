"""OCR layer: turn archived Body Measurement images into structured data.

Separate from :mod:`somanex.ingest` (Q18): ingest for image sources only
archives the original; this layer performs recognition, supports re-runs
and human review, and writes the verified result into the Store. Engine
selection (Vision API vs local PaddleOCR etc.) is deferred.
"""
