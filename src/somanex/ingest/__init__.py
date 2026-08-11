"""Ingest layer: parse Source Files into the Store (idempotent).

Each Source type is a module implementing the :class:`IngestSource` plug-in
convention (Q17). The layer is the only writer to the Store besides migrations.

Modules:
    fit    — Activity data from bike computers / Strava (.fit)
    sleep  — AutoSleep JSON
    heart  — HeartWatch exports
    cpap   — ResMed AirSense 10 exports
    body   — 薄荷健康 (Boohee) body-measurement images (archive-only; OCR is
             a separate step, see ``somanex ocr``)
"""
