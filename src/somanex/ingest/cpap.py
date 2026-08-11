"""Ingest: CPAP Session data from ResMed AirSense 10 exports.

A CPAP Session is one night's device use: usage minutes, events (AHI,
leaks), and settings (pressure). CPAP analysis also reads Sleep and
Heart Rate data as corroborating signals (ADR-0005).
"""

from __future__ import annotations


def parse(file_path: str) -> None:
    """Parse a ResMed S10 Source File into CPAP Session records."""
    raise NotImplementedError
