"""Ingest: Heart Rate Sample data from HeartWatch CSV exports (ADR-0006).

A Heart Rate Sample session is a maximal run of samples where every adjacent
pair is <= 15 minutes apart (ADR-0006 Decision S1). Sessions are stored as one
``heart_rate_sessions`` row whose ``blob`` is a MessagePack BLOB of
``[(ts_iso_utc, bpm, category), ...]`` with inline summary columns (Decision
S2). Samples dedup by ISO timestamp across files (Decision S3), and provenance
is many-to-many (Decision S4).
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path

import msgpack

# Empirical threshold (ADR-0006 Context): 95% of real inter-sample gaps are
# under 15 min; > 15 min separates "wearing" from "charging/off-wrist".
# Tunable here without a schema change (ADR-0006 Consequences).
SESSION_GAP_THRESHOLD_S = 15 * 60

# The four HeartWatch boolean flag columns, highest-priority first. When flags
# overlap (abnormal), the first match wins. ADR-0006 does not pin the tiebreak;
# exercise is chosen as dominant because it is the rarest and most salient.
CATEGORY_PRIORITY: tuple[str, ...] = ("锻炼", "步行", "静息", "睡眠")
_FALLBACK_CATEGORY = "其他"

# Map a category label to the boolean column that asserts it.
_CATEGORY_TO_FLAG = {
    "睡眠": "睡眠",
    "静息": "静息",
    "步行": "步行",
    "锻炼": "锻炼",
}

# Required headers (the parser maps by name, so order in the file is irrelevant).
_REQUIRED_HEADERS = ("时间", "心率", "睡眠", "静息", "步行", "锻炼")
_BOOL_TRUE = "是"


@dataclass(frozen=True)
class HeartSample:
    """One parsed HeartWatch row."""

    ts_utc: datetime  # UTC-aware
    bpm: int
    category: str


@dataclass(frozen=True)
class HeartSession:
    """One continuous-wear segment: samples with no gap > 15 min between them."""

    started_at: datetime
    ended_at: datetime
    samples: list[HeartSample]


def segment_into_sessions(samples: list[HeartSample]) -> list[HeartSession]:
    """Sort samples by timestamp and split at gaps > ``SESSION_GAP_THRESHOLD_S``.

    Sessions are NOT split by calendar day (ADR-0006 §1). Returns sessions in
    ascending ``started_at`` order. Assumes timestamps are unique (the caller
    deduplicates in Task 6); duplicates would be adjacent after sort and are
    tolerated as zero-gap neighbors.
    """
    if not samples:
        return []

    ordered = sorted(samples, key=lambda s: s.ts_utc)
    sessions: list[HeartSession] = []
    current: list[HeartSample] = [ordered[0]]

    for prev, cur in pairwise(ordered):
        gap = (cur.ts_utc - prev.ts_utc).total_seconds()
        if gap > SESSION_GAP_THRESHOLD_S:
            sessions.append(
                HeartSession(
                    started_at=current[0].ts_utc,
                    ended_at=current[-1].ts_utc,
                    samples=current,
                )
            )
            current = []
        current.append(cur)

    sessions.append(
        HeartSession(
            started_at=current[0].ts_utc,
            ended_at=current[-1].ts_utc,
            samples=current,
        )
    )
    return sessions


def _resolve_category(flags: dict[str, bool]) -> str:
    """Pick the highest-priority true flag; fall back to ``其他``."""
    for cat in CATEGORY_PRIORITY:
        if flags.get(_CATEGORY_TO_FLAG[cat], False):
            return cat
    return _FALLBACK_CATEGORY


def parse_heartwatch_csv(path: Path) -> list[HeartSample]:
    """Parse a HeartWatch CSV into ``HeartSample`` rows (CSV order, unsorted).

    Converts the ``+08:00`` (or any offset) timestamp to UTC at parse time.
    Raises ``ValueError`` if a required header is missing.
    """
    # utf-8-sig transparently strips a UTF-8 BOM if present.
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        headers = reader.fieldnames or ()
        missing = [h for h in _REQUIRED_HEADERS if h not in headers]
        if missing:
            raise ValueError(f"{path}: missing required HeartWatch header(s): {missing}")

        samples: list[HeartSample] = []
        for row in reader:
            ts_raw = (row["时间"] or "").strip()
            bpm_raw = (row["心率"] or "").strip()
            if not ts_raw or not bpm_raw:
                continue  # skip blank trailing rows
            ts_local = datetime.fromisoformat(ts_raw)  # native offset parse
            ts_utc = ts_local.astimezone(UTC)
            flags = {h: (row[h] == _BOOL_TRUE) for h in ("睡眠", "静息", "步行", "锻炼")}
            samples.append(
                HeartSample(
                    ts_utc=ts_utc,
                    bpm=int(bpm_raw),
                    category=_resolve_category(flags),
                )
            )
        return samples


@dataclass(frozen=True)
class SessionBlob:
    """Encoded BLOB + inline summary columns for one heart_rate_sessions row."""

    blob: bytes
    sample_count: int
    bpm_mean: float | None
    bpm_min: float | None
    bpm_max: float | None


def _fmt_utc_iso(dt: datetime) -> str:
    """Format a UTC-aware datetime as the store's ISO-8601 millisecond string."""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def encode_session_blob(session: HeartSession) -> SessionBlob:
    """Build the MessagePack BLOB and inline bpm summary for one session.

    The BLOB layout is ``[(ts_iso_utc, bpm, category), ...]`` (ADR-0006 §2).
    """
    tuples = [(_fmt_utc_iso(s.ts_utc), s.bpm, s.category) for s in session.samples]
    bpms = [s.bpm for s in session.samples]
    count = len(bpms)
    return SessionBlob(
        blob=msgpack.packb(tuples, use_bin_type=True),
        sample_count=count,
        bpm_mean=(sum(bpms) / count) if count else None,
        bpm_min=float(min(bpms)) if count else None,
        bpm_max=float(max(bpms)) if count else None,
    )
