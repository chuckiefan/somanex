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
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path
from zoneinfo import ZoneInfo

import msgpack

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of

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


def _local_date(started_utc: datetime, local_tz: ZoneInfo) -> str:
    """Workspace-local ``YYYY-MM-DD`` derived from a UTC ``started_at`` (ADR-0006)."""
    return started_utc.astimezone(local_tz).strftime("%Y-%m-%d")


def _load_overlapping_samples(
    conn: sqlite3.Connection, min_ts: datetime, max_ts: datetime
) -> dict[str, HeartSample]:
    """Return ``{ts_iso: HeartSample}`` for every existing session overlapping
    the ``[min_ts, max_ts]`` span. Decodes BLOBs lazily.
    """
    min_iso = _fmt_utc_iso(min_ts)
    max_iso = _fmt_utc_iso(max_ts)
    # Sessions whose [started_at, ended_at] intersects [min_iso, max_iso].
    rows = conn.execute(
        "SELECT blob FROM heart_rate_sessions WHERE started_at <= ? AND ended_at >= ?",
        (max_iso, min_iso),
    ).fetchall()
    out: dict[str, HeartSample] = {}
    for r in rows:
        for ts_iso, bpm, category in msgpack.unpackb(r["blob"], raw=False):
            # ts_iso is already a UTC ISO string; round-trip back to an aware
            # datetime for HeartSample.
            dt = datetime.strptime(ts_iso, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)
            out[ts_iso] = HeartSample(ts_utc=dt, bpm=int(bpm), category=str(category))
    return out


def _dedup_last_write_wins(
    existing: dict[str, HeartSample], incoming: list[HeartSample]
) -> dict[str, HeartSample]:
    """Merge existing samples with incoming; incoming wins on timestamp clash."""
    merged = dict(existing)
    for s in incoming:
        merged[_fmt_utc_iso(s.ts_utc)] = s
    return merged


def _upsert_session(
    conn: sqlite3.Connection,
    session: HeartSession,
    blob: SessionBlob,
    local_tz: ZoneInfo,
) -> int:
    """UPSERT one session row keyed by ``started_at``; return its id.

    Identity is the earliest-sample instant (ADR-0006 ambiguity resolution in
    the plan: ``started_at`` is UNIQUE). On conflict we refresh the columns a
    re-segment can change; ``ingested_at`` lives on ``source_files``, not here.
    """
    conn.execute(
        "INSERT INTO heart_rate_sessions "
        "(started_at, ended_at, local_date, blob, sample_count, "
        " bpm_mean, bpm_min, bpm_max) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(started_at) DO UPDATE SET "
        " ended_at = excluded.ended_at, local_date = excluded.local_date, "
        " blob = excluded.blob, sample_count = excluded.sample_count, "
        " bpm_mean = excluded.bpm_mean, bpm_min = excluded.bpm_min, "
        " bpm_max = excluded.bpm_max",
        (
            _fmt_utc_iso(session.started_at),
            _fmt_utc_iso(session.ended_at),
            _local_date(session.started_at, local_tz),
            blob.blob,
            blob.sample_count,
            blob.bpm_mean,
            blob.bpm_min,
            blob.bpm_max,
        ),
    )
    row = conn.execute(
        "SELECT id FROM heart_rate_sessions WHERE started_at = ?",
        (_fmt_utc_iso(session.started_at),),
    ).fetchone()
    assert row is not None  # we just inserted it
    return int(row["id"])


def _upsert_provenance(
    conn: sqlite3.Connection,
    session_id: int,
    source_file_id: int,
    sample_count: int,
) -> None:
    """Link a session to a source file with its per-file sample contribution.

    Uses ``ON CONFLICT DO UPDATE`` so a re-ingest refreshes ``sample_count``
    (the count can shift when cross-file dedup moves samples between files).
    See Global Constraints.
    """
    conn.execute(
        "INSERT INTO heart_rate_session_sources "
        "(session_id, source_file_id, sample_count) VALUES (?, ?, ?) "
        "ON CONFLICT(session_id, source_file_id) DO UPDATE SET "
        " sample_count = excluded.sample_count",
        (session_id, source_file_id, sample_count),
    )


def ingest_file(path: Path, conn: sqlite3.Connection, workspace: Path, local_tz: ZoneInfo) -> int:
    """Ingest one HeartWatch CSV; return the number of sessions written/updated.

    Returns 0 (and writes nothing) if the file's SHA256 is already registered
    (file-level idempotency, ADR-0001). The caller owns ``conn`` and is
    responsible for committing the transaction.
    """
    digest = sha256_of(path)
    # File-level dedup short-circuit BEFORE archiving/registration.
    existing = conn.execute("SELECT id FROM source_files WHERE sha256 = ?", (digest,)).fetchone()
    if existing is not None:
        return 0

    new_samples = parse_heartwatch_csv(path)
    if new_samples:
        earliest = min(s.ts_utc for s in new_samples)
    else:
        # Nothing parseable; archive under the epoch so we don't re-read it.
        earliest = datetime(1970, 1, 1, tzinfo=UTC)

    archive_rel = archive_source_file(path, workspace, "heart", earliest)
    source_file_id, _was_new = register_source_file(conn, "heart", archive_rel, digest)

    if not new_samples:
        return 0

    # Cross-file dedup: load overlapping existing samples, merge (last-write-wins).
    min_ts = min(s.ts_utc for s in new_samples)
    max_ts = max(s.ts_utc for s in new_samples)
    existing_samples = _load_overlapping_samples(conn, min_ts, max_ts)
    merged = _dedup_last_write_wins(existing_samples, new_samples)

    # Re-segment the merged set; write each session + provenance.
    incoming_ts_set = {_fmt_utc_iso(s.ts_utc) for s in new_samples}
    sessions = segment_into_sessions(list(merged.values()))
    written = 0
    for session in sessions:
        blob = encode_session_blob(session)
        session_id = _upsert_session(conn, session, blob, local_tz)
        # Count how many of THIS file's samples landed in this session.
        kept = sum(1 for s in session.samples if _fmt_utc_iso(s.ts_utc) in incoming_ts_set)
        if kept > 0:
            _upsert_provenance(conn, session_id, source_file_id, kept)
        written += 1
    return written
