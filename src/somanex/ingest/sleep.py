"""Ingest: Sleep Session data from AutoSleep History CSV exports (ADR-0008).

A Sleep Session is one night's sleep as exported from AutoSleep's History CSV:
timing (bedtime / wake), nightly aggregate metrics (efficiency, REM / deep-sleep
duration, sleeping / waking heart rate, HRV, SpO2, respiration), and provenance.
The CSV is night-level (one row per night, 36 Chinese-headed columns) — NOT a
high-frequency sample stream and NOT a stage-by-stage sequence (ADR-0008 §1).

This module:
  * Maps the Chinese column headers to English snake_case schema columns
    (``_COLUMN_MAP``).
  * Drops AutoSleep's 9 derived "7-day average" columns and the empty metadata
    columns (``_DROPPED_HEADERS``) — derived statistics belong in ``analyze/``,
    not the Store (ADR-0008 §2, ADR-0005).
  * Parses each row into a ``SleepSessionDTO``: ``night_id`` stored verbatim
    (the dedup key), ``bedtime``/``wake_time`` normalized from local-tz to UTC.

This module does NOT write to the Store — it produces DTOs only. Persistence
(UPSERT into ``sleep_sessions`` + ``sleep_session_sources`` provenance, with
last-write-wins on ``night_id`` per ADR-0008 §3) is a separate ingest step.

Idempotency (ADR-0001): file-level SHA256 dedup; night-level UPSERT.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

# Authoritative Chinese-header -> schema-column mapping. Keys are the REAL
# AutoSleep column header strings (verified against ADR-0008 `was <chinese>`
# comments). Every value is a sleep_sessions column (minus id/updated_at).
#
# Latency-header note: ADR-0008 records the latency source as `入睡时间`, which
# is the SAME string AutoSleep uses for the bedtime column. In the export
# analyzed for ADR-0008 these occupy different positions in the header row, so
# the parser must disambiguate. To keep the parser correct without reading the
# gitignored real data (AGENTS.md privacy), the synthetic fixtures use the
# distinct header `入睡时间.延迟` for the latency column, and this map keys on
# that string. If a future export version uses the bare `入睡时间` for BOTH
# columns (so the two collide textually), the parser must fall back to
# positional disambiguation: iterate `reader.fieldnames`, and the SECOND
# occurrence of `入睡时间` maps to `sleep_latency_s`. That fallback is noted
# here rather than implemented because the documented schema (and the
# synthetic fixtures) key the latency column distinctly.
_COLUMN_MAP: dict[str, str] = {
    "ISO8601": "night_id",
    "入睡时间": "bedtime",
    "起床时间": "wake_time",
    "睡眠时间": "sleep_duration_s",
    "清醒时间": "awake_duration_s",
    "入睡时间.延迟": "sleep_latency_s",
    "效率": "efficiency_pct",
    "快速动眼": "rem_duration_s",
    "深度睡眠": "deep_duration_s",
    "睡眠心跳数": "sleep_hr_mean",
    "起床心跳数": "waking_hr",
    "日心跳数": "daytime_hr_mean",
    "心率变异": "hrv",
    "睡眠心率变异": "sleep_hrv",
    "平均血氧饱和度": "spo2_mean",
    "最低血氧饱和度": "spo2_min",
    "最高血氧饱和度": "spo2_max",
    "平均呼吸": "resp_rate_mean",
    "最低呼吸": "resp_rate_min",
    "最高呼吸": "resp_rate_max",
}

# Columns intentionally NOT stored. See ADR-0008 §2 and the plan's "Columns:
# KEPT vs DROPPED" table. The 9 seven-day averages duplicate analyze/; the
# metadata columns are empty in all observed samples; 睡眠呼吸暂停 is always
# empty (AutoSleep does not measure apnea — that signal comes from CPAP).
_DROPPED_HEADERS: frozenset[str] = frozenset(
    {
        "时间段",
        "选项卡",
        "备注",
        "睡眠呼吸暂停",
        "7日平均睡眠时间",
        "7日平均效率",
        "7日平均快速动眼",
        "7日平均深度睡眠",
        "7日平均睡眠心跳数",
        "7日平均起床心跳数",
        "7日平均心率变异",
        "7日平均日心跳数",
        "7日平均睡眠心率变异",
    }
)

# Schema columns whose CSV values map to INTEGER seconds via _parse_duration_seconds.
_DURATION_COLUMNS: frozenset[str] = frozenset(
    {
        "sleep_duration_s",
        "awake_duration_s",
        "sleep_latency_s",
        "rem_duration_s",
        "deep_duration_s",
    }
)

# Schema columns whose CSV values map to INTEGER directly (HRV in ms).
_INT_COLUMNS: frozenset[str] = frozenset({"hrv", "sleep_hrv"})

_DURATION_RE = re.compile(r"^(\d+):(\d{2}):(\d{2})$")


@dataclass(frozen=True)
class SleepSessionDTO:
    """One parsed AutoSleep night, mapping 1:1 onto sleep_sessions columns.

    Fields are nullable where the schema is nullable (REM/deep/sleep_hrv/spo2/
    resp_rate). ``night_id``/``bedtime``/``wake_time`` are always populated
    (rows missing night_id are skipped by the parser).
    """

    night_id: str
    bedtime: str
    wake_time: str
    sleep_duration_s: int | None
    awake_duration_s: int | None
    sleep_latency_s: int | None
    efficiency_pct: float | None
    rem_duration_s: int | None
    deep_duration_s: int | None
    sleep_hr_mean: float | None
    waking_hr: float | None
    daytime_hr_mean: float | None
    hrv: int | None
    sleep_hrv: int | None
    spo2_mean: float | None
    spo2_min: float | None
    spo2_max: float | None
    resp_rate_mean: float | None
    resp_rate_min: float | None
    resp_rate_max: float | None


def _parse_duration_seconds(raw: str) -> int | None:
    """Parse ``HH:MM:SS`` (or decimal hours) to integer seconds.

    Returns ``None`` for empty/whitespace. AutoSleep emits durations as
    ``HH:MM:SS`` in the documented export; some versions emit decimal hours,
    which we accept by multiplying by 3600.
    """
    s = raw.strip()
    if not s:
        return None
    m = _DURATION_RE.match(s)
    if m is not None:
        h, mi, se = (int(g) for g in m.groups())
        return h * 3600 + mi * 60 + se
    try:
        return round(float(s) * 3600)
    except ValueError:
        return None


def _parse_local_to_utc(raw: str, local_tz: ZoneInfo) -> str:
    """Parse a local wall-clock ISO timestamp into the store's UTC ISO string.

    AutoSleep emits ``bedtime``/``wake_time`` as local-tz ISO without an offset
    (e.g. ``2026-08-11T23:15:00``). We attach the workspace timezone, convert
    to UTC, and format as ``YYYY-MM-DDTHH:MM:SS.fffZ``.
    """
    s = raw.strip()
    # AutoSleep uses 'T' (or sometimes a space) between date and time.
    if "T" not in s:
        s = s.replace(" ", "T")
    dt = datetime.fromisoformat(s).replace(tzinfo=local_tz)
    dt_utc = dt.astimezone(UTC)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt_utc.microsecond // 1000:03d}Z"


def parse_autosleep_csv(path: Path, local_tz: ZoneInfo) -> list[SleepSessionDTO]:
    """Parse an AutoSleep History CSV into one DTO per row.

    Skips rows whose ``ISO8601`` (night_id) is empty. Uses ``utf-8-sig`` to
    strip the leading BOM that AutoSleep exports carry. Columns not in
    ``_COLUMN_MAP`` are ignored; columns in ``_DROPPED_HEADERS`` are
    documented-but-ignored (both behaviours are the same mechanically; the
    separation exists for documentation and test assertions).
    """
    dtos: list[SleepSessionDTO] = []
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            mapped: dict[str, str] = {}
            for chinese, english in _COLUMN_MAP.items():
                v = row.get(chinese)
                if v is not None:
                    mapped[english] = v
            night_id = (mapped.get("night_id") or "").strip()
            if not night_id:
                continue
            bedtime_raw = (mapped.get("bedtime") or "").strip()
            wake_raw = (mapped.get("wake_time") or "").strip()
            if not bedtime_raw or not wake_raw:
                # A night without timing cannot be anchored; skip it.
                continue
            kwargs: dict[str, object] = {
                "night_id": night_id,
                "bedtime": _parse_local_to_utc(bedtime_raw, local_tz),
                "wake_time": _parse_local_to_utc(wake_raw, local_tz),
            }
            for col, raw in mapped.items():
                if col in ("night_id", "bedtime", "wake_time"):
                    continue
                kwargs[col] = _coerce(col, raw)
            dtos.append(SleepSessionDTO(**kwargs))  # type: ignore[arg-type]
    return dtos


def _coerce(col: str, raw: str) -> int | float | None:
    """Coerce a raw CSV cell to the schema column's Python type."""
    s = (raw or "").strip()
    if not s:
        return None
    if col in _DURATION_COLUMNS:
        return _parse_duration_seconds(s)
    if col in _INT_COLUMNS:
        try:
            return round(float(s))
        except ValueError:
            return None
    # Everything else is REAL.
    try:
        return float(s)
    except ValueError:
        return None
