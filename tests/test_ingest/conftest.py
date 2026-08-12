"""Shared fixtures for ingest-layer tests (synthetic source-file generators)."""

from __future__ import annotations

import csv
from pathlib import Path


def _bool_csv(v: bool) -> str:
    """HeartWatch writes booleans as '是' / '否'."""
    return "是" if v else "否"


def make_heartwatch_csv(
    path: Path,
    rows: list[tuple[str, int, str]],
    *,
    include_extra_columns: bool = True,
) -> None:
    """Write a synthetic HeartWatch CSV.

    Each row is ``(iso_local, bpm, category)`` where ``category`` is one of
    ``"睡眠" | "静息" | "步行" | "锻炼" | "其他"``. The generator expands the
    single category into the 4 boolean flag columns. ``iso_local`` carries the
    ``+08:00`` offset, matching real HeartWatch exports.

    ``include_extra_columns`` adds the ``类型`` label and the trailing unused
    columns so the parser is exercised against the real 11-column shape.
    """
    headers = ["时间", "心率", "睡眠", "静息", "步行", "锻炼"]
    if include_extra_columns:
        headers += ["类型", "备注", "来源", "设备", "备份"]

    cat_flags = {
        "睡眠": (True, False, False, False),
        "静息": (False, True, False, False),
        "步行": (False, False, True, False),
        "锻炼": (False, False, False, True),
        "其他": (False, False, False, False),
    }

    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for iso_local, bpm, category in rows:
            sleep, rest, walk, exercise = cat_flags[category]
            line = [
                iso_local,
                bpm,
                _bool_csv(sleep),
                _bool_csv(rest),
                _bool_csv(walk),
                _bool_csv(exercise),
            ]
            if include_extra_columns:
                line += [category, "", "", "", ""]
            w.writerow(line)


# The 36 AutoSleep History CSV column headers, in export order. These are the
# REAL Chinese header strings — taken verbatim from ADR-0008's `was <chinese>`
# schema comments and cross-checked against the documented column set. Tests
# build synthetic CSVs with these exact headers so the _COLUMN_MAP is exercised
# against actual strings, not placeholders.
AUTOSLEEP_HEADERS: list[str] = [
    "ISO8601",
    "入睡时间",  # bedtime (local-tz ISO, no offset)
    "起床时间",  # wake time (local-tz ISO, no offset)
    "睡眠时间",  # sleep duration -> sleep_duration_s
    "清醒时间",  # awake duration -> awake_duration_s
    "入睡时间.延迟",  # sleep latency -> sleep_latency_s (AutoSleep emits a
    # distinct latency column whose header collides with the bedtime column
    # textually in some export versions; we disambiguate by the documented
    # schema order — see _COLUMN_MAP note in sleep.py)
    "效率",  # efficiency_pct
    "快速动眼",  # rem_duration_s (nullable)
    "深度睡眠",  # deep_duration_s (nullable)
    "睡眠心跳数",  # sleep_hr_mean
    "起床心跳数",  # waking_hr
    "日心跳数",  # daytime_hr_mean
    "心率变异",  # hrv
    "睡眠心率变异",  # sleep_hrv (nullable)
    "平均血氧饱和度",  # spo2_mean (nullable)
    "最低血氧饱和度",  # spo2_min (nullable)
    "最高血氧饱和度",  # spo2_max (nullable)
    "平均呼吸",  # resp_rate_mean (nullable)
    "最低呼吸",  # resp_rate_min (nullable)
    "最高呼吸",  # resp_rate_max (nullable)
    # --- DROPPED columns below (ADR-0008 §2) ---
    "时间段",  # empty metadata
    "选项卡",  # empty metadata
    "备注",  # empty metadata
    "睡眠呼吸暂停",  # always empty (AutoSleep does not measure apnea)
    "7日平均睡眠时间",
    "7日平均效率",
    "7日平均快速动眼",
    "7日平均深度睡眠",
    "7日平均睡眠心跳数",
    "7日平均起床心跳数",
    "7日平均心率变异",
    "7日平均日心跳数",
    "7日平均睡眠心率变异",
    # Plus 2 redundant Chinese-date columns derivable from bedtime (names vary
    # by export version; the parser ignores any column not in _COLUMN_MAP).
    "日期",
    "星期",
]


def write_synthetic_autosleep_csv(
    path: Path,
    *,
    rows: list[dict[str, str]],
    headers: list[str] | None = None,
    bom: bool = True,
) -> None:
    """Write a synthetic AutoSleep History CSV with the real Chinese headers.

    ``rows`` is a list of {header: value} dicts. Missing headers are written
    as empty strings. By default a UTF-8 BOM is prepended (real AutoSleep
    exports carry one); pass ``bom=False`` to test the no-BOM path.
    """
    hdrs = headers if headers is not None else AUTOSLEEP_HEADERS
    # csv.writer adds \r\n line endings; that's fine, Python's csv reader
    # handles them. Write as utf-8 (with optional BOM).
    with path.open("w", encoding="utf-8-sig" if bom else "utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=hdrs, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            # Fill missing keys with "" so DictWriter doesn't raise.
            full = {h: row.get(h, "") for h in hdrs}
            writer.writerow(full)
