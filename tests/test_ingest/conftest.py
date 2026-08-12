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
