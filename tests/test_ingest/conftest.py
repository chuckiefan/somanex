"""Shared fixtures for ingest-layer tests (synthetic source-file generators)."""

from __future__ import annotations

import csv
import struct
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import fitdecode
import numpy as np
import pyedflib
from fitdecode.utils import compute_crc

from somanex.ingest._fit_frames import build_data_message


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


# ---------------------------------------------------------------------------
# FIT (.fit) in-memory message builders
#
# ``fitdecode`` is read-only (no writer), so Activity tests construct
# ``FitDataMessage`` objects in memory via ``build_data_message``. These helpers
# wrap the common message shapes (file_id / record / session) used across the
# Activity ingest tests (ADR-0009). Position fields are taken in **degrees**
# and converted to semicircles internally so tests read naturally.
# ---------------------------------------------------------------------------


def make_file_id_msg(manufacturer: str, time_created: datetime) -> fitdecode.FitDataMessage:
    """Build a ``file_id`` message with the given manufacturer and creation time."""
    return build_data_message(
        "file_id", {"manufacturer": manufacturer, "time_created": time_created}
    )


def make_record_msg(timestamp: datetime, **fields: Any) -> fitdecode.FitDataMessage:
    """Build a ``record`` message. Position fields are in **degrees**.

    Omitted fields are simply absent (like a real FIT record that omits a
    sensor reading). Common keys: ``heart_rate``, ``position_lat``,
    ``position_long``, ``speed``, ``enhanced_speed``, ``altitude``,
    ``enhanced_altitude``, ``cadence``, ``temperature``, ``grade``,
    ``distance``, ``gps_accuracy``.
    """
    values: dict[str, Any] = {"timestamp": timestamp, **fields}
    return build_data_message("record", values)


def make_session_msg(
    sport: str, start_time: datetime, **aggregates: Any
) -> fitdecode.FitDataMessage:
    """Build a ``session`` message. Aggregate keys are FIT field names.

    Common keys: ``total_ascent``, ``total_descent``, ``total_calories``,
    ``avg_heart_rate``, ``max_heart_rate``, ``avg_speed``,
    ``enhanced_avg_speed``, ``max_speed``, ``enhanced_max_speed``,
    ``total_moving_time``, ``avg_cadence``, ``max_cadence``,
    ``total_elapsed_time``, ``total_distance``.
    """
    values: dict[str, Any] = {
        "sport": sport,
        "start_time": start_time,
        "timestamp": start_time,
        **aggregates,
    }
    return build_data_message("session", values)


# ---------------------------------------------------------------------------
# FIT (.fit) on-disk binary writer
#
# ``fitdecode`` is read-only, so the ONE end-to-end integration test cannot
# reuse the in-memory ``build_data_message`` helpers above — it must drive
# ``fitdecode.FitReader`` against real (synthetic) FIT bytes on disk. This
# helper hand-assembles the minimum binary that fitdecode accepts: a 14-byte
# file header (with header CRC), a ``file_id`` definition + data message, a
# ``record`` definition + N data messages, and a 2-byte file CRC footer.
# (ADR-0009).
#
# NOTE: This is the riskiest helper in the suite. The byte layout must match
# what ``FitReader`` expects exactly (see fitdecode/reader.py). If a fitdecode
# upgrade breaks it, mark the integration test ``xfail`` rather than rewriting
# it — the in-memory unit tests cover the parsing logic.
# ---------------------------------------------------------------------------

# FIT timestamps are seconds since 1989-12-31 00:00:00 UTC.
_FIT_EPOCH = datetime(1989, 12, 31, 0, 0, 0, tzinfo=UTC)


def write_minimal_fit_file(
    path: Path,
    *,
    records: list[dict[str, Any]],
    manufacturer: int = 0,
) -> None:
    """Write a minimal valid FIT file with ``file_id`` + ``record`` messages.

    ``records`` is a list of dicts whose keys are FIT record field names
    (``heart_rate``, ``position_lat``, ``position_long``, ``speed``,
    ``enhanced_speed``, ``cadence``); position fields are in **degrees** and
    converted to semicircles here, speed fields are in m/s and scaled by 1000.
    Each record gets a 1-second-spaced timestamp; the first record starts at
    2026-08-12T10:00:00 UTC. ``manufacturer`` is written into the ``file_id``
    message (0 = unknown → ingest treats it as the ``apple_watch`` fallback).

    The file is hand-assembled: a 14-byte header (size, protocol/profile
    version, body size, ``.FIT`` magic, 2-byte header CRC), a ``file_id``
    definition + data message, a ``record`` definition + one data message per
    record, then a 2-byte file CRC footer. Both CRCs are computed with
    fitdecode's ``compute_crc`` so the file passes the reader's CRC check
    without warnings. This is the minimum needed to drive
    ``fitdecode.FitReader`` end-to-end against bytes on disk.
    """
    if not records:
        raise ValueError("write_minimal_fit_file requires at least one record")

    def _ts_s(i: int) -> int:
        dt = datetime(2026, 8, 12, 10, 0, 0, tzinfo=UTC) + timedelta(seconds=i)
        return int((dt - _FIT_EPOCH).total_seconds())

    def _deg_to_semi(deg: float) -> int:
        # round() on a float returns int in py3; no int() wrap (RUF046).
        return round(deg * (2**31) / 180.0)

    # --- Assemble the body (definition + data messages) ---------------------
    data = bytearray()

    # file_id definition message (global mesg num 0), local mesg 0.
    # Fields: manufacturer (def_num 1, uint16) + time_created (def_num 4, uint32).
    # NOTE: in fitdecode's profile, file_id def_num 1 is ``manufacturer`` and
    # def_num 2 is ``product`` — the ingest layer's detect_device_class reads
    # ``manufacturer`` by name, so we must declare def_num 1 here.
    data += bytes(
        [
            64,  # definition frame header: bit 6 set, local mesg 0
            0,
            0,  # reserved + arch (0 = little-endian)
            0,
            0,  # global mesg num 0 (file_id), little-endian
            2,  # 2 fields follow
            1,
            2,
            0x84,  # manufacturer: def_num 1, size 2, base type uint16
            4,
            4,
            0x86,  # time_created: def_num 4, size 4, base type uint32
        ]
    )
    # file_id data: 1-byte data header + manufacturer (uint16) + time_created (uint32)
    data += bytes([0]) + struct.pack("<HI", manufacturer, _ts_s(0))

    # Build the record definition based on which fields the first record has.
    # Always include timestamp (def_num 253, uint32); other fields are optional.
    sample = records[0]
    field_specs: list[tuple[int, int, int]] = [(253, 4, 0x86)]  # timestamp
    if "heart_rate" in sample:
        field_specs.append((3, 1, 0x02))  # heart_rate uint8
    if "position_lat" in sample:
        field_specs.append((0, 4, 0x85))  # position_lat sint32
    if "position_long" in sample:
        field_specs.append((1, 4, 0x85))  # position_long sint32
    if "enhanced_speed" in sample:
        field_specs.append((73, 4, 0x86))  # enhanced_speed uint32 (preferred)
    elif "speed" in sample:
        field_specs.append((6, 2, 0x84))  # speed uint16
    if "cadence" in sample:
        field_specs.append((5, 1, 0x02))  # cadence uint8

    # record definition: header + reserved + arch + mesg num 20 + count + fields
    record_def = bytearray([64, 0, 0, 20, 0, len(field_specs)])
    for def_num, size, base_type in field_specs:
        record_def += bytes([def_num, size, base_type])
    data += bytes(record_def)

    # One record data message per record. Each field is packed in def order.
    for i, rec in enumerate(records):
        row = bytearray([0])  # data frame header, local mesg 0
        for def_num, _size, _base_type in field_specs:
            if def_num == 253:
                row += struct.pack("<I", _ts_s(i))
            elif def_num == 3:
                row += struct.pack("<B", int(rec.get("heart_rate", 0)))
            elif def_num == 0:
                row += struct.pack("<i", _deg_to_semi(rec["position_lat"]))
            elif def_num == 1:
                row += struct.pack("<i", _deg_to_semi(rec["position_long"]))
            elif def_num == 73:  # enhanced_speed: m/s scaled by 1000
                val = float(rec.get("enhanced_speed", 0))
                row += struct.pack("<I", round(val * 1000))
            elif def_num == 6:  # speed: m/s scaled by 1000
                val = float(rec.get("speed", 0))
                row += struct.pack("<H", round(val * 1000))
            elif def_num == 5:
                row += struct.pack("<B", int(rec.get("cadence", 0)))
        data += bytes(row)

    # --- 14-byte FIT file header -------------------------------------------
    # fitdecode's reader parses the header as ``<2BHI4s`` (12 bytes) then reads
    # ``header_size - 12`` extra bytes as the header CRC. So header_size MUST be
    # 14 (not 12) or those 2 CRC bytes would be misread as the first record.
    body = bytes(data)
    header_size = 14
    protocol_version = 0x10  # protocol 1.0
    profile_version = 2140  # arbitrary recent; fitdecode is tolerant
    base_header = bytearray(
        [
            header_size,
            protocol_version,
            profile_version & 0xFF,
            (profile_version >> 8) & 0xFF,
        ]
    )
    base_header += struct.pack("<I", len(body))  # bytes 4-7: body size
    base_header += b".FIT"  # bytes 8-11: magic
    header_crc = compute_crc(bytes(base_header))  # CRC over the 12 base bytes
    full_header = bytes(base_header) + struct.pack("<H", header_crc)

    # File CRC footer: CRC is computed over the header + body (everything
    # except the 2-byte footer itself), matching fitdecode's running CRC.
    footer_crc = compute_crc(full_header + body)

    with path.open("wb") as f:
        f.write(full_header)
        f.write(body)
        f.write(struct.pack("<H", footer_crc))


# ---------------------------------------------------------------------------
# EDF+D (EVE) synthetic byte generator
#
# ResMed AirSense EVE files are EDF+D (discontinuous) and refused by
# ``pyedflib`` (ADR-0010). The TAL parser in ``ingest/_edf.py`` is hand-written
# against the EDF+ spec, so tests construct synthetic EDF+D bytes with a known
# TAL payload rather than shipping a real (private) ResMed file.
# ---------------------------------------------------------------------------


def _pad(s: str, n: int) -> bytes:
    """ASCII-encode and right-pad with spaces to length n."""
    b = s.encode("ascii", errors="replace")
    return b[:n].ljust(n, b" ")


def write_synthetic_eve_edf(
    path: Path,
    *,
    start_dd_mm_yy: str = "11.08.26",
    start_hh_mm_ss: str = "12.00.04",
    events: list[tuple[int, int, str]] | None = None,
) -> None:
    """Write a minimal EDF+D file whose data region carries TAL annotations.

    Each event is ``(onset_s, duration_s, text)``. The file has 2 signal
    channels (EDF Annotations + a dummy), making the header
    ``256 + 2*256 = 768`` bytes, matching the real ResMed EVE layout. The
    global header's ``reserved`` field (bytes 192-236) carries ``EDF+D`` so
    ``parse_edf_plus_annotations`` accepts it.
    """
    events = events or []
    num_signals = 2
    header_bytes = 256 + num_signals * 256

    # Build TAL data records. One datarecord per event, each prefixed with
    # "+0\x14" (onset 0 within the datarecord) then "+<onset>.<dur>.<text>\x14".
    # A leading record carries the EDF+D "Recording starts" annotation, which
    # the parser must ignore (it is not a recognized apnea event).
    records: list[bytes] = [b"+0\x14\x00Recording starts\x14\x00"]
    for onset, dur, text in events:
        tal = f"+{onset}.{dur}.{text}".encode("ascii")
        records.append(b"+0\x14\x00" + tal + b"\x14\x00")

    # EDF+D uses duration 0.00 per datarecord; num_records = len(records).
    num_records = len(records)
    dur_per_record = "0.00    "

    main_header = (
        _pad("0", 8)  # version
        + _pad("X X X X EVE TEST", 80)  # patient
        + _pad("Startdate TEST", 80)  # recording
        + _pad(start_dd_mm_yy, 8)  # startdate dd.mm.yy
        + _pad(start_hh_mm_ss, 8)  # starttime hh.mm.ss
        + _pad(str(header_bytes), 8)  # header bytes
        + _pad("EDF+D", 44)  # reserved (continuity marker)
        + _pad(str(num_records), 8)  # num datarecords
        + _pad(dur_per_record, 8)  # duration per record
        + _pad(str(num_signals), 4)  # num signals
    )
    assert len(main_header) == 256, len(main_header)

    # Two signal headers (256 bytes each). First is the EDF Annotations channel.
    # Per-signal field widths follow the EDF spec (verified against pyedflib's
    # _debug_parse_header): label 16 / transducer 80 / dimension 8 / phys_min 8 /
    # phys_max 8 / dig_min 8 / dig_max 8 / prefilter 80 / n_samples 8 / reserved 32.
    sig_hdr_0 = (
        _pad("EDF Annotations", 16)
        + _pad("", 80)  # transducer
        + _pad("", 8)  # dimension
        + _pad("", 8)
        + _pad("", 8)  # phys min/max
        + _pad("", 8)
        + _pad("", 8)  # dig min/max
        + _pad("", 80)  # prefilter
        + _pad("1", 8)  # samples per datarecord
        + _pad("", 32)  # reserved
    )
    sig_hdr_1 = _pad("Dummy", 16) + _pad("", 240)
    assert len(sig_hdr_0) == 256
    assert len(sig_hdr_1) == 256

    with path.open("wb") as f:
        f.write(main_header)
        f.write(sig_hdr_0)
        f.write(sig_hdr_1)
        for rec in records:
            f.write(rec)


# ---------------------------------------------------------------------------
# EDF+C (PLD) synthetic generator via pyedflib
#
# Unlike the hand-assembled EVE bytes above, PLD files are continuous EDF+C
# and ARE accepted by pyedflib. The reader path in ``ingest/cpap.py`` uses
# ``pyedflib.EdfReader``, so the fixture uses ``pyedflib.EdfWriter`` to produce
# a valid EDF+C file with the 9 derived signal channels labelled ``<NAME>.2s``
# (0.5 Hz, matching real ResMed PLD exports — ADR-0010).
# ---------------------------------------------------------------------------


def write_synthetic_pld_edf(
    path: Path,
    *,
    duration_s: int = 600,
    start_dd_mm_yy: str = "11.08.26",
    start_hh_mm_ss: str = "22.26.05",
    signals: dict[str, np.ndarray] | None = None,
) -> None:
    """Write a minimal EDF+C file mimicking a ResMed PLD segment.

    ``signals`` maps signal label (without the ``.2s`` suffix, e.g. ``"MaskPress"``)
    to a 1-D array of physical values at 0.5 Hz. If omitted, all 9 standard PLD
    signals are written with realistic physical ranges. Each array is padded or
    truncated to ``duration_s * 0.5`` samples so it matches the file duration
    regardless of the caller's array length.

    The start date/time strings use the ResMed EDF header format
    (``dd.mm.yy`` / ``hh.mm.ss``); the 2-digit year is interpreted as 20xx.
    """
    if signals is None:
        # 0.5 Hz for `duration_s` seconds, with realistic physical ranges.
        n = duration_s // 2
        signals = {
            "MaskPress": np.full(n, 5.0),
            "Press": np.full(n, 7.0),
            "EprPress": np.full(n, 4.0),
            "Leak": np.zeros(n),
            "RespRate": np.full(n, 16.0),
            "TidVol": np.full(n, 0.4),
            "MinVent": np.full(n, 6.0),
            "Snore": np.zeros(n),
            "FlowLim": np.zeros(n),
        }

    fs = 0.5
    n_samples = int(duration_s * fs)  # samples per channel (truncated)

    dd, mm, yy = start_dd_mm_yy.split(".")
    hh, mi, ss = start_hh_mm_ss.split(".")
    start_dt = datetime(2000 + int(yy), int(mm), int(dd), int(hh), int(mi), int(ss))

    writer = pyedflib.EdfWriter(
        str(path), n_channels=len(signals), file_type=pyedflib.FILETYPE_EDFPLUS
    )
    writer.setStartdatetime(start_dt)

    headers: list[dict[str, Any]] = []
    arrays: list[np.ndarray] = []
    for label, arr in signals.items():
        # phys_min/max must differ (pyedflib asserts this); widen to at least
        # ±1.0 so all-zero channels (Leak, FlowLim) are still representable.
        headers.append(
            {
                "label": f"{label}.2s",
                "sample_frequency": fs,
                "physical_max": float(max(arr.max(), 1.0)),
                "physical_min": float(min(arr.min(), -1.0)),
                "digital_max": 32767,
                "digital_min": -32768,
                "dimension": "",
                "transducer": "",
                "prefilter": "",
            }
        )
        out = np.asarray(arr, dtype=np.float64)
        out = np.pad(out, (0, n_samples - out.size)) if out.size < n_samples else out[:n_samples]
        arrays.append(np.ascontiguousarray(out))
    writer.setSignalHeaders(headers)
    # writeSamples lays out all channels across every datarecord (pyedflib picks
    # a 2s datarecord for 0.5 Hz, so one sample per record, n_samples records).
    writer.writeSamples(arrays)
    writer.close()
