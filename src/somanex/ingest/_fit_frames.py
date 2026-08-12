"""FIT frame primitives: unit conversions and in-memory message construction.

``fitdecode`` is read-only (no writer), so tests construct ``FitDataMessage``
objects in memory via :func:`build_data_message`. This module also holds the
unit conversions that both ingest (ADR-0009) and tests need: semicircles to
degrees (FIT lat/lon), datetime to epoch seconds, and the Store's ISO-8601 UTC
formatting (Q16).

This module is FIT-format primitives only — no Store access, no domain logic
about which fields become Streams (ADR-0002 layer rules).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import fitdecode
from fitdecode import types
from fitdecode.profile import MESSAGE_TYPES

#: FIT SDK standard conversion: 180 degrees / 2**31 semicircles.
SEMICIRCLES_TO_DEG = 180.0 / (2**31)


def semicircles_to_deg(value: int) -> float:
    """Convert a FIT lat/lon semicircle value to degrees."""
    return value * SEMICIRCLES_TO_DEG


def deg_to_semicircles(value: float) -> int:
    """Convert degrees to FIT semicircles (inverse of :func:`semicircles_to_deg`)."""
    # round() on a float returns int in py3; no int() wrap needed (RUF046).
    return round(value / SEMICIRCLES_TO_DEG)


def datetime_to_epoch_s(dt: datetime) -> int:
    """Convert a UTC-aware datetime to integer Unix epoch seconds."""
    if dt.tzinfo is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    return int(dt.timestamp())


def fmt_utc(dt: datetime) -> str:
    """Format a UTC-aware datetime as the Store's ISO-8601 string.

    Produces ``YYYY-MM-DDTHH:MM:SS.fffZ`` (millisecond precision, Q16).
    """
    if dt.tzinfo is None:
        raise ValueError("datetime must be timezone-aware (UTC)")
    dt_utc = dt.astimezone(tz=UTC)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt_utc.microsecond // 1000:03d}Z"


# ``MESSAGE_TYPES`` is keyed by mesg_num (int); build a name lookup so callers
# can resolve a MessageType by name (e.g. "record", "session", "file_id").
_MESG_BY_NAME: dict[str, fitdecode.profile.MessageType] = {
    mt.name: mt for mt in MESSAGE_TYPES.values()
}


def build_data_message(mesg_name: str, values: dict[str, Any]) -> fitdecode.FitDataMessage:
    """Construct an in-memory ``FitDataMessage`` for testing.

    ``values`` maps FIT field names (e.g. ``"heart_rate"``, ``"position_lat"``)
    to their raw values. For position fields, pass **degrees** — they are
    converted to semicircles here so tests read naturally.

    This bypasses ``FitReader`` entirely; the returned object behaves like one
    yielded by the reader (``has_field``/``get_value`` work by name). Each value
    is wrapped in a :class:`fitdecode.types.FieldData` (the type the real reader
    yields), with a :class:`fitdecode.types.FieldDefinition` derived from the
    canonical profile ``Field``.

    ``date_time``-typed fields (``timestamp``, ``start_time``, ``time_created``)
    should be passed as timezone-aware ``datetime`` objects — matching what the
    real reader (with its ``StandardProcessor``) yields for those fields.
    """
    mt = _MESG_BY_NAME[mesg_name]
    profile_fields: dict[str, fitdecode.profile.Field] = {f.name: f for f in mt.fields.values()}

    field_data_list: list[types.FieldData] = []
    for name, value in values.items():
        if name not in profile_fields:
            raise KeyError(f"field {name!r} not in FIT profile for message {mesg_name!r}")
        field = profile_fields[name]
        # Translate degree inputs for position fields into semicircles.
        if name in ("position_lat", "position_long") and value is not None:
            value = deg_to_semicircles(float(value))
        # ``field.base_type`` resolves to the underlying BaseType for both plain
        # fields (``field.type`` is a BaseType) and enum-typed fields (``field.type``
        # is a FieldType wrapping a BaseType); only BaseType exposes ``.size``.
        base_type = field.base_type
        field_def = types.FieldDefinition(
            field=field, def_num=field.def_num, base_type=base_type, size=base_type.size
        )
        field_data_list.append(
            types.FieldData(
                field_def=field_def,
                field=field,
                parent_field=None,
                value=value,
                raw_value=value,
                units=field.units,
            )
        )

    # The definition message is informational here — the data message carries
    # its own FieldData list. ``mesg_type`` is what ``FitDataMessage.name`` and
    # ``.mesg_type`` resolve through.
    def_mesg = fitdecode.FitDefinitionMessage(
        is_developer_data=False,
        local_mesg_num=0,
        time_offset=None,
        mesg_type=mt,
        global_mesg_num=mt.mesg_num,
        endian="<",
        field_defs=tuple(),
        dev_field_defs=(),
        chunk=b"",
    )
    return fitdecode.FitDataMessage(
        is_developer_data=False,
        local_mesg_num=0,
        time_offset=None,
        def_mesg=def_mesg,
        fields=field_data_list,
        chunk=b"",
    )
