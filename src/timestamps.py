"""Timezone-aware timestamps with the collector's nanosecond precision."""

from datetime import datetime, timedelta, timezone
import re

# Separate both fractions before datetime can truncate them.
TIMESTAMP = re.compile(
    r"(?P<local>[^.,]+?)(?:[.,](?P<fraction>[0-9]{1,9}))?"
    r"(?P<offset>Z|[+-][0-9]{2}(?::?[0-9]{2}){0,2})"
    r"(?:[.,](?P<offset_fraction>[0-9]{1,9}))?"
)
NANOSECONDS = 1_000_000_000


def timestamp_instant(value):
    """Return the UTC whole second and its exact nanosecond remainder."""
    match = TIMESTAMP.fullmatch(value) if isinstance(value, str) else None
    if match:
        local, fraction, offset, offset_fraction = match.groups()
        if offset != "Z" or offset_fraction is None:
            try:
                parsed = datetime.fromisoformat(local + offset)
                if parsed.utcoffset() is not None:
                    nanos = int((fraction or "").ljust(9, "0"))
                    offset_nanos = int((offset_fraction or "").ljust(9, "0"))
                    nanos += offset_nanos if offset.startswith("-") else -offset_nanos
                    seconds, nanos = divmod(nanos, NANOSECONDS)
                    return parsed.astimezone(timezone.utc) + timedelta(seconds=seconds), nanos
            except (ValueError, OverflowError) as error:
                raise ValueError("Invalid timestamp") from error
    raise ValueError("Expected a timezone-aware ISO 8601 timestamp with up to nine fractional digits")


def utc_timestamp(value):
    whole, nanos = timestamp_instant(value)
    # Keep legacy six-digit UTC strings unchanged. When the microseconds tie,
    # the UTC suffix sorts before any additional (nonzero) nanoseconds.
    precision = 9 if nanos % 1000 else 6
    fraction = f"{nanos:09d}"[:precision]
    return f"{whole.isoformat(timespec='seconds')[:-6]}.{fraction}+00:00"
