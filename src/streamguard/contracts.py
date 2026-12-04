"""Data contract rules.

The Avro schema checks the SHAPE of an event (field names and types).
A data contract also checks the MEANING: values must be realistic and usable.
An event that breaks the contract is not stored. It goes to the dead-letter
queue together with the list of broken rules, so someone can look at it.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

MAX_CLOCK_SKEW = timedelta(minutes=10)  # allow a small difference between clocks
MAX_EVENT_AGE = timedelta(days=30)  # older events are probably a bug in the producer


def _in_range(value, low, high) -> bool:
    return value is not None and low <= value <= high


def check_weather_event(event: dict, now: datetime | None = None) -> list[str]:
    """Return a list of contract violations. Empty list = the event is valid."""
    now = now or datetime.now(timezone.utc)
    problems = []

    try:
        uuid.UUID(str(event.get("event_id")))
    except ValueError:
        problems.append("event_id must be a UUID")

    if not str(event.get("city", "")).strip():
        problems.append("city must not be empty")

    if not _in_range(event.get("latitude"), -90, 90):
        problems.append("latitude must be between -90 and 90")
    if not _in_range(event.get("longitude"), -180, 180):
        problems.append("longitude must be between -180 and 180")

    if not _in_range(event.get("temperature_c"), -60, 60):
        problems.append("temperature_c must be between -60 and 60")
    if not _in_range(event.get("wind_speed_kmh"), 0, 400):
        problems.append("wind_speed_kmh must be between 0 and 400")

    # Optional v2 fields: only checked when they are present
    humidity = event.get("humidity_pct")
    if humidity is not None and not _in_range(humidity, 0, 100):
        problems.append("humidity_pct must be between 0 and 100")
    precipitation = event.get("precipitation_mm")
    if precipitation is not None and precipitation < 0:
        problems.append("precipitation_mm must not be negative")

    observed_at = event.get("observed_at")
    if not isinstance(observed_at, datetime):
        problems.append("observed_at must be a timestamp")
    else:
        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)
        if observed_at > now + MAX_CLOCK_SKEW:
            problems.append("observed_at is in the future")
        if observed_at < now - MAX_EVENT_AGE:
            problems.append("observed_at is older than 30 days")

    return problems
