"""The producer: build weather events and publish them to Kafka.

Two data sources:
  * "open-meteo" – real current weather for Irish cities (free API, no key)
  * "sample"     – generated events, works offline and is used in tests/demos
"""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone

import requests

# Irish cities with their coordinates
CITIES = {
    "Dublin": (53.3498, -6.2603),
    "Cork": (51.8985, -8.4756),
    "Galway": (53.2707, -9.0568),
    "Limerick": (52.6638, -8.6267),
    "Waterford": (52.2593, -7.1101),
}

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def sample_event(city: str, schema_version: int = 2, rng: random.Random | None = None) -> dict:
    """Make one realistic random event."""
    rng = rng or random.Random()
    lat, lon = CITIES[city]
    event = {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "city": city,
        "latitude": lat,
        "longitude": lon,
        "observed_at": datetime.now(timezone.utc).replace(microsecond=0),
        "temperature_c": round(rng.uniform(-2, 22), 1),
        "wind_speed_kmh": round(rng.uniform(0, 60), 1),
    }
    if schema_version >= 2:
        event["humidity_pct"] = round(rng.uniform(55, 100), 1)
        event["precipitation_mm"] = round(max(0.0, rng.gauss(0.4, 1.0)), 1)
        event["source"] = "sample"
    return event


def open_meteo_events(schema_version: int = 2, timeout: float = 15.0) -> list[dict]:
    """Fetch current weather for every city in one API call."""
    params = {
        "latitude": ",".join(str(c[0]) for c in CITIES.values()),
        "longitude": ",".join(str(c[1]) for c in CITIES.values()),
        "current": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
        "timezone": "UTC",
    }
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=timeout)
    resp.raise_for_status()
    results = resp.json()
    if isinstance(results, dict):  # one location returns an object, many return a list
        results = [results]

    events = []
    for city, item in zip(CITIES, results, strict=True):
        current = item["current"]
        event = {
            "event_id": str(uuid.uuid4()),
            "city": city,
            "latitude": item["latitude"],
            "longitude": item["longitude"],
            "observed_at": datetime.fromisoformat(current["time"]).replace(tzinfo=timezone.utc),
            "temperature_c": float(current["temperature_2m"]),
            "wind_speed_kmh": float(current["wind_speed_10m"]),
        }
        if schema_version >= 2:
            event["humidity_pct"] = float(current["relative_humidity_2m"])
            event["precipitation_mm"] = float(current["precipitation"])
            event["source"] = "open-meteo"
        events.append(event)
    return events


class WeatherProducer:
    def __init__(self, broker, serializer, topic: str):
        self.broker = broker
        self.serializer = serializer
        self.topic = topic

    def send(self, event: dict) -> None:
        # Key = city, so all events of one city go to the same partition and stay in order
        self.broker.produce(self.topic, event["city"].encode(), self.serializer(event))

    def send_raw(self, key: bytes, value: bytes) -> None:
        """Send bytes without any checks. Only used to demo the DLQ with broken messages."""
        self.broker.produce(self.topic, key, value)

    def flush(self) -> None:
        self.broker.flush()
