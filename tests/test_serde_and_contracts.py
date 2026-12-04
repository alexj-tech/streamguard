"""Serialization with the wire format, schema resolution, and data contract rules."""

from datetime import datetime, timedelta, timezone

import pytest

from streamguard.contracts import check_weather_event
from streamguard.producer import sample_event
from streamguard.serde import AvroDeserializer, AvroSerializer, DeserializationError

from .conftest import SUBJECT


def test_round_trip_v2(registry, v2, rng):
    event = sample_event("Dublin", 2, rng)
    data = AvroSerializer(registry, SUBJECT, v2)(event)
    assert data[0] == 0  # magic byte
    record, schema_id = AvroDeserializer(registry, v2)(data)
    assert schema_id == 1
    assert record == event


def test_v1_event_read_with_v2_schema_gets_defaults(registry, v1, v2, rng):
    """The key idea of schema evolution: an old producer, a new consumer."""
    registry.register(SUBJECT, v1)
    old_event = sample_event("Cork", 1, rng)
    data = AvroSerializer(registry, SUBJECT, v1)(old_event)

    record, _ = AvroDeserializer(registry, v2)(data)
    assert record["city"] == "Cork"
    assert record["humidity_pct"] is None
    assert record["precipitation_mm"] is None
    assert record["source"] == "unknown"


def test_v2_event_read_by_old_v1_consumer(registry, v1, v2, rng):
    registry.register(SUBJECT, v1)
    data = AvroSerializer(registry, SUBJECT, v2)(sample_event("Galway", 2, rng))
    record, _ = AvroDeserializer(registry, v1)(data)
    assert "humidity_pct" not in record  # unknown new fields are dropped


def test_producer_cannot_send_wrong_types(registry, v2, rng):
    event = sample_event("Dublin", 2, rng)
    event["temperature_c"] = "warm"
    with pytest.raises(ValueError):
        AvroSerializer(registry, SUBJECT, v2)(event)


@pytest.mark.parametrize("data", [b"", b"abc", b"not avro at all", b"\x00\x00\x00\x00\x63garbage"])
def test_garbage_bytes_raise_deserialization_error(registry, v2, data):
    with pytest.raises(DeserializationError):
        AvroDeserializer(registry, v2)(data)


def test_valid_event_passes_contract(rng):
    assert check_weather_event(sample_event("Limerick", 2, rng)) == []


def test_contract_catches_bad_values(rng):
    event = sample_event("Waterford", 2, rng)
    event.update(
        temperature_c=85.0,
        humidity_pct=130.0,
        city=" ",
        event_id="123",
        observed_at=datetime.now(timezone.utc) + timedelta(hours=2),
    )
    problems = check_weather_event(event)
    assert len(problems) == 5
    assert "temperature_c must be between -60 and 60" in problems


def test_contract_allows_missing_optional_fields(rng):
    event = sample_event("Dublin", 1, rng)  # v1 event, no humidity or precipitation
    assert check_weather_event(event) == []
