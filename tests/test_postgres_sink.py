"""PostgreSQL sink tests. Skipped when no database is available (set DATABASE_URL to run them)."""

import os

import pytest

from streamguard.producer import sample_event
from streamguard.sink import PostgresSink, TransientError

DATABASE_URL = os.getenv("DATABASE_URL")
pytestmark = [pytest.mark.postgres, pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL not set")]


@pytest.fixture
def sink():
    s = PostgresSink(DATABASE_URL)
    s.setup()
    with s._connection().cursor() as cur:
        cur.execute("TRUNCATE weather_events")
    yield s
    s.close()


def test_insert_is_idempotent(sink, rng):
    event = sample_event("Dublin", 2, rng)
    assert sink.write(event, schema_id=2) is True
    assert sink.write(event, schema_id=2) is False  # second time does nothing
    assert sink.count() == 1


def test_v1_event_stores_nulls_and_default_source(sink, rng):
    event = sample_event("Cork", 1, rng)
    event.update(humidity_pct=None, precipitation_mm=None, source="unknown")
    sink.write(event, schema_id=1)
    with sink._connection().cursor() as cur:
        cur.execute("SELECT humidity_pct, source, schema_id FROM weather_events")
        assert cur.fetchone() == (None, "unknown", 1)


def test_unreachable_database_raises_transient_error(rng):
    broken = PostgresSink("postgresql://nobody:wrong@127.0.0.1:1/none?connect_timeout=1")
    with pytest.raises(TransientError):
        broken.write(sample_event("Dublin", 2, rng), schema_id=2)
