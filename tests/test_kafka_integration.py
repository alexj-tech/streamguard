"""End-to-end test against a real Redpanda broker, its Schema Registry and PostgreSQL.

Runs in GitHub Actions (see .github/workflows/ci.yml) or locally after
`docker compose up -d redpanda postgres`. Skipped when RUN_KAFKA_TESTS is not set.
"""

import os
import random
import uuid

import pytest

from streamguard.broker import KafkaBroker
from streamguard.config import SCHEMA_DIR, Settings
from streamguard.consumer import EventProcessor
from streamguard.producer import WeatherProducer, sample_event
from streamguard.registry import HttpSchemaRegistry, SchemaIncompatibleError, load_schema
from streamguard.replay import Replayer
from streamguard.serde import AvroDeserializer, AvroSerializer
from streamguard.sink import InMemorySink, PostgresSink

pytestmark = [pytest.mark.kafka, pytest.mark.skipif(not os.getenv("RUN_KAFKA_TESTS"), reason="RUN_KAFKA_TESTS not set")]


@pytest.fixture
def settings():
    s = Settings()
    run = uuid.uuid4().hex[:6]  # fresh topics for every test run
    s.topic = f"it.weather.{run}"
    s.dlq_topic = f"it.weather.{run}.dlq"
    s.consumer_group = f"it-group-{run}"
    return s


def test_schema_registry_enforces_backward_compatibility(settings):
    registry = HttpSchemaRegistry(settings.schema_registry_url)
    registry.set_compatibility(settings.subject, "BACKWARD")
    registry.register(settings.subject, load_schema(SCHEMA_DIR / "weather_event_v1.avsc"))
    registry.register(settings.subject, load_schema(SCHEMA_DIR / "weather_event_v2.avsc"))

    breaking = load_schema(SCHEMA_DIR / "rejected" / "weather_event_v3_breaking.avsc")
    ok, _ = registry.is_compatible(settings.subject, breaking)
    assert ok is False
    with pytest.raises(SchemaIncompatibleError):
        registry.register(settings.subject, breaking)


def test_end_to_end_with_dlq_replay_and_postgres(settings):
    rng = random.Random(7)
    registry = HttpSchemaRegistry(settings.schema_registry_url)
    v1, v2 = load_schema(SCHEMA_DIR / "weather_event_v1.avsc"), load_schema(SCHEMA_DIR / "weather_event_v2.avsc")

    # Old producer (v1) and new producer (v2) write to the same topic
    out = KafkaBroker(settings.bootstrap_servers)
    WeatherProducer(out, AvroSerializer(registry, settings.subject, v1), settings.topic).send(
        sample_event("Cork", 1, rng)
    )
    producer = WeatherProducer(out, AvroSerializer(registry, settings.subject, v2), settings.topic)
    good = [sample_event("Dublin", 2, rng) for _ in range(4)]
    for event in good:
        producer.send(event)
    producer.send(good[0])  # duplicate
    bad = sample_event("Galway", 2, rng)
    bad["temperature_c"] = 85.0
    producer.send(bad)
    producer.send_raw(b"Galway", b"not avro")
    producer.flush()

    # Consumer stores into PostgreSQL
    sink = PostgresSink(settings.database_url)
    sink.setup()
    before = sink.count()
    consumer = KafkaBroker(settings.bootstrap_servers, group_id=settings.consumer_group)
    consumer.subscribe([settings.topic])
    processor = EventProcessor(
        consumer, AvroDeserializer(registry, v2), sink, settings.dlq_topic, max_retries=1, retry_base_delay_s=0.01
    )
    stats = processor.run(max_messages=8, idle_timeout_s=30)
    consumer.close()

    assert stats["stored"] == 5  # 1 v1 + 4 v2
    assert stats["duplicate"] == 1
    assert stats["dead_lettered"] == 2
    assert sink.count() - before == 5

    # Replay the DLQ: contract violations are replayed, garbage is filtered out
    dlq = KafkaBroker(settings.bootstrap_servers, group_id=f"{settings.consumer_group}-replay")
    dlq.subscribe([settings.dlq_topic])
    replay_stats = Replayer(dlq, KafkaBroker(settings.bootstrap_servers), settings.topic).run(
        error_types={"contract_violation"}, idle_polls=10
    )
    dlq.close()
    assert replay_stats["replayed"] == 1
    assert replay_stats["skipped.filtered"] == 1

    # The replayed event still breaks the contract, so it goes back to the DLQ with replay.count = 1
    consumer = KafkaBroker(settings.bootstrap_servers, group_id=settings.consumer_group)
    consumer.subscribe([settings.topic])
    processor = EventProcessor(consumer, AvroDeserializer(registry, v2), InMemorySink(), settings.dlq_topic)
    stats = processor.run(max_messages=1, idle_timeout_s=30)
    consumer.close()
    assert stats["dead_lettered"] == 1
