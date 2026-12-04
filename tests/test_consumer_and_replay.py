"""Retry, dead-letter queue, idempotency and replay, all with the in-memory broker."""

from streamguard.broker import InMemoryBroker
from streamguard.consumer import EventProcessor
from streamguard.producer import WeatherProducer, sample_event
from streamguard.replay import Replayer
from streamguard.serde import AvroDeserializer, AvroSerializer
from streamguard.sink import InMemorySink

from .conftest import DLQ, SUBJECT, TOPIC, consumer_for


def make_processor(cluster, registry, schema, sink, max_retries=3):
    sleeps = []
    processor = EventProcessor(
        consumer_for(cluster),
        AvroDeserializer(registry, schema),
        sink,
        DLQ,
        max_retries=max_retries,
        retry_base_delay_s=0.5,
        sleep=sleeps.append,
    )
    return processor, sleeps


def publish(cluster, registry, schema, events):
    producer = WeatherProducer(InMemoryBroker(cluster), AvroSerializer(registry, SUBJECT, schema), TOPIC)
    for e in events:
        producer.send(e)
    return producer


def test_valid_events_are_stored_and_offsets_committed(cluster, registry, v2, rng):
    publish(cluster, registry, v2, [sample_event("Dublin", 2, rng) for _ in range(5)])
    sink = InMemorySink()
    processor, _ = make_processor(cluster, registry, v2, sink)

    stats = processor.run(max_messages=5)
    assert stats["stored"] == 5
    assert sink.count() == 5
    assert cluster.committed[("test-group", TOPIC)] == 5


def test_mixed_v1_and_v2_events_are_all_stored(cluster, registry, v1, v2, rng):
    publish(cluster, registry, v1, [sample_event("Cork", 1, rng) for _ in range(3)])
    publish(cluster, registry, v2, [sample_event("Cork", 2, rng) for _ in range(3)])
    sink = InMemorySink()
    processor, _ = make_processor(cluster, registry, v2, sink)
    processor.run(max_messages=6)
    sources = sorted(row["source"] for row in sink.rows.values())
    assert sources == ["sample"] * 3 + ["unknown"] * 3


def test_duplicate_delivery_is_idempotent(cluster, registry, v2, rng):
    event = sample_event("Galway", 2, rng)
    publish(cluster, registry, v2, [event, event, event])  # same event delivered 3 times
    sink = InMemorySink()
    processor, _ = make_processor(cluster, registry, v2, sink)
    stats = processor.run(max_messages=3)
    assert stats["stored"] == 1
    assert stats["duplicate"] == 2
    assert sink.count() == 1


def test_temporary_error_is_retried_with_backoff(cluster, registry, v2, rng):
    publish(cluster, registry, v2, [sample_event("Dublin", 2, rng)])
    sink = InMemorySink(fail_times=2)
    processor, sleeps = make_processor(cluster, registry, v2, sink)
    stats = processor.run(max_messages=1)
    assert stats["stored"] == 1
    assert sleeps == [0.5, 1.0]  # exponential backoff
    assert cluster.messages(DLQ) == []


def test_too_many_failures_go_to_dlq(cluster, registry, v2, rng):
    publish(cluster, registry, v2, [sample_event("Dublin", 2, rng)])
    sink = InMemorySink(fail_times=100)
    processor, sleeps = make_processor(cluster, registry, v2, sink, max_retries=3)
    stats = processor.run(max_messages=1)

    assert stats["dead_lettered"] == 1
    assert sleeps == [0.5, 1.0, 2.0]
    dlq = cluster.messages(DLQ)
    assert len(dlq) == 1
    assert dlq[0].header("error.type") == "retries_exhausted"
    assert dlq[0].header("attempts") == "4"
    assert dlq[0].value == cluster.messages(TOPIC)[0].value  # original bytes kept for replay
    # The offset is still committed, so the consumer is not stuck on this message
    assert cluster.committed[("test-group", TOPIC)] == 1


def test_contract_violation_and_garbage_go_to_dlq(cluster, registry, v2, rng):
    bad = sample_event("Galway", 2, rng)
    bad["temperature_c"] = 85.0
    producer = publish(cluster, registry, v2, [sample_event("Dublin", 2, rng), bad])
    producer.send_raw(b"Galway", b"this is not avro")

    sink = InMemorySink()
    processor, _ = make_processor(cluster, registry, v2, sink)
    stats = processor.run(max_messages=3)

    assert stats["stored"] == 1 and stats["dead_lettered"] == 2
    types = [m.header("error.type") for m in cluster.messages(DLQ)]
    assert types == ["contract_violation", "deserialization"]
    assert "temperature_c" in cluster.messages(DLQ)[0].header("error.reason")


def test_replay_after_outage_stores_events(cluster, registry, v2, rng):
    # 1. database is down: both events end up in the DLQ
    publish(cluster, registry, v2, [sample_event("Dublin", 2, rng), sample_event("Cork", 2, rng)])
    down_sink = InMemorySink(fail_times=100)
    processor, _ = make_processor(cluster, registry, v2, down_sink, max_retries=1)
    processor.run(max_messages=2)
    assert len(cluster.messages(DLQ)) == 2

    # 2. database is back: replay the DLQ into the main topic
    replayer = Replayer(consumer_for(cluster, DLQ, "replayer"), InMemoryBroker(cluster), TOPIC)
    stats = replayer.run(error_types={"retries_exhausted"}, idle_polls=1)
    assert stats["replayed"] == 2
    replayed = cluster.messages(TOPIC)[2:]
    assert [m.header("replay.count") for m in replayed] == ["1", "1"]

    # 3. the same consumer group continues and now stores them
    good_sink = InMemorySink()
    processor2, _ = make_processor(cluster, registry, v2, good_sink)
    processor2.run(max_messages=2)
    assert good_sink.count() == 2


def test_replay_stops_after_max_replays(cluster, registry, v2, rng):
    bad = sample_event("Galway", 2, rng)
    bad["temperature_c"] = 85.0  # this can never pass the contract
    publish(cluster, registry, v2, [bad])
    sink = InMemorySink()

    total_replayed = 0
    for _ in range(5):
        processor, _ = make_processor(cluster, registry, v2, sink)
        processor.run(max_messages=1)
        replayer = Replayer(consumer_for(cluster, DLQ, "replayer"), InMemoryBroker(cluster), TOPIC, max_replays=3)
        stats = replayer.run(idle_polls=1)
        total_replayed += stats["replayed"]
        if stats["skipped.max_replays"]:
            break

    assert total_replayed == 3
    assert stats["skipped.max_replays"] == 1
    assert sink.count() == 0


def test_replay_filter_skips_other_error_types(cluster, registry, v2, rng):
    producer = publish(cluster, registry, v2, [])
    producer.send_raw(b"x", b"garbage")
    processor, _ = make_processor(cluster, registry, v2, InMemorySink())
    processor.run(max_messages=1)

    replayer = Replayer(consumer_for(cluster, DLQ, "replayer"), InMemoryBroker(cluster), TOPIC)
    stats = replayer.run(error_types={"retries_exhausted"}, idle_polls=1)
    assert stats["skipped.filtered"] == 1 and stats["replayed"] == 0
