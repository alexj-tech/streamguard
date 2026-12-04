"""Command line tool.

streamguard check-compat                 check every schema version in schemas/ (used in CI)
streamguard check-compat NEW --against OLD
streamguard register                     register v1 and v2 in the Schema Registry
streamguard produce --count 50 --bad 5   publish events (plus some broken ones for the DLQ demo)
streamguard consume --idle-timeout 10    store events in PostgreSQL
streamguard replay --error-type retries_exhausted
streamguard dlq                          list what is in the DLQ
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import re
import sys
import uuid
from pathlib import Path

from . import compatibility
from .config import SCHEMA_DIR, Settings
from .registry import load_schema


def schema_path(version: int) -> Path:
    return SCHEMA_DIR / f"weather_event_v{version}.avsc"


def versioned_schemas(folder: Path) -> list[tuple[int, Path]]:
    found = []
    for path in folder.glob("weather_event_v*.avsc"):
        match = re.search(r"_v(\d+)\.avsc$", path.name)
        if match:
            found.append((int(match.group(1)), path))
    return sorted(found)


# ---------------------------------------------------------------------------
def cmd_check_compat(args) -> int:
    if args.new:
        pairs = [(Path(args.new), Path(args.against))]
    else:
        schemas = versioned_schemas(Path(args.dir))
        pairs = [(schemas[i][1], schemas[i - 1][1]) for i in range(1, len(schemas))]

    failed = False
    for new, old in pairs:
        problems = compatibility.check(load_schema(new), load_schema(old), args.mode)
        if problems:
            failed = True
            print(f"FAIL  {new.name} is not {args.mode} compatible with {old.name}")
            for p in problems:
                print(f"      - {p}")
        else:
            print(f"OK    {new.name} is {args.mode} compatible with {old.name}")
    return 1 if failed else 0


def cmd_register(args, settings: Settings) -> int:
    from .registry import HttpSchemaRegistry

    registry = HttpSchemaRegistry(settings.schema_registry_url)
    registry.set_compatibility(settings.subject, "BACKWARD")
    for version in (1, 2):
        schema_id = registry.register(settings.subject, load_schema(schema_path(version)))
        print(f"registered v{version} under subject {settings.subject} with id {schema_id}")
    return 0


def cmd_produce(args, settings: Settings) -> int:
    from .broker import KafkaBroker
    from .producer import CITIES, WeatherProducer, open_meteo_events, sample_event
    from .registry import HttpSchemaRegistry
    from .serde import AvroSerializer

    registry = HttpSchemaRegistry(settings.schema_registry_url)
    serializer = AvroSerializer(registry, settings.subject, load_schema(schema_path(args.schema_version)))
    producer = WeatherProducer(KafkaBroker(settings.bootstrap_servers), serializer, settings.topic)

    if args.source == "open-meteo":
        events = open_meteo_events(args.schema_version)
    else:
        rng = random.Random(args.seed)
        cities = list(CITIES)
        events = [sample_event(cities[i % len(cities)], args.schema_version, rng) for i in range(args.count)]

    for event in events:
        producer.send(event)

    # Optional broken messages, to show the dead-letter queue working
    for i in range(args.bad):
        if i % 2 == 0:
            bad = sample_event("Galway", args.schema_version)
            bad["temperature_c"] = 85.0  # valid Avro, but breaks the data contract
            producer.send(bad)
        else:
            producer.send_raw(b"Galway", b"this is not avro")  # cannot be decoded at all

    producer.flush()
    print(f"produced {len(events)} events and {args.bad} broken messages to {settings.topic}")
    return 0


def cmd_consume(args, settings: Settings) -> int:
    from .broker import KafkaBroker
    from .consumer import EventProcessor
    from .registry import HttpSchemaRegistry
    from .serde import AvroDeserializer
    from .sink import PostgresSink

    broker = KafkaBroker(settings.bootstrap_servers, group_id=settings.consumer_group)
    broker.subscribe([settings.topic])
    sink = PostgresSink(settings.database_url)
    sink.setup()
    # The consumer always reads with the NEWEST schema; older events get defaults
    deserializer = AvroDeserializer(HttpSchemaRegistry(settings.schema_registry_url), load_schema(schema_path(2)))
    processor = EventProcessor(
        broker, deserializer, sink, settings.dlq_topic, settings.max_retries, settings.retry_base_delay_s
    )
    try:
        stats = processor.run(max_messages=args.max_messages, idle_timeout_s=args.idle_timeout)
    finally:
        broker.close()
    print(json.dumps(dict(stats), indent=2))
    print(f"rows in weather_events: {sink.count()}")
    return 0


def cmd_replay(args, settings: Settings) -> int:
    from .broker import KafkaBroker
    from .replay import Replayer

    # A new group id starts from the beginning of the DLQ
    group = f"dlq-replayer-{uuid.uuid4().hex[:8]}" if args.from_beginning else "dlq-replayer"
    dlq = KafkaBroker(settings.bootstrap_servers, group_id=group)
    dlq.subscribe([settings.dlq_topic])
    producer = KafkaBroker(settings.bootstrap_servers)
    replayer = Replayer(dlq, producer, settings.topic, settings.max_replays)
    try:
        stats = replayer.run(set(args.error_type) if args.error_type else None)
    finally:
        dlq.close()
        producer.close()
    print(json.dumps(dict(stats), indent=2))
    return 0


def cmd_dlq(args, settings: Settings) -> int:
    from .broker import KafkaBroker

    broker = KafkaBroker(settings.bootstrap_servers, group_id=f"dlq-viewer-{uuid.uuid4().hex[:8]}")
    broker.subscribe([settings.dlq_topic])
    empty = 0
    while empty < 3:
        message = broker.poll(1.0)
        if message is None:
            empty += 1
            continue
        print(
            f"offset={message.offset} type={message.header('error.type')} "
            f"replays={message.header('replay.count', '0')} reason={message.header('error.reason')}"
        )
    broker.close()
    return 0


# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="streamguard", description="Real-time weather streaming with data contracts")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("check-compat", help="check schema compatibility (no Kafka needed)")
    p.add_argument("new", nargs="?", help="new schema file")
    p.add_argument("--against", help="old schema file")
    p.add_argument("--dir", default=str(SCHEMA_DIR), help="folder with weather_event_vN.avsc files")
    p.add_argument("--mode", default="BACKWARD", choices=["BACKWARD", "FORWARD", "FULL"])

    sub.add_parser("register", help="register schemas in the Schema Registry")

    p = sub.add_parser("produce", help="publish weather events")
    p.add_argument("--source", choices=["sample", "open-meteo"], default="sample")
    p.add_argument("--count", type=int, default=20)
    p.add_argument("--schema-version", type=int, choices=[1, 2], default=2)
    p.add_argument("--bad", type=int, default=0, help="also send N broken messages")
    p.add_argument("--seed", type=int, default=None)

    p = sub.add_parser("consume", help="consume and store events")
    p.add_argument("--max-messages", type=int, default=None)
    p.add_argument("--idle-timeout", type=float, default=None, help="stop after N seconds without messages")

    p = sub.add_parser("replay", help="replay events from the DLQ")
    p.add_argument("--error-type", action="append", help="only replay this error type (can repeat)")
    p.add_argument("--from-beginning", action="store_true")

    sub.add_parser("dlq", help="show messages in the DLQ")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    if args.command == "check-compat":
        if args.new and not args.against:
            print("--against is required when you give a schema file")
            return 2
        return cmd_check_compat(args)

    settings = Settings()
    handlers = {
        "register": cmd_register,
        "produce": cmd_produce,
        "consume": cmd_consume,
        "replay": cmd_replay,
        "dlq": cmd_dlq,
    }
    return handlers[args.command](args, settings)


if __name__ == "__main__":
    sys.exit(main())
