import random

import pytest

from streamguard.broker import InMemoryBroker, InMemoryCluster
from streamguard.config import SCHEMA_DIR
from streamguard.registry import InMemorySchemaRegistry, load_schema

SUBJECT = "weather.events-value"
TOPIC = "weather.events"
DLQ = "weather.events.dlq"


@pytest.fixture
def v1():
    return load_schema(SCHEMA_DIR / "weather_event_v1.avsc")


@pytest.fixture
def v2():
    return load_schema(SCHEMA_DIR / "weather_event_v2.avsc")


@pytest.fixture
def v3_breaking():
    return load_schema(SCHEMA_DIR / "rejected" / "weather_event_v3_breaking.avsc")


@pytest.fixture
def registry():
    return InMemorySchemaRegistry()


@pytest.fixture
def cluster():
    return InMemoryCluster()


@pytest.fixture
def rng():
    return random.Random(42)


def consumer_for(cluster, topic=TOPIC, group="test-group"):
    broker = InMemoryBroker(cluster, group_id=group)
    broker.subscribe([topic])
    return broker
