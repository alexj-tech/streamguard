"""A small wrapper around Kafka, plus an in-memory version for tests.

The rest of the code only uses the methods below, so it does not care
whether it runs against Redpanda, Apache Kafka or the in-memory broker.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Message:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    headers: dict[str, bytes] = field(default_factory=dict)

    def header(self, name: str, default: str | None = None) -> str | None:
        raw = self.headers.get(name)
        return raw.decode() if raw is not None else default


# ---------------------------------------------------------------------------
# Real Kafka / Redpanda
# ---------------------------------------------------------------------------
class KafkaBroker:
    def __init__(self, bootstrap_servers: str, group_id: str | None = None):
        from confluent_kafka import Consumer, Producer  # imported here so tests do not need librdkafka

        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "enable.idempotence": True,  # no duplicates caused by producer retries
                "acks": "all",  # wait until all replicas have the message
                "linger.ms": 5,
            }
        )
        self._consumer = None
        if group_id:
            self._consumer = Consumer(
                {
                    "bootstrap.servers": bootstrap_servers,
                    "group.id": group_id,
                    "auto.offset.reset": "earliest",
                    # We commit by hand, only AFTER an event is stored or sent to the DLQ.
                    # So a crash never loses an event (at-least-once delivery).
                    "enable.auto.commit": False,
                }
            )

    def produce(self, topic: str, key: bytes | None, value: bytes | None, headers: dict[str, bytes] | None = None):
        self._producer.produce(topic, key=key, value=value, headers=list((headers or {}).items()))
        self._producer.poll(0)  # serve delivery callbacks

    def flush(self, timeout: float = 10.0) -> None:
        remaining = self._producer.flush(timeout)
        if remaining:
            raise RuntimeError(f"{remaining} messages were not delivered")

    def subscribe(self, topics: list[str]) -> None:
        self._consumer.subscribe(topics)

    def poll(self, timeout: float = 1.0) -> Message | None:
        msg = self._consumer.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            from confluent_kafka import KafkaError

            # End of a partition, or a topic that does not exist yet, is normal: just wait
            if msg.error().code() in (KafkaError._PARTITION_EOF, KafkaError.UNKNOWN_TOPIC_OR_PART):
                return None
            raise RuntimeError(f"Kafka error: {msg.error()}")
        headers = {k: v for k, v in (msg.headers() or [])}
        return Message(msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value(), headers)

    def commit(self, message: Message) -> None:
        from confluent_kafka import TopicPartition

        # Commit the offset of the NEXT message we want to read
        self._consumer.commit(
            offsets=[TopicPartition(message.topic, message.partition, message.offset + 1)], asynchronous=False
        )

    def close(self) -> None:
        self._producer.flush(10)
        if self._consumer is not None:
            self._consumer.close()


# ---------------------------------------------------------------------------
# In-memory version (one partition per topic) for fast unit tests
# ---------------------------------------------------------------------------
class InMemoryCluster:
    """Shared storage, so a producer and several consumer groups can see the same topics."""

    def __init__(self):
        self.topics: dict[str, list[Message]] = {}
        self.committed: dict[tuple[str, str], int] = {}  # (group, topic) -> next offset to read

    def messages(self, topic: str) -> list[Message]:
        return list(self.topics.get(topic, []))


class InMemoryBroker:
    def __init__(self, cluster: InMemoryCluster, group_id: str | None = None):
        self.cluster = cluster
        self.group_id = group_id
        self._positions: dict[str, int] = {}
        self._subscribed: list[str] = []

    def produce(self, topic, key, value, headers=None):
        log = self.cluster.topics.setdefault(topic, [])
        log.append(Message(topic, 0, len(log), key, value, dict(headers or {})))

    def flush(self, timeout: float = 10.0) -> None:
        pass

    def subscribe(self, topics: list[str]) -> None:
        self._subscribed = topics
        for topic in topics:
            self._positions[topic] = self.cluster.committed.get((self.group_id, topic), 0)

    def poll(self, timeout: float = 1.0) -> Message | None:
        for topic in self._subscribed:
            log = self.cluster.topics.get(topic, [])
            position = self._positions[topic]
            if position < len(log):
                self._positions[topic] = position + 1
                return log[position]
        return None

    def commit(self, message: Message) -> None:
        self.cluster.committed[(self.group_id, message.topic)] = message.offset + 1

    def close(self) -> None:
        pass
