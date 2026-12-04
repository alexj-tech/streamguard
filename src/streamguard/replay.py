"""Replay events from the dead-letter queue.

Typical use: the database was down for a while, events ended up in the DLQ
with error.type = retries_exhausted. Once the database is back, replay them.

Each replay increases the "replay.count" header. When it reaches max_replays
we stop, so an event that is truly broken cannot loop forever.
"""

from __future__ import annotations

import logging
from collections import Counter

log = logging.getLogger("streamguard.replay")


class Replayer:
    def __init__(self, dlq_consumer, producer, target_topic: str, max_replays: int = 3):
        self.dlq_consumer = dlq_consumer  # a broker subscribed to the DLQ topic
        self.producer = producer
        self.target_topic = target_topic
        self.max_replays = max_replays

    def run(self, error_types: set[str] | None = None, max_messages: int | None = None, idle_polls: int = 3) -> Counter:
        """Replay DLQ messages. error_types limits which errors are replayed (None = all)."""
        stats = Counter()
        empty_polls = 0
        handled = 0
        while max_messages is None or handled < max_messages:
            message = self.dlq_consumer.poll(1.0)
            if message is None:
                empty_polls += 1
                if empty_polls >= idle_polls:
                    break
                continue
            empty_polls = 0
            handled += 1

            error_type = message.header("error.type", "unknown")
            replay_count = int(message.header("replay.count", "0"))

            if error_types and error_type not in error_types:
                stats["skipped.filtered"] += 1
            elif replay_count >= self.max_replays:
                log.warning("offset %s already replayed %s times, giving up", message.offset, replay_count)
                stats["skipped.max_replays"] += 1
            else:
                headers = {
                    "replay.count": str(replay_count + 1).encode(),
                    "replayed.from.dlq.offset": str(message.offset).encode(),
                    "previous.error.type": error_type.encode(),
                }
                self.producer.produce(self.target_topic, message.key, message.value, headers)
                stats["replayed"] += 1

            self.dlq_consumer.commit(message)

        self.producer.flush()
        return stats
