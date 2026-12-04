"""The consumer: read events, check them, store them, and handle failures.

What happens to each message:

    decode with the Schema Registry ──fail──▶ DLQ  (error.type = deserialization)
            │
    check the data contract ─────────fail──▶ DLQ  (error.type = contract_violation)
            │
    write to PostgreSQL ── temporary error ──▶ retry with backoff (1x, 2x, 4x ...)
            │                                   └─ still failing ─▶ DLQ (retries_exhausted)
            ▼
    commit the Kafka offset

The offset is committed only after the event is stored OR safely in the DLQ.
So nothing is lost, and the database primary key makes duplicates harmless.
"""

from __future__ import annotations

import logging
import time
from collections import Counter
from datetime import datetime, timezone

from .contracts import check_weather_event
from .serde import AvroDeserializer, DeserializationError
from .sink import TransientError

log = logging.getLogger("streamguard.consumer")


class EventProcessor:
    def __init__(
        self,
        broker,
        deserializer: AvroDeserializer,
        sink,
        dlq_topic: str,
        max_retries: int = 3,
        retry_base_delay_s: float = 0.5,
        sleep=time.sleep,  # tests pass a fake sleep so they run instantly
    ):
        self.broker = broker
        self.deserializer = deserializer
        self.sink = sink
        self.dlq_topic = dlq_topic
        self.max_retries = max_retries
        self.retry_base_delay_s = retry_base_delay_s
        self.sleep = sleep
        self.stats = Counter()

    # -- one message ----------------------------------------------------------
    def process(self, message) -> str:
        """Handle one message and return what happened: stored, duplicate or dead_lettered."""
        try:
            event, schema_id = self.deserializer(message.value)
        except DeserializationError as exc:
            return self._dead_letter(message, "deserialization", str(exc), attempts=1)

        violations = check_weather_event(event)
        if violations:
            return self._dead_letter(message, "contract_violation", "; ".join(violations), attempts=1)

        attempt = 0
        while True:
            attempt += 1
            try:
                is_new = self.sink.write(event, schema_id)
                return "stored" if is_new else "duplicate"
            except TransientError as exc:
                if attempt > self.max_retries:
                    return self._dead_letter(message, "retries_exhausted", str(exc), attempts=attempt)
                delay = self.retry_base_delay_s * (2 ** (attempt - 1))  # exponential backoff
                log.warning(
                    "temporary error on %s (attempt %s), retrying in %.1fs: %s", event["event_id"], attempt, delay, exc
                )
                self.sleep(delay)
            except Exception as exc:  # noqa: BLE001 - a bug or bad data we did not expect
                return self._dead_letter(message, "processing_error", repr(exc), attempts=attempt)

    def _dead_letter(self, message, error_type: str, reason: str, attempts: int) -> str:
        """Send the ORIGINAL bytes to the DLQ, with headers that explain what went wrong."""
        headers = dict(message.headers)  # keep replay.count and any other headers
        headers.update(
            {
                "error.type": error_type.encode(),
                "error.reason": reason[:1000].encode(),
                "original.topic": message.topic.encode(),
                "original.partition": str(message.partition).encode(),
                "original.offset": str(message.offset).encode(),
                "attempts": str(attempts).encode(),
                "failed.at": datetime.now(timezone.utc).isoformat().encode(),
            }
        )
        self.broker.produce(self.dlq_topic, message.key, message.value, headers)
        self.broker.flush()  # make sure the DLQ has it before we commit the offset
        log.error("sent offset %s to DLQ (%s): %s", message.offset, error_type, reason)
        self.stats[f"dlq.{error_type}"] += 1
        return "dead_lettered"

    # -- main loop ------------------------------------------------------------
    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None) -> Counter:
        """Keep reading until max_messages are handled or nothing arrives for idle_timeout_s."""
        handled = 0
        last_message_at = time.monotonic()
        while max_messages is None or handled < max_messages:
            message = self.broker.poll(1.0)
            if message is None:
                if idle_timeout_s is not None and time.monotonic() - last_message_at > idle_timeout_s:
                    break
                continue

            outcome = self.process(message)
            self.broker.commit(message)
            self.stats[outcome] += 1
            handled += 1
            last_message_at = time.monotonic()
        return self.stats
