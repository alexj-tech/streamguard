"""All settings in one place. Every value can be changed with an environment variable."""

import os
from dataclasses import dataclass, field
from pathlib import Path

# Folder that holds the .avsc schema files
SCHEMA_DIR = Path(__file__).resolve().parents[2] / "schemas"


@dataclass
class Settings:
    # Kafka / Redpanda
    bootstrap_servers: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"))
    schema_registry_url: str = field(default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:18081"))
    topic: str = field(default_factory=lambda: os.getenv("TOPIC", "weather.events"))
    dlq_topic: str = field(default_factory=lambda: os.getenv("DLQ_TOPIC", "weather.events.dlq"))
    consumer_group: str = field(default_factory=lambda: os.getenv("CONSUMER_GROUP", "weather-sink"))

    # PostgreSQL
    database_url: str = field(
        default_factory=lambda: os.getenv(
            "DATABASE_URL", "postgresql://streamguard:streamguard@localhost:5432/streamguard"
        )
    )

    # Retry policy for temporary errors (for example the database is down for a moment)
    max_retries: int = field(default_factory=lambda: int(os.getenv("MAX_RETRIES", "3")))
    retry_base_delay_s: float = field(default_factory=lambda: float(os.getenv("RETRY_BASE_DELAY_S", "0.5")))

    # An event can be replayed from the DLQ at most this many times
    max_replays: int = field(default_factory=lambda: int(os.getenv("MAX_REPLAYS", "3")))

    @property
    def subject(self) -> str:
        # Schema Registry subject name (TopicNameStrategy: "<topic>-value")
        return f"{self.topic}-value"
