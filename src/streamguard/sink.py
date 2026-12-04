"""Where valid events are stored.

Idempotency: Kafka gives "at-least-once" delivery, so after a crash or a
rebalance the same event can arrive twice. We make that harmless by using
event_id as the PRIMARY KEY and "ON CONFLICT DO NOTHING". Storing an event
twice has the same result as storing it once.
"""

from __future__ import annotations


class TransientError(Exception):
    """A temporary problem (for example the database restarted). Worth retrying."""


CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS weather_events (
    event_id         UUID PRIMARY KEY,
    city             TEXT NOT NULL,
    latitude         DOUBLE PRECISION NOT NULL,
    longitude        DOUBLE PRECISION NOT NULL,
    observed_at      TIMESTAMPTZ NOT NULL,
    temperature_c    DOUBLE PRECISION NOT NULL,
    wind_speed_kmh   DOUBLE PRECISION NOT NULL,
    humidity_pct     DOUBLE PRECISION,
    precipitation_mm DOUBLE PRECISION,
    source           TEXT NOT NULL,
    schema_id        INTEGER NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_weather_events_city_time ON weather_events (city, observed_at);
"""

INSERT = """
INSERT INTO weather_events (event_id, city, latitude, longitude, observed_at, temperature_c,
                            wind_speed_kmh, humidity_pct, precipitation_mm, source, schema_id)
VALUES (%(event_id)s, %(city)s, %(latitude)s, %(longitude)s, %(observed_at)s, %(temperature_c)s,
        %(wind_speed_kmh)s, %(humidity_pct)s, %(precipitation_mm)s, %(source)s, %(schema_id)s)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id
"""


def _row(event: dict, schema_id: int) -> dict:
    return {
        "event_id": event["event_id"],
        "city": event["city"],
        "latitude": event["latitude"],
        "longitude": event["longitude"],
        "observed_at": event["observed_at"],
        "temperature_c": event["temperature_c"],
        "wind_speed_kmh": event["wind_speed_kmh"],
        # v1 events do not have these, schema resolution gives the defaults
        "humidity_pct": event.get("humidity_pct"),
        "precipitation_mm": event.get("precipitation_mm"),
        "source": event.get("source", "unknown"),
        "schema_id": schema_id,
    }


class PostgresSink:
    def __init__(self, database_url: str):
        self.database_url = database_url
        self._conn = None

    def _connection(self):
        import psycopg

        if self._conn is None or self._conn.closed:
            try:
                self._conn = psycopg.connect(self.database_url, autocommit=True)
            except psycopg.OperationalError as exc:
                raise TransientError(f"cannot connect to PostgreSQL: {exc}") from exc
        return self._conn

    def setup(self) -> None:
        with self._connection().cursor() as cur:
            cur.execute(CREATE_TABLE)

    def write(self, event: dict, schema_id: int) -> bool:
        """Store one event. Return True if it is new, False if it was already stored."""
        import psycopg

        try:
            with self._connection().cursor() as cur:
                cur.execute(INSERT, _row(event, schema_id))
                return cur.fetchone() is not None
        except psycopg.OperationalError as exc:
            self._conn = None  # reconnect on the next try
            raise TransientError(str(exc)) from exc

    def count(self) -> int:
        with self._connection().cursor() as cur:
            cur.execute("SELECT count(*) FROM weather_events")
            return cur.fetchone()[0]

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()


class InMemorySink:
    """Test double. fail_times makes the next N writes raise TransientError."""

    def __init__(self, fail_times: int = 0):
        self.rows: dict[str, dict] = {}
        self.fail_times = fail_times
        self.write_calls = 0

    def setup(self) -> None:
        pass

    def write(self, event: dict, schema_id: int) -> bool:
        self.write_calls += 1
        if self.fail_times > 0:
            self.fail_times -= 1
            raise TransientError("simulated database outage")
        if event["event_id"] in self.rows:
            return False
        self.rows[event["event_id"]] = _row(event, schema_id)
        return True

    def count(self) -> int:
        return len(self.rows)
