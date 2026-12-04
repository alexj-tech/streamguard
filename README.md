# StreamGuard – real-time weather streaming with data contracts

![CI](https://github.com/alexj-tech/streamguard/actions/workflows/ci.yml/badge.svg)

StreamGuard is a small event-driven pipeline that streams weather readings for Irish
cities through **Kafka (Redpanda)** into **PostgreSQL**. It focuses on the parts
that make streaming hard in real life:

- **Data contracts** – every event has an Avro schema in a **Schema Registry**,
  plus business rules (realistic ranges, valid ids, no future timestamps).
- **Schema evolution** – v1 and v2 producers can write to the same topic at the same
  time. A CI gate blocks schema changes that would break existing consumers.
- **Fault handling** – retries with exponential backoff, a **dead-letter queue (DLQ)**
  with error details, **idempotent** writes, and **replay** from the DLQ.

```mermaid
flowchart LR
    P1[Producer v1] -->|Avro + schema id| T[(weather.events)]
    P2[Producer v2<br/>Open-Meteo / sample] -->|Avro + schema id| T
    SR[(Schema Registry<br/>BACKWARD mode)] -. register .- P1
    SR -. register .- P2
    T --> C[Consumer]
    SR -. writer schema .- C
    C -->|valid| DB[(PostgreSQL<br/>PK = event_id)]
    C -->|bad bytes / contract broken / retries used up| D[(weather.events.dlq)]
    D --> R[Replayer] -->|replay.count + 1| T
```

## How it works

| Step | What happens | Code |
|---|---|---|
| Produce | Events are encoded as Avro in the Confluent wire format (magic byte + schema id + data). The schema is registered on first use, and the registry refuses it if it is not compatible. Key = city, so each city stays in order. | `producer.py`, `serde.py` |
| Decode | The consumer reads the writer's schema id, fetches that schema and decodes with its **own** (newest) schema. v1 events get default values for the v2 fields. | `serde.py` |
| Validate | Data contract rules on the decoded event. | `contracts.py` |
| Store | `INSERT ... ON CONFLICT (event_id) DO NOTHING`. Duplicates from at-least-once delivery are harmless. | `sink.py` |
| Retry | Temporary errors (database down) are retried 0.5 s, 1 s, 2 s ... then sent to the DLQ. | `consumer.py` |
| Dead-letter | The **original bytes** go to the DLQ with headers: `error.type`, `error.reason`, original topic/partition/offset, attempts. | `consumer.py` |
| Commit | The Kafka offset is committed only after the event is stored or safely in the DLQ, so nothing is lost. | `consumer.py` |
| Replay | DLQ events can be sent back to the main topic, optionally filtered by error type. `replay.count` stops endless loops. | `replay.py` |

### Schema evolution

| Version | Change | Result |
|---|---|---|
| `v1` | city, coordinates, timestamp, temperature, wind | – |
| `v2` | adds `humidity_pct`, `precipitation_mm` (nullable) and `source` (default `"unknown"`) | backward **and** forward compatible |
| `rejected/v3_breaking` | adds a required field with no default, changes `temperature_c` to string | **rejected** by the CI gate and by the registry |

```text
$ streamguard check-compat schemas/rejected/weather_event_v3_breaking.avsc --against schemas/weather_event_v2.avsc
FAIL  weather_event_v3_breaking.avsc is not BACKWARD compatible with weather_event_v2.avsc
      - country_code: new field has no default, so old events cannot be read
      - temperature_c: type changed from 'double' to 'string', which Avro cannot convert
```

The registry checks compatibility on the server. `compatibility.py` has the same
rules so CI can check schemas **before** deployment and explain why a change breaks.

## Run it

You need Docker and Python 3.10+.

```bash
docker compose up -d redpanda console postgres
pip install -e ".[dev]"

streamguard register                       # register v1 and v2 (BACKWARD mode)
streamguard produce --count 50 --bad 4     # 50 good events + 4 broken ones
streamguard produce --source open-meteo    # real current weather
streamguard produce --schema-version 1     # an "old" producer on the same topic
streamguard consume --idle-timeout 10      # store into PostgreSQL
streamguard dlq                            # see what failed and why
streamguard replay --error-type retries_exhausted
```

Redpanda Console (topics, messages, schemas): http://localhost:8080

## Tests

```bash
pytest                                     # unit tests (in-memory broker and registry)
DATABASE_URL=postgresql://streamguard:streamguard@localhost:5432/streamguard pytest   # + PostgreSQL
RUN_KAFKA_TESTS=1 DATABASE_URL=... pytest -m kafka                                    # + real Redpanda
```

- **Unit tests** cover compatibility rules, wire format, schema resolution, contract rules,
  retry/backoff, DLQ routing, idempotency and replay limits. They use an in-memory broker
  and registry with the same interface as the real ones, so they run in under a second.
- **PostgreSQL tests** check the idempotent insert and v1 defaults.
- **Integration tests** run in GitHub Actions against real Redpanda and its Schema Registry:
  mixed v1/v2 producers, a duplicate, a contract violation, garbage bytes, DLQ and replay.

CI runs lint, the schema gate, all tests, a CLI demo and the Docker build on every push.

## Project layout

```text
schemas/                 Avro schemas (v1, v2) and a rejected breaking example
src/streamguard/
  broker.py              Kafka wrapper + in-memory broker
  registry.py            Schema Registry client + in-memory registry
  serde.py               Avro wire-format serializer / deserializer
  compatibility.py       BACKWARD / FORWARD / FULL checks with readable reasons
  contracts.py           business rules for weather events
  consumer.py            validate, store, retry, dead-letter, commit
  replay.py              DLQ replay with loop protection
  producer.py            sample and Open-Meteo producers
  sink.py                PostgreSQL sink (idempotent)
  cli.py                 the streamguard command
tests/                   unit, PostgreSQL and Redpanda integration tests
```

## Design notes

- **At-least-once + idempotent sink** gives the effect of exactly-once without Kafka transactions.
  It is simpler, and it also protects against duplicates from replay.
- **Original bytes in the DLQ**, not the decoded event: replay sends exactly what the producer
  sent, and garbage that cannot be decoded can still be inspected.
- **BACKWARD mode** because consumers are usually upgraded before producers.
- **Limits:** one consumer process. Kafka consumer groups allow more instances, but rebalancing
  is not tested here. No Kafka transactions, no exactly-once sink.
