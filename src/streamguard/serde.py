"""Turn Python dicts into Kafka message bytes and back.

We use the standard "Confluent wire format" so any other tool that knows the
Schema Registry can read our messages:

    byte 0      : magic byte, always 0
    bytes 1..4  : schema id (big-endian int)
    bytes 5..   : the record encoded as Avro binary

The schema id tells the consumer which schema the PRODUCER used. The consumer
then uses Avro "schema resolution" to read it with its OWN schema. This is what
makes schema evolution work: old events get default values for new fields.
"""

from __future__ import annotations

import io
import struct

import fastavro

MAGIC_BYTE = 0


class DeserializationError(Exception):
    """The message bytes cannot be decoded. Retrying will not help."""


def _parse(schema: dict):
    # Each schema gets its own name table, so v1 and v2 (same record name) do not clash
    return fastavro.parse_schema(schema, named_schemas={})


class AvroSerializer:
    def __init__(self, registry, subject: str, schema: dict):
        self.registry = registry
        self.subject = subject
        self.schema = schema
        self._parsed = _parse(schema)
        self._schema_id: int | None = None

    @property
    def schema_id(self) -> int:
        # Register on first use. The registry rejects the schema if it is not compatible.
        if self._schema_id is None:
            self._schema_id = self.registry.register(self.subject, self.schema)
        return self._schema_id

    def __call__(self, record: dict) -> bytes:
        buffer = io.BytesIO()
        buffer.write(struct.pack(">bI", MAGIC_BYTE, self.schema_id))
        # strict=True: fail early if the producer forgets a field or uses a wrong type
        fastavro.schemaless_writer(buffer, self._parsed, record, strict=True, strict_allow_default=True)
        return buffer.getvalue()


class AvroDeserializer:
    def __init__(self, registry, reader_schema: dict):
        self.registry = registry
        self.reader_schema = _parse(reader_schema)
        self._writer_cache: dict[int, object] = {}

    def __call__(self, data: bytes) -> tuple[dict, int]:
        """Return (record, writer_schema_id)."""
        if data is None or len(data) < 5:
            raise DeserializationError("message is empty or too short")

        magic, schema_id = struct.unpack(">bI", data[:5])
        if magic != MAGIC_BYTE:
            raise DeserializationError(
                f"unknown magic byte {magic}, message was not written by a registry-aware producer"
            )

        try:
            if schema_id not in self._writer_cache:
                self._writer_cache[schema_id] = _parse(self.registry.get_schema(schema_id))
            writer_schema = self._writer_cache[schema_id]
            record = fastavro.schemaless_reader(io.BytesIO(data[5:]), writer_schema, self.reader_schema)
        except DeserializationError:
            raise
        except Exception as exc:  # unknown id, corrupt bytes or schemas that cannot be resolved
            raise DeserializationError(f"cannot decode with schema id {schema_id}: {exc}") from exc

        return record, schema_id
