"""Schema Registry clients.

HttpSchemaRegistry talks to a real registry. Redpanda has one built in, and it
uses the same REST API as the Confluent Schema Registry.

InMemorySchemaRegistry behaves the same way but keeps everything in a dict.
The unit tests use it so they can run without Docker.
"""

from __future__ import annotations

import json
from pathlib import Path

import requests

from . import compatibility

AVRO_HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


class SchemaIncompatibleError(Exception):
    """The registry refused a schema because it breaks the compatibility rule."""


def load_schema(path: str | Path) -> dict:
    """Read an .avsc file into a Python dict."""
    return json.loads(Path(path).read_text())


class HttpSchemaRegistry:
    def __init__(self, url: str, timeout: float = 10.0):
        self.url = url.rstrip("/")
        self.timeout = timeout
        self._cache: dict[int, dict] = {}  # schema id -> schema, ids never change

    def _request(self, method: str, path: str, **kwargs) -> requests.Response:
        return requests.request(method, f"{self.url}{path}", headers=AVRO_HEADERS, timeout=self.timeout, **kwargs)

    def set_compatibility(self, subject: str, mode: str = "BACKWARD") -> None:
        resp = self._request("PUT", f"/config/{subject}", json={"compatibility": mode})
        resp.raise_for_status()

    def register(self, subject: str, schema: dict) -> int:
        resp = self._request("POST", f"/subjects/{subject}/versions", json={"schema": json.dumps(schema)})
        if resp.status_code == 409:
            raise SchemaIncompatibleError(resp.text)
        resp.raise_for_status()
        schema_id = resp.json()["id"]
        self._cache[schema_id] = schema
        return schema_id

    def get_schema(self, schema_id: int) -> dict:
        if schema_id not in self._cache:
            resp = self._request("GET", f"/schemas/ids/{schema_id}")
            resp.raise_for_status()
            self._cache[schema_id] = json.loads(resp.json()["schema"])
        return self._cache[schema_id]

    def latest(self, subject: str) -> tuple[int, int, dict] | None:
        """Return (schema_id, version, schema) of the newest version, or None if the subject is new."""
        resp = self._request("GET", f"/subjects/{subject}/versions/latest")
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        body = resp.json()
        return body["id"], body["version"], json.loads(body["schema"])

    def is_compatible(self, subject: str, schema: dict) -> tuple[bool, list[str]]:
        resp = self._request(
            "POST",
            f"/compatibility/subjects/{subject}/versions/latest?verbose=true",
            json={"schema": json.dumps(schema)},
        )
        if resp.status_code == 404:  # nothing registered yet, so anything is fine
            return True, []
        resp.raise_for_status()
        body = resp.json()
        return body["is_compatible"], body.get("messages", [])


class InMemorySchemaRegistry:
    """Same methods as HttpSchemaRegistry, used in tests."""

    def __init__(self, default_mode: str = "BACKWARD"):
        self.default_mode = default_mode
        self._modes: dict[str, str] = {}
        self._subjects: dict[str, list[int]] = {}  # subject -> list of schema ids (versions)
        self._schemas: dict[int, dict] = {}
        self._next_id = 1

    def set_compatibility(self, subject: str, mode: str = "BACKWARD") -> None:
        self._modes[subject] = mode

    def register(self, subject: str, schema: dict) -> int:
        # Registering the same schema twice returns the same id (like the real registry)
        for schema_id in self._subjects.get(subject, []):
            if self._schemas[schema_id] == schema:
                return schema_id

        ok, messages = self.is_compatible(subject, schema)
        if not ok:
            raise SchemaIncompatibleError("; ".join(messages))

        schema_id = self._next_id
        self._next_id += 1
        self._schemas[schema_id] = schema
        self._subjects.setdefault(subject, []).append(schema_id)
        return schema_id

    def get_schema(self, schema_id: int) -> dict:
        return self._schemas[schema_id]

    def latest(self, subject: str):
        ids = self._subjects.get(subject)
        if not ids:
            return None
        return ids[-1], len(ids), self._schemas[ids[-1]]

    def is_compatible(self, subject: str, schema: dict) -> tuple[bool, list[str]]:
        current = self.latest(subject)
        if current is None:
            return True, []
        mode = self._modes.get(subject, self.default_mode)
        problems = compatibility.check(schema, current[2], mode)
        return not problems, problems
