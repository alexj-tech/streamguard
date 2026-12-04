"""Avro schema compatibility checks.

BACKWARD compatible means: a consumer using the NEW schema can still read
events that were written with the OLD schema. This is the rule we enforce,
because consumers are usually upgraded before producers.

The Schema Registry also does this check on the server side. We have our own
copy so we can:
  1. check schemas in CI before anything is deployed, and
  2. explain clearly WHY a schema is not compatible.

Only the Avro rules we actually use are covered: records, primitives,
promotions, unions, enums, arrays and maps.
"""

from __future__ import annotations

# Writer type -> reader types that can read it (Avro "type promotion" rules)
PROMOTIONS = {
    "int": {"int", "long", "float", "double"},
    "long": {"long", "float", "double"},
    "float": {"float", "double"},
    "double": {"double"},
    "string": {"string", "bytes"},
    "bytes": {"bytes", "string"},
    "boolean": {"boolean"},
    "null": {"null"},
}


def _type_name(t) -> str:
    """Return a short name for any Avro type ('double', 'record', 'union', ...)."""
    if isinstance(t, list):
        return "union"
    if isinstance(t, dict):
        return t["type"] if isinstance(t["type"], str) else _type_name(t["type"])
    return t


def _unwrap(t):
    """Turn {"type": "long", "logicalType": ...} into "long". Records etc. stay as dicts."""
    if isinstance(t, dict) and t.get("type") not in ("record", "enum", "array", "map", "fixed"):
        return _unwrap(t["type"])
    return t


def can_read(reader, writer, path: str = "") -> list[str]:
    """Return a list of problems. An empty list means the reader can read the writer."""
    reader, writer = _unwrap(reader), _unwrap(writer)

    # Writer is a union: the reader must handle EVERY branch the writer could have used
    if isinstance(writer, list):
        problems = []
        for branch in writer:
            problems += can_read(reader, branch, path)
        return problems

    # Reader is a union: at least ONE branch must accept the writer type
    if isinstance(reader, list):
        for branch in reader:
            if not can_read(branch, writer, path):
                return []
        return [f"{path or 'value'}: writer type '{_type_name(writer)}' matches no branch of the reader union"]

    r_name, w_name = _type_name(reader), _type_name(writer)

    if w_name == "record" and r_name == "record":
        return _record_problems(reader, writer, path)

    if w_name == "enum" and r_name == "enum":
        missing = set(writer["symbols"]) - set(reader["symbols"])
        if missing and "default" not in reader:
            return [f"{path}: enum symbols {sorted(missing)} were removed and the reader has no default"]
        return []

    if w_name == "array" and r_name == "array":
        return can_read(reader["items"], writer["items"], f"{path}[]")

    if w_name == "map" and r_name == "map":
        return can_read(reader["values"], writer["values"], f"{path}{{}}")

    if w_name in PROMOTIONS and r_name in PROMOTIONS[w_name]:
        return []

    return [f"{path or 'value'}: type changed from '{w_name}' to '{r_name}', which Avro cannot convert"]


def _record_problems(reader: dict, writer: dict, path: str) -> list[str]:
    problems = []
    writer_fields = {f["name"]: f for f in writer["fields"]}

    for field in reader["fields"]:
        name = field["name"]
        field_path = f"{path}.{name}" if path else name
        # A field can also be matched through its aliases (used for renames)
        old_names = [name] + field.get("aliases", [])
        old_field = next((writer_fields[n] for n in old_names if n in writer_fields), None)

        if old_field is None:
            # New field: old events do not have it, so the reader needs a default value
            if "default" not in field:
                problems.append(f"{field_path}: new field has no default, so old events cannot be read")
        else:
            problems += can_read(field["type"], old_field["type"], field_path)

    # Fields that exist only in the writer are simply ignored by the reader. That is fine.
    return problems


def check_backward(new_schema: dict, old_schema: dict) -> list[str]:
    """Can consumers on new_schema read data written with old_schema?"""
    return can_read(new_schema, old_schema)


def check_forward(new_schema: dict, old_schema: dict) -> list[str]:
    """Can consumers still on old_schema read data written with new_schema?"""
    return can_read(old_schema, new_schema)


def check(new_schema: dict, old_schema: dict, mode: str = "BACKWARD") -> list[str]:
    mode = mode.upper()
    if mode == "BACKWARD":
        return check_backward(new_schema, old_schema)
    if mode == "FORWARD":
        return check_forward(new_schema, old_schema)
    if mode == "FULL":
        return check_backward(new_schema, old_schema) + check_forward(new_schema, old_schema)
    raise ValueError(f"Unknown compatibility mode: {mode}")
