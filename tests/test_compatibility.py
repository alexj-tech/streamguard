"""Schema evolution: v2 must be backward compatible with v1, v3 must be rejected."""

import pytest

from streamguard import compatibility
from streamguard.registry import SchemaIncompatibleError

from .conftest import SUBJECT


def test_v2_is_backward_compatible_with_v1(v1, v2):
    assert compatibility.check_backward(v2, v1) == []


def test_v2_is_also_forward_compatible(v1, v2):
    # v1 consumers simply ignore the new v2 fields
    assert compatibility.check_forward(v2, v1) == []


def test_breaking_schema_is_rejected_with_clear_reasons(v2, v3_breaking):
    problems = compatibility.check_backward(v3_breaking, v2)
    assert any("country_code" in p and "no default" in p for p in problems)
    assert any("temperature_c" in p and "'double' to 'string'" in p for p in problems)


def test_type_promotion_is_allowed():
    old = {"type": "record", "name": "R", "fields": [{"name": "n", "type": "int"}]}
    new = {"type": "record", "name": "R", "fields": [{"name": "n", "type": "long"}]}
    assert compatibility.check_backward(new, old) == []
    # but long -> int would lose data
    assert compatibility.check_backward(old, new) != []


def test_union_and_enum_rules():
    old = {
        "type": "record",
        "name": "R",
        "fields": [
            {"name": "level", "type": {"type": "enum", "name": "L", "symbols": ["LOW", "HIGH"]}},
            {"name": "note", "type": "string"},
        ],
    }
    new = {
        "type": "record",
        "name": "R",
        "fields": [
            {"name": "level", "type": {"type": "enum", "name": "L", "symbols": ["LOW", "MEDIUM", "HIGH"]}},
            {"name": "note", "type": ["null", "string"], "default": None},  # making a field optional is fine
        ],
    }
    assert compatibility.check_backward(new, old) == []
    # Removing an enum symbol breaks old data
    assert compatibility.check_backward(old, new) != []


def test_renamed_field_with_alias_is_compatible():
    old = {"type": "record", "name": "R", "fields": [{"name": "temp", "type": "double"}]}
    new = {"type": "record", "name": "R", "fields": [{"name": "temperature", "type": "double", "aliases": ["temp"]}]}
    assert compatibility.check_backward(new, old) == []


def test_registry_accepts_v2_and_refuses_v3(registry, v1, v2, v3_breaking):
    id1 = registry.register(SUBJECT, v1)
    id2 = registry.register(SUBJECT, v2)
    assert id1 != id2
    assert registry.register(SUBJECT, v2) == id2  # same schema, same id
    with pytest.raises(SchemaIncompatibleError):
        registry.register(SUBJECT, v3_breaking)
    assert registry.latest(SUBJECT)[1] == 2  # still on version 2


def test_cli_check_compat(capsys):
    from streamguard.cli import main
    from streamguard.config import SCHEMA_DIR

    assert main(["check-compat"]) == 0
    assert (
        main(
            [
                "check-compat",
                str(SCHEMA_DIR / "rejected" / "weather_event_v3_breaking.avsc"),
                "--against",
                str(SCHEMA_DIR / "weather_event_v2.avsc"),
            ]
        )
        == 1
    )
    out = capsys.readouterr().out
    assert "OK    weather_event_v2.avsc" in out
    assert "FAIL  weather_event_v3_breaking.avsc" in out
