"""schema.json must offer what component.py accepts: `if_exists: upsert` was missing from the
enum (so the Designer could not pick it) and the `schema` field (alias of `schema_name`) was
absent altogether. Pure JSON + pydantic checks: no Snowflake client needed."""
import json
import pathlib

from .conftest import load_component_module

_HERE = pathlib.Path(__file__).resolve().parent.parent


def _attrs():
    return json.loads((_HERE / "schema.json").read_text(encoding="utf-8"))["attributes"]


def test_if_exists_enum_includes_upsert():
    assert set(_attrs()["if_exists"]["enum"]) == {"fail", "replace", "append", "upsert"}


def test_schema_field_is_listed_under_its_yaml_name():
    attrs = _attrs()
    assert "schema" in attrs
    assert attrs["schema"]["type"] == "string"
    assert attrs["schema"]["required"] is False


def test_every_component_field_is_in_schema_json():
    mod = load_component_module()
    attrs = _attrs()
    for name, field in mod.DataframeToSnowflakeComponent.model_fields.items():
        yaml_name = field.alias or name
        assert yaml_name in attrs, f"{yaml_name} missing from schema.json"
