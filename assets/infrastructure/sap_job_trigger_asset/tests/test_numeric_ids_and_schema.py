"""job_count (and the other SAP id / name fields) given as YAML numbers, and schema.json listing
every model field (job_count_selector and steps were missing)."""
import json
import pathlib

from .test_sap_job_trigger_asset import _make_component, mod  # noqa: F401


def test_numeric_job_count_is_accepted_as_text(mod):
    c = _make_component(mod, job_count=12345678)
    assert c.job_count == "12345678"


def test_numeric_job_count_keeps_its_leading_zeros(mod):
    # an unquoted 00123456 in YAML reads as the int 123456; JOBCOUNT is always 8 digits
    c = _make_component(mod, job_count=123456)
    assert c.job_count == "00123456"


def test_string_job_count_is_unchanged(mod):
    c = _make_component(mod, job_count="00000042")
    assert c.job_count == "00000042"


def test_other_numeric_ids_become_text(mod):
    c = _make_component(mod, variant_name=1001, target_server=42)
    assert c.variant_name == "1001" and c.target_server == "42"


def test_schema_json_lists_every_model_field(mod):
    schema = json.loads((pathlib.Path(__file__).parents[1] / "schema.json").read_text(encoding="utf-8"))
    missing = set(mod.SapJobTriggerAssetComponent.model_fields) - set(schema["attributes"])
    assert not missing, f"schema.json is missing {sorted(missing)}"
    assert schema["attributes"]["job_count_selector"]["enum"] == ["first_scheduled", "last_scheduled", "first", "last"]
    assert schema["attributes"]["steps"]["type"] == "array"
