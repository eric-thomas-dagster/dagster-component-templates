"""schema.json's form rules stay in step with the fields they name: every x-dagster-visible-when points at a real
sibling field and real values of it, maps are typed, and protection.signin has VercelSignIn's fields."""
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SINKS = ROOT.parent


def _schema(name):
    return json.loads((SINKS / name / "schema.json").read_text(encoding="utf-8"))


def _rules(field_schema):
    rule = field_schema.get("x-dagster-visible-when")
    if rule is None:
        return []
    return rule if isinstance(rule, list) else [rule]


def _check_object(fields, where):
    """Each rule names a sibling in the same object, and each listed value is one that sibling can take."""
    for name, fs in fields.items():
        for rule in _rules(fs):
            trigger = fields.get(rule["field"])
            assert trigger is not None, f"{where}.{name}: x-dagster-visible-when names unknown field {rule['field']!r}"
            assert rule["values"], f"{where}.{name}: x-dagster-visible-when lists no values"
            if "enum" in trigger:
                bad = [v for v in rule["values"] if v not in trigger["enum"]]
                assert not bad, f"{where}.{name}: {bad} not in {rule['field']}'s enum"
            elif trigger.get("type") == "boolean":
                assert all(isinstance(v, bool) for v in rule["values"]), f"{where}.{name}: boolean trigger needs true/false"
        if isinstance(fs.get("properties"), dict):
            _check_object(fs["properties"], f"{where}.{name}")


@pytest.mark.parametrize("name", ["static_site_publish", "static_site"])
def test_visible_when_rules_name_real_fields_and_values(name):
    _check_object(_schema(name)["attributes"], name)


def test_target_specific_fields_are_gated_by_target():
    attrs = _schema("static_site_publish")["attributes"]
    always = {"asset_name", "upstream_asset_key", "source_dir", "hosting_resource_key", "public_url", "dry_run", "group_name", "description", "target"}
    ungated = sorted(n for n, fs in attrs.items() if n not in always and not _rules(fs))
    assert not ungated, f"fields with no x-dagster-visible-when: {ungated}"


def test_protection_mode_fields(mod):
    protection = _schema("static_site_publish")["attributes"]["protection"]["properties"]
    assert set(protection["mode"]["enum"]) == {m for modes in mod.PROTECTION_MODES.values() for m in modes}
    assert set(protection) == set(mod.SiteProtection.model_fields)
    assert set(protection["signin"]["properties"]) == set(mod.VercelSignIn.model_fields)


def test_maps_are_string_maps():
    attrs = _schema("static_site_publish")["attributes"]
    for name in ("function_env", "vercel_env", "notion_page_map"):
        assert attrs[name]["additionalProperties"] == {"type": "string"}
