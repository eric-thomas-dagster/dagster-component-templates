"""field_index.json: every component's YAML field names, so registry UIs can search by field."""
import json
import pathlib

import generate_manifest as g

ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_build_field_index_lists_schema_attributes(tmp_path):
    comp = tmp_path / "my_comp"
    comp.mkdir()
    (comp / "schema.json").write_text(json.dumps({"attributes": {"b_field": {}, "a_field": {}}}), encoding="utf-8")
    bad = tmp_path / "broken"
    bad.mkdir()
    (bad / "schema.json").write_text("{not json", encoding="utf-8")
    idx = g.build_field_index([comp, bad])
    assert idx["components"] == {"my_comp": ["a_field", "b_field"]}


def test_committed_field_index_has_known_fields():
    idx = json.loads((ROOT / "field_index.json").read_text(encoding="utf-8"))
    assert "run_window_only_on" in idx["components"]["sql_asset"]
    assert len(idx["components"]) > 1000


def test_field_index_says_which_connections_a_component_accepts(tmp_path):
    comp = tmp_path / "my_comp"
    comp.mkdir()
    (comp / "schema.json").write_text(json.dumps({"attributes": {
        "resource_key": {"x-dagster-resource-type": ["ServiceLoginResource"], "x-dagster-resource-service": "PayPal"}, "x": {}}}), encoding="utf-8")
    assert g.build_field_index([comp])["connections"] == {
        "my_comp": [{"field": "resource_key", "types": ["ServiceLoginResource"], "service": "PayPal"}]}
