"""Every component's schema.json documents its fields (the Designer renders its form from it)."""
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def _schemas():
    return sorted(ROOT.glob("*/*/schema.json"))


NO_FIELDS = {"integrations/dbt_state_reuse_patch"}  # a patch with nothing to configure


def test_no_schema_has_an_empty_attributes_block():
    empty = []
    for f in _schemas():
        data = json.loads(f.read_text(encoding="utf-8"))
        attrs = data.get("attributes", data.get("properties"))
        if attrs is not None and not attrs and f.parent.relative_to(ROOT).as_posix() not in NO_FIELDS:
            empty.append(str(f.parent.relative_to(ROOT)))
    assert empty == [], empty


def test_mlflow_model_inference_documents_every_field():
    folder = ROOT / "assets/ai/mlflow_model_inference"
    spec = importlib.util.spec_from_file_location("mlf", folder / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    documented = set(json.loads((folder / "schema.json").read_text(encoding="utf-8"))["attributes"])
    assert set(mod.MLflowModelInferenceComponent.model_fields) <= documented


def test_settings_that_go_by_another_name_are_documented():
    """`model_id: str = Field(alias="model")` is written as `model`: without it in schema.json no form can offer it."""
    import ast
    missing = []
    for c in json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))["components"]:
        source, schema = ROOT / c["path"] / "component.py", ROOT / c["path"] / "schema.json"
        if not (source.exists() and schema.exists()):
            continue
        text = source.read_text(encoding="utf-8")
        if "alias=" not in text:
            continue
        documented = json.loads(schema.read_text(encoding="utf-8")).get("attributes") or {}
        name = c["component_type"].rsplit(".", 1)[-1]
        for cls in (n for n in ast.walk(ast.parse(text)) if isinstance(n, ast.ClassDef) and n.name == name):
            for field in (n for n in cls.body if isinstance(n, ast.AnnAssign) and isinstance(n.value, ast.Call)):
                alias = next((ast.literal_eval(k.value) for k in field.value.keywords if k.arg == "alias"), None)
                if alias and alias not in documented and field.target.id not in documented:
                    missing.append(f"{c['id']}.{alias}")
    assert missing == []
