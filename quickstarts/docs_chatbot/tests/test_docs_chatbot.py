"""Every YAML in defs/ loads into its real component, and together they form one valid Definitions:
asset keys line up (pages -> chunks -> graph -> eval, answer -> reply), the sensor and schedule select
real assets, and the agent's MCP servers / the eval's search resource exist. No network, no API keys."""
import importlib.util
import json
from pathlib import Path

import dagster as dg
import pytest
import yaml

HERE = Path(__file__).resolve().parents[1]
ROOT = HERE.parents[1]
REGISTRY = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))
PATHS = {c["component_type"].split(".")[-1]: c["path"] for c in REGISTRY["components"]}


def _load(doc):
    cls_name = doc["type"].split(".")[-1]
    path = ROOT / PATHS[cls_name] / "component.py"
    spec = importlib.util.spec_from_file_location(f"docs_chatbot_{cls_name}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return getattr(mod, cls_name)(**doc["attributes"])


@pytest.fixture(scope="module")
def defs():
    parts = []
    for f in sorted((HERE / "defs").glob("*.yaml")):
        parts.append(_load(yaml.safe_load(f.read_text(encoding="utf-8"))).build_defs(None))
    return dg.Definitions.merge(*parts)


def test_definitions_resolve(defs):
    repo = defs.get_repository_def()  # raises on unknown selections, missing resources, duplicate keys
    keys = {k.to_user_string() for k in repo.asset_graph.get_all_asset_keys()}
    for k in ["docs_pages", "docs_kb_chunks", "docs_kg", "docs_bot_answer", "docs_bot_reply", "docs_kb_eval"]:
        assert k in keys, (k, sorted(keys))
    assert repo.has_sensor_def("dagster_docs_bot")
    assert repo.has_schedule_def("docs_chatbot_weekly_refresh")


def test_lineage(defs):
    g = defs.get_repository_def().asset_graph
    up = lambda k: {p.to_user_string() for p in g.get(dg.AssetKey.from_user_string(k)).parent_keys}  # noqa: E731
    assert "docs_pages" in up("docs_kb_chunks")
    assert "docs_kb_chunks" in up("docs_kg")
    assert "docs_bot_answer" in up("docs_bot_reply")


def test_search_and_chat_resources(defs):
    res = defs.get_repository_def().get_top_level_resources()
    for k in ["docs_search", "docs_search_mcp", "slack_chat_mcp"]:
        assert k in res, sorted(res)
