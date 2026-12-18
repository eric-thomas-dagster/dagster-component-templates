"""provider='postgres' accepts the SQLAlchemy URL form the receipt store's env var often holds."""
import importlib.util
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load(name):
    spec = importlib.util.spec_from_file_location(f"_kg_{name}", ROOT / name / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.parametrize("component", ["knowledge_graph_builder", "knowledge_graph_search_server"])
@pytest.mark.parametrize("given", [
    "postgresql+psycopg://u:p@h/db?sslmode=require",
    "postgresql+psycopg2://u:p@h/db?sslmode=require",
    "postgres+psycopg://u:p@h/db?sslmode=require",
    "postgresql://u:p@h/db?sslmode=require",
])
def test_pg_graph_url_drops_driver(monkeypatch, component, given):
    mod = _load(component)
    monkeypatch.setenv("KG_TEST_URL", given)
    assert mod._pg_graph_url({"url_env_var": "KG_TEST_URL"}) == "postgresql://u:p@h/db?sslmode=require"
