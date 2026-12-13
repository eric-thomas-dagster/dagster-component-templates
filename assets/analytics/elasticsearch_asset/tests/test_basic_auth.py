"""username_env_var / password_env_var: HTTP basic auth (fake elasticsearch module)."""
import sys
import types

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


@pytest.fixture
def clients(monkeypatch):
    made = []
    es_mod = types.ModuleType("elasticsearch")

    def _es(*a, **kw):
        made.append(kw)
        return object()

    es_mod.Elasticsearch = _es
    helpers = types.ModuleType("elasticsearch.helpers")
    helpers.bulk = lambda es, actions, chunk_size=500, raise_on_error=True: (len(list(actions)), [])
    es_mod.helpers = helpers
    monkeypatch.setitem(sys.modules, "elasticsearch", es_mod)
    monkeypatch.setitem(sys.modules, "elasticsearch.helpers", helpers)
    monkeypatch.setenv("ES_URL", "http://localhost:9200")
    return made


def _run(mod, **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"id": [1]})

    comp = mod.ElasticsearchAssetComponent(asset_name="out", elasticsearch_url_env_var="ES_URL", index_name="idx",
                                           upstream_asset_key="src", **kw)
    return dg.materialize([src, *comp.build_defs(context=None).assets], resources={"io_manager": dg.InMemoryIOManager()},
                          raise_on_error=False)


def test_basic_auth_from_env_vars(mod, clients, monkeypatch):
    monkeypatch.setenv("ES_USER", "elastic")
    monkeypatch.setenv("ES_PASS", "pw")
    assert _run(mod, username_env_var="ES_USER", password_env_var="ES_PASS").success
    assert clients[0]["basic_auth"] == ("elastic", "pw") and clients[0]["hosts"] == ["http://localhost:9200"]


def test_no_auth_by_default(mod, clients):
    assert _run(mod).success
    assert "basic_auth" not in clients[0] and "api_key" not in clients[0]


def test_unset_env_var_fails(mod, clients, monkeypatch):
    monkeypatch.delenv("ES_USER", raising=False)
    monkeypatch.setenv("ES_PASS", "pw")
    assert not _run(mod, username_env_var="ES_USER", password_env_var="ES_PASS").success


def test_pair_required(mod):
    with pytest.raises(Exception, match="together"):
        mod.ElasticsearchAssetComponent(asset_name="out", elasticsearch_url_env_var="ES_URL", index_name="idx",
                                        username_env_var="ES_USER")
