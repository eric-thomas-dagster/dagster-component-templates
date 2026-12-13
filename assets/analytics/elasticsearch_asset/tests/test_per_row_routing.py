"""index_column / op_type_column: per-row target index and bulk op (fake elasticsearch module)."""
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
def indexed(monkeypatch):
    out = []
    es_mod = types.ModuleType("elasticsearch")
    es_mod.Elasticsearch = lambda *a, **kw: object()
    helpers = types.ModuleType("elasticsearch.helpers")

    def bulk(es, actions, chunk_size=500, raise_on_error=True):
        acts = list(actions)
        out.extend(acts)
        return len(acts), []

    helpers.bulk = bulk
    es_mod.helpers = helpers
    monkeypatch.setitem(sys.modules, "elasticsearch", es_mod)
    monkeypatch.setitem(sys.modules, "elasticsearch.helpers", helpers)
    monkeypatch.setenv("ES_URL", "http://localhost:9200")
    return out


def _run(mod, frame, **kw):
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return frame

    comp = mod.ElasticsearchAssetComponent(asset_name="out", elasticsearch_url_env_var="ES_URL", index_name="default_idx",
                                           upstream_asset_key="src", **kw)
    return dg.materialize([src, *comp.build_defs(context=None).assets], resources={"io_manager": dg.InMemoryIOManager()})


def test_per_row_index_and_op_type(mod, indexed):
    frame = pd.DataFrame({
        "id": [1, 2, 3, 4, 5],
        "name": ["a", "b", "c", "d", "e"],
        "idx": ["logs-eu", None, "logs-us", "logs-eu", ""],
        "op": ["index", "DELETE", "update", 4, None],
    })
    assert _run(mod, frame, id_field="id", index_column="idx", op_type_column="op").success
    assert [a["_index"] for a in indexed] == ["logs-eu", "default_idx", "logs-us", "logs-eu", "default_idx"]
    a1, a2, a3, a4, a5 = indexed
    assert a1 == {"_index": "logs-eu", "_id": "1", "_source": {"id": 1, "name": "a"}}
    assert a2 == {"_index": "default_idx", "_id": "2", "_op_type": "delete"}
    assert a3["_op_type"] == "update" and a3["doc"] == {"id": 3, "name": "c"} and "doc_as_upsert" not in a3
    assert a4["_op_type"] == "update" and a4["doc_as_upsert"] is True
    assert "_op_type" not in a5 and a5["_source"] == {"id": 5, "name": "e"}


def test_streamsets_codes_and_create(mod, indexed):
    frame = pd.DataFrame({"id": [1, 2], "op": [1, 2]})
    assert _run(mod, frame, id_field="id", op_type_column="op", drop_routing_columns=False).success
    assert indexed[0]["_op_type"] == "create" and indexed[0]["_source"] == {"id": 1, "op": 1}
    assert indexed[1]["_op_type"] == "delete"


def test_default_behaviour_unchanged(mod, indexed):
    assert _run(mod, pd.DataFrame({"id": [1], "x": ["y"]})).success
    assert indexed == [{"_index": "default_idx", "_source": {"id": 1, "x": "y"}}]


def test_delete_without_id_field_fails(mod, indexed):
    with pytest.raises(Exception, match="needs id_field"):
        _run(mod, pd.DataFrame({"x": [1]}), default_op_type="delete")
