"""Shared dlt-ingestion contract options: pool, write_disposition, asset_shape, row filter, hashing/exclude/
max_rows, backfill policy, column lineage. Only `dlt.pipeline(...)` is faked (its `.run()` never iterates the
resources, so no HTTP request is made); the SQL query-back returns a fixed frame."""
from contextlib import contextmanager

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
CLS = getattr(mod, "ChatgptEnterpriseIngestionComponent")
ENV = "COMPLIANCE_API_KEY"
BASE = dict(asset_name="chatgpt_logs", principal_id="f7f33107-5fb9-4ee1-8922-3eae76b5b5a0", compliance_api_key_env_var="COMPLIANCE_API_KEY", start_date="2026-11-01T00:00:00Z")
FRAME = pd.DataFrame({"id": [1, 2, 3], "created_at": ["2024-01-02T10:00:00Z", "2024-01-02T20:00:00Z", "2024-01-03T10:00:00Z"],
                      "email": ["a@x", "b@x", "c@x"]})


class _Cursor:
    def df(self):
        return FRAME.copy()


class _Sql:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    @contextmanager
    def execute_query(self, sql):
        self.queries.append(sql)
        yield _Cursor()


class _Pipeline:
    def __init__(self):
        self.runs = []
        self.queries = []

    def run(self, source, **kwargs):
        self.runs.append((source, kwargs))
        return "fake-load-info"

    def sql_client(self):
        sql = _Sql()
        sql.queries = self.queries
        return sql


@pytest.fixture()
def pipe(monkeypatch):
    monkeypatch.setenv(ENV, "fake-key")  # not a real credential
    p = _Pipeline()
    monkeypatch.setattr(mod.dlt, "pipeline", lambda **kw: p)
    return p


def _defs(**overrides):
    return CLS(**{**BASE, **overrides}).build_defs(context=None)


def _run(selection=None, partition_key=None, **overrides):
    defs = _defs(**overrides)
    return dg.materialize(list(defs.assets), resources={"io_manager": dg.InMemoryIOManager()},
                          selection=selection, partition_key=partition_key), defs


@pytest.mark.parametrize("shape", ["single", "multi_asset"])
def test_pool_reaches_the_asset_definition(shape):
    assets = list(_defs(pool="ingest_pool", asset_shape=shape).assets)
    assert assets and all(a.op.pool == "ingest_pool" for a in assets)
    assert all(a.op.pool is None for a in _defs(asset_shape=shape).assets)


def test_write_disposition_set_reaches_every_pipeline_run(pipe):
    assert _run(write_disposition="merge")[0].success
    assert pipe.runs and all(kw == {"write_disposition": "merge"} for _, kw in pipe.runs)


def test_write_disposition_unset_passes_nothing(pipe):
    assert _run()[0].success
    assert pipe.runs and all(kw == {} for _, kw in pipe.runs)


def test_write_disposition_rejects_unknown_value():
    with pytest.raises(Exception):
        CLS(**{**BASE, "write_disposition": "upsert"})


def test_partition_date_column_filters_rows_to_the_partition(pipe):
    result, defs = _run(partition_key="2024-01-02", partition_type="daily", partition_start="2024-01-01",
                        partition_date_column="created_at")
    df = result.output_for_node(list(defs.assets)[0].op.name)
    assert list(df["id"]) == [1, 2]


def test_backfill_policy_reaches_the_asset():
    a = list(_defs(partition_type="daily", partition_start="2024-01-01", backfill_policy="single_run").assets)[0]
    assert a.backfill_policy == dg.BackfillPolicy.single_run()
    assert list(_defs(backfill_policy="single_run").assets)[0].backfill_policy is None  # unpartitioned: ignored


def _steps(pipe):
    source = pipe.runs[-1][0]
    return {n: len(r._pipe._steps) for n, r in source.resources.items()}


def test_hash_exclude_and_max_rows_add_a_step_to_every_resource(pipe):
    _run()
    plain = _steps(pipe)
    _run(hash_columns=["email"], hash_salt="s")
    assert all(v == plain[k] + 1 for k, v in _steps(pipe).items())
    _run(exclude_columns=["email"])
    assert all(v == plain[k] + 1 for k, v in _steps(pipe).items())
    _run(max_rows_per_resource=5)
    # dlt caps generator resources; a child (transformer) resource is bounded by its capped parent instead
    gens = [n for n, r in pipe.runs[-1][0].resources.items() if not r.is_transformer]
    assert gens and all(_steps(pipe)[k] == plain[k] + 1 for k in gens)


def test_column_lineage_metadata_is_emitted(pipe):
    result, defs = _run(deps=["raw_src"], column_lineage={"id": ["src_id"]})
    md = result.asset_materializations_for_node(list(defs.assets)[0].op.name)[0].metadata
    assert "dagster/column_lineage" in md


# --- asset_shape --------------------------------------------------------------------


def test_single_shape_returns_the_detail_table_by_default(pipe):
    assert _run()[0].success
    assert pipe.queries == ["SELECT * FROM chatgpt_logs.logs_detail"]


def test_single_shape_returns_the_list_without_detail(pipe):
    assert _run(fetch_log_detail=False)[0].success
    assert pipe.queries == ["SELECT * FROM chatgpt_logs.logs"]


def test_multi_asset_shape_one_asset_per_table():
    keys = {k.to_user_string() for a in _defs(asset_shape="multi_asset").assets for k in a.keys}
    assert keys == {"chatgpt_logs_logs", "chatgpt_logs_logs_detail"}
    keys = {k.to_user_string() for a in _defs(asset_shape="multi_asset", fetch_log_detail=False).assets for k in a.keys}
    assert keys == {"chatgpt_logs_logs"}


def test_multi_asset_subset_loads_and_returns_only_the_selected_table(pipe):
    defs = _defs(asset_shape="multi_asset")
    result = dg.materialize(list(defs.assets), resources={"io_manager": dg.InMemoryIOManager()}, selection=["chatgpt_logs_logs"])
    assert result.success
    assert list(pipe.runs[0][0].selected_resources) == ["logs"]
    assert pipe.queries == ["SELECT * FROM chatgpt_logs.logs"]
