"""Shared dlt-ingestion contract options: pool, write_disposition, asset_shape, row filter, hashing/exclude/
max_rows, backfill policy, column lineage. Only `dlt.pipeline(...)` is faked (its `.run()` never iterates the
resources, so no HTTP request is made); the SQL query-back returns a fixed frame."""
from contextlib import contextmanager

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

mod = load_component_module()
CLS = getattr(mod, "AnthropicUsageIngestionComponent")
ENV = "ANTHROPIC_ADMIN_API_KEY"
BASE = dict(asset_name="anthropic_usage", admin_api_key_env_var="ANTHROPIC_ADMIN_API_KEY", starting_at="2026-11-01T00:00:00Z")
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


# --- resources / asset_shape -------------------------------------------------------


def test_default_loads_only_report_type_and_returns_it_as_is(pipe):
    result, defs = _run()
    assert len(pipe.runs) == 1 and list(pipe.runs[0][0].resources) == ["usage"]
    df = result.output_for_node(list(defs.assets)[0].op.name)
    assert "_resource_type" not in df.columns


def test_resources_single_shape_unions_reports_with_resource_type(pipe):
    result, defs = _run(resources="usage,claude_code")
    assert [list(s.resources) for s, _ in pipe.runs] == [["usage"], ["claude_code"]]
    df = result.output_for_node(list(defs.assets)[0].op.name)
    assert sorted(set(df["_resource_type"])) == ["claude_code", "usage"] and len(df) == 6


def test_mixed_resources_send_claude_code_its_date_part(monkeypatch, pipe):
    import dlt.sources.rest_api as rest_api_mod

    configs = []
    real = rest_api_mod.rest_api_source
    monkeypatch.setattr(rest_api_mod, "rest_api_source", lambda c, *a, **k: (configs.append(c), real(c, *a, **k))[1])
    _run(resources="usage,claude_code")
    params = {c["resources"][0]["name"]: c["resources"][0]["endpoint"]["params"] for c in configs}
    assert params["usage"]["starting_at"] == "2026-11-01T00:00:00Z"
    assert params["claude_code"]["starting_at"] == "2026-11-01"


def test_multi_asset_shape_one_asset_per_report_and_subset_runs_only_selected(pipe):
    defs = _defs(resources="usage,cost", asset_shape="multi_asset")
    keys = {k.to_user_string() for a in defs.assets for k in a.keys}
    assert keys == {"anthropic_usage_usage", "anthropic_usage_cost"}
    result = dg.materialize(list(defs.assets), resources={"io_manager": dg.InMemoryIOManager()}, selection=["anthropic_usage_cost"])
    assert result.success
    assert [list(s.resources) for s, _ in pipe.runs] == [["cost"]]


def test_unknown_resource_is_rejected():
    with pytest.raises(Exception, match="unknown report type"):
        CLS(**{**BASE, "resources": "usage,bogus"})
