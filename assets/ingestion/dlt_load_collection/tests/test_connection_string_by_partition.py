"""Tests for a real registry gap confirmed in a customer demo report
(component-feedback/2026-12-03-witron-odc-witool-site-kpis.md section 1):

ODC-style use cases need many tables from many SITE databases (same schema
at each site) as assets partitioned by date x site, where the SITE
partition dimension selects which database to read. Before this fix,
`dlt_load_collection` had no way to route a partition dimension to one of
several connection strings (would need N component instances), and its
shared `_filter_df_to_partition` helper compared a single-column value
(e.g. 'dc_01') against the WHOLE combined multi-partition key (e.g.
'2024-01-01|dc_01'), which can never match.

Two additive fields close this:
  - `partition_static_dimension`: matches ONE dimension of a
    MultiPartitionsDefinition key instead of the whole combined key.
  - `connection_string_by_partition`: routes a partition dimension's value
    to one of several env-var-held connection strings.

Only `dlt.pipeline(...)` is faked (this repo's "mock only the paid call"
convention, same as conftest.py's own docstring) -- `sql_table(...)` itself
is real dlt, never faked.
"""
import dagster as dg
import pandas as pd
import pytest

from .conftest import install_fake_dlt, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


SITE_PARTITIONS = [
    {"name": "date", "type": "daily", "start": "2024-01-01"},
    {"name": "site", "type": "static", "values": "dc_01,dc_02"},
]


# ── partition_static_dimension: matches one dimension of a MultiPartitionKey ──

def test_filter_df_to_partition_matches_one_dimension_not_the_whole_key(mod):
    df = pd.DataFrame({"site": ["dc_01", "dc_01", "dc_02"], "value": [1, 2, 3]})

    class _Ctx:
        has_partition_key = True
        has_partition_key_range = False
        partition_keys = [dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"})]

    # Without partition_static_dimension: the combined key string never matches a bare site value.
    result_no_dim = mod._filter_df_to_partition(df, _Ctx(), None, "site", None)
    assert len(result_no_dim) == 0

    # With it: matches just the 'site' dimension's value.
    result_with_dim = mod._filter_df_to_partition(df, _Ctx(), None, "site", "site")
    assert set(result_with_dim["value"]) == {1, 2}


def test_materialize_with_multi_partition_key_filters_to_the_right_site(mod, monkeypatch):
    install_fake_dlt(monkeypatch, mod, table_rows={
        "readings": pd.DataFrame({"site": ["dc_01", "dc_01", "dc_02"], "value": [1, 2, 3]}),
    })
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database",
        connection_string="sqlite:///:memory:",
        sql_resources=[{"name": "readings"}],
        partition_dimensions=SITE_PARTITIONS,
        partition_static_column="site", partition_static_dimension="site",
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize(
        [asset_def],
        partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        resources={"io_manager": dg.InMemoryIOManager()},
        raise_on_error=True,
    )
    assert result.success
    df = result.output_for_node(asset_def.op.name)
    assert set(df["value"]) == {1, 2}


# ── connection_string_by_partition: routes a partition dimension to one of N connections ──

def test_resolve_source_credentials_routes_env_var_by_partition_value(mod, monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "sqlite:///dc01.db")
    monkeypatch.setenv("SITE_DC02_URL", "sqlite:///dc02.db")
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database",
        sql_resources=[{"name": "readings"}],
        connection_string_by_partition={
            "dimension": "site",
            "values": {"dc_01": "SITE_DC01_URL", "dc_02": "SITE_DC02_URL"},
        },
        partition_dimensions=SITE_PARTITIONS,
        partition_static_column="site", partition_static_dimension="site",
    )

    class _Ctx:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"})

    assert component._resolve_source_credentials(_Ctx()) == "sqlite:///dc01.db"

    class _Ctx2:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_02"})

    assert component._resolve_source_credentials(_Ctx2()) == "sqlite:///dc02.db"


def test_resolve_source_credentials_falls_back_for_an_unmapped_partition_value(mod, monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "sqlite:///dc01.db")

    class _Log:
        def warning(self, msg):
            pass

    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database",
        connection_string="sqlite:///fallback.db",
        sql_resources=[{"name": "readings"}],
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "SITE_DC01_URL"}},
        partition_dimensions=SITE_PARTITIONS,
        partition_static_column="site", partition_static_dimension="site",
    )

    class _Ctx:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_03"})
        log = _Log()

    assert component._resolve_source_credentials(_Ctx()) == "sqlite:///fallback.db"


def test_materialize_routes_connection_per_site_partition(mod, monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "sqlite:///:memory:")
    install_fake_dlt(monkeypatch, mod, table_rows={"readings": pd.DataFrame({"site": ["dc_01"], "value": [1]})})
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database",
        sql_resources=[{"name": "readings"}],
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "SITE_DC01_URL"}},
        partition_dimensions=SITE_PARTITIONS,
        partition_static_column="site", partition_static_dimension="site",
    )
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize(
        [asset_def],
        partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        resources={"io_manager": dg.InMemoryIOManager()},
        raise_on_error=True,
    )
    assert result.success


# ── Validation ────────────────────────────────────────────────────────────

def test_connection_string_by_partition_requires_dimension_key(mod):
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database", sql_resources=[{"name": "readings"}],
        connection_string_by_partition={"values": {"dc_01": "X"}},
    )
    with pytest.raises(ValueError, match="requires a 'dimension' key"):
        component.build_defs(context=None)


def test_connection_string_by_partition_requires_values_key(mod):
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database", sql_resources=[{"name": "readings"}],
        connection_string_by_partition={"dimension": "site"},
    )
    with pytest.raises(ValueError, match="requires a 'values' mapping"):
        component.build_defs(context=None)


def test_connection_string_by_partition_requires_partition_static_dimension(mod):
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database", sql_resources=[{"name": "readings"}],
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "X"}},
    )
    with pytest.raises(ValueError, match="requires partition_static_dimension"):
        component.build_defs(context=None)


def test_connection_string_by_partition_rejects_mismatched_dimension(mod):
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database", sql_resources=[{"name": "readings"}],
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "X"}},
        partition_static_dimension="region",
    )
    with pytest.raises(ValueError, match="must match connection_string_by_partition.dimension"):
        component.build_defs(context=None)


def test_connection_string_by_partition_alone_satisfies_the_sql_database_connection_requirement(mod):
    """connection_string_by_partition counts as 'some connection source configured',
    same as connection_string/connection_string_env_var, for the source_type='sql_database'
    required-field check."""
    component = mod.DltYamlSourceComponent(
        asset_name="a", source_type="sql_database", sql_resources=[{"name": "readings"}],
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "X"}},
        partition_static_dimension="site",
    )
    component.build_defs(context=None)  # must not raise
