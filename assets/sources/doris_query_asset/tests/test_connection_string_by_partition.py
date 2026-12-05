"""Tests for `connection_string_by_partition` / `partition_static_dimension`, ported from
`assets/ingestion/dlt_load_collection`'s own identically-shaped fields (same real customer
gap: N parallel site databases, same schema, selected by a partition dimension).

`partition_static_dimension` matches ONE dimension of a MultiPartitionsDefinition key
(e.g. 'site') -- a run's partition key for a multi-axis partitions_def is a combined string
like '2024-01-01|dc_01', so routing on the bare dimension value needs `keys_by_dimension`,
not the whole key. `connection_string_by_partition` then routes that dimension's value to
one of several connection-string env vars, falling back to `connection_string_env_var` /
the inline host_env_var fields for an unmapped value.

Only `sqlalchemy.create_engine` is faked to return a real in-memory SQLite engine (this
repo's "mock only the paid/network call" convention) -- `DorisQueryAssetComponent` itself
and `dg.materialize` run for real.
"""
import dagster as dg
import pytest
import sqlalchemy

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


SITE_PARTITIONS = [
    {"name": "date", "type": "daily", "start": "2024-01-01"},
    {"name": "site", "type": "static", "values": "dc_01,dc_02"},
]


def _comp(mod, **kw):
    return mod.DorisQueryAssetComponent(asset_name="doris_q", query="SELECT 1 AS id", **kw)


# ── _resolve_connection_string: routes a partition dimension to one of N connections ──

def test_resolve_connection_string_routes_env_var_by_partition_value(mod, monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "mysql+pymysql://u:p@dc01:9030/db")
    monkeypatch.setenv("SITE_DC02_URL", "mysql+pymysql://u:p@dc02:9030/db")
    component = _comp(
        mod,
        connection_string_by_partition={
            "dimension": "site",
            "values": {"dc_01": "SITE_DC01_URL", "dc_02": "SITE_DC02_URL"},
        },
        partition_dimensions=SITE_PARTITIONS,
        partition_static_dimension="site",
    )

    class _Ctx:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"})

    assert component._resolve_connection_string(_Ctx()) == "mysql+pymysql://u:p@dc01:9030/db"

    class _Ctx2:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_02"})

    assert component._resolve_connection_string(_Ctx2()) == "mysql+pymysql://u:p@dc02:9030/db"


def test_resolve_connection_string_falls_back_for_an_unmapped_partition_value(mod, monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "mysql+pymysql://u:p@dc01:9030/db")
    monkeypatch.setenv("DORIS_FALLBACK_URL", "mysql+pymysql://u:p@fallback:9030/db")

    class _Log:
        def warning(self, msg):
            pass

    component = _comp(
        mod,
        connection_string_env_var="DORIS_FALLBACK_URL",
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "SITE_DC01_URL"}},
        partition_dimensions=SITE_PARTITIONS,
        partition_static_dimension="site",
    )

    class _Ctx:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_03"})
        log = _Log()

    assert component._resolve_connection_string(_Ctx()) == "mysql+pymysql://u:p@fallback:9030/db"


def test_resolve_connection_string_returns_none_when_unmapped_and_no_fallback(mod, monkeypatch):
    for k in ("DORIS_FE_HOST", "DORIS_USER", "DORIS_PASSWORD"):
        monkeypatch.delenv(k, raising=False)
    component = _comp(
        mod,
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "SITE_DC01_URL"}},
        partition_dimensions=SITE_PARTITIONS,
        partition_static_dimension="site",
    )

    class _Log:
        def warning(self, msg):
            pass

    class _Ctx:
        has_partition_key = True
        partition_key = dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_03"})
        log = _Log()

    assert component._resolve_connection_string(_Ctx()) is None


def test_materialize_routes_connection_per_site_partition(mod, monkeypatch):
    monkeypatch.setenv("SITE_DC01_URL", "sqlite:///:memory:")

    real_create_engine = sqlalchemy.create_engine
    captured = {}

    def fake_create_engine(conn_str, *a, **kw):
        captured["conn_str"] = conn_str
        return real_create_engine("sqlite:///:memory:")

    monkeypatch.setattr(sqlalchemy, "create_engine", fake_create_engine)

    component = _comp(
        mod,
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "SITE_DC01_URL"}},
        partition_dimensions=SITE_PARTITIONS,
        partition_static_dimension="site",
    )
    asset_def = component.build_defs(None).assets[0]
    result = dg.materialize(
        [asset_def],
        partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        raise_on_error=True,
    )
    assert result.success
    assert captured["conn_str"] == "sqlite:///:memory:"


# ── Validation ────────────────────────────────────────────────────────────

def test_connection_string_by_partition_requires_dimension_key(mod):
    component = _comp(mod, connection_string_by_partition={"values": {"dc_01": "X"}})
    with pytest.raises(ValueError, match="requires a 'dimension' key"):
        component.build_defs(None)


def test_connection_string_by_partition_requires_values_key(mod):
    component = _comp(mod, connection_string_by_partition={"dimension": "site"})
    with pytest.raises(ValueError, match="requires a 'values' mapping"):
        component.build_defs(None)


def test_connection_string_by_partition_requires_partition_static_dimension(mod):
    component = _comp(
        mod, connection_string_by_partition={"dimension": "site", "values": {"dc_01": "X"}}
    )
    with pytest.raises(ValueError, match="requires partition_static_dimension"):
        component.build_defs(None)


def test_connection_string_by_partition_rejects_mismatched_dimension(mod):
    component = _comp(
        mod,
        connection_string_by_partition={"dimension": "site", "values": {"dc_01": "X"}},
        partition_static_dimension="region",
    )
    with pytest.raises(ValueError, match="must match connection_string_by_partition.dimension"):
        component.build_defs(None)
