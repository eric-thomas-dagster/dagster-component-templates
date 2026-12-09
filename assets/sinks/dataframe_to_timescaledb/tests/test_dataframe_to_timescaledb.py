"""DataframeToTimescaleDBComponent -- real reported roadmap item: writes via to_sql() then
auto-converts the destination table to a hypertable via the TimescaleDBResource's own
create_hypertable() (idempotent, so it's safe on every write, not just the first)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import FakeTimescaleDBResource, install_fake_to_sql, load_component_module

DF = pd.DataFrame({"ts": [1, 2, 3], "v": ["a", "b", "c"]})


@pytest.fixture()
def mod():
    return load_component_module()


def _up():
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return DF.copy()
    return src


def _comp(mod, **kw):
    defaults = dict(asset_name="to_ts", upstream_asset_key="src", resource_key="ts", table="events", time_column="ts")
    defaults.update(kw)
    return mod.DataframeToTimescaleDBComponent(**defaults)


def test_writes_then_converts_to_hypertable(mod, monkeypatch):
    to_sql_calls = install_fake_to_sql(monkeypatch)
    resource = FakeTimescaleDBResource(engine="the-engine")
    sink = _comp(mod).build_defs(None).assets[0]
    assert sink.required_resource_keys - {"io_manager"} == {"ts"}

    result = dg.materialize([_up(), sink], resources={"ts": resource})
    assert result.success

    (write,) = to_sql_calls
    assert write["name"] == "events"
    assert write["con"] == "the-engine"
    assert write["if_exists"] == "append"
    assert write["index"] is False
    pd.testing.assert_frame_equal(write["df"], DF)

    (ht,) = resource.hypertable_calls
    assert ht == {"table": "events", "time_column": "ts"}

    md = result.asset_materializations_for_node("to_ts")[0].metadata
    assert md["row_count"].value == 3
    assert md["timescaledb_table"].value == "events"
    assert md["timescaledb_time_column"].value == "ts"


def test_create_hypertable_runs_even_with_if_exists_replace(mod, monkeypatch):
    """if_exists='replace' recreates the table as a plain table every run -- create_hypertable()
    must still run afterward so it's converted back, not skipped as 'already done once'."""
    install_fake_to_sql(monkeypatch)
    resource = FakeTimescaleDBResource()
    sink = _comp(mod, if_exists="replace").build_defs(None).assets[0]

    dg.materialize([_up(), sink], resources={"ts": resource})
    dg.materialize([_up(), sink], resources={"ts": resource})

    assert len(resource.hypertable_calls) == 2  # called on every single run, not just the first


def test_unregistered_resource_key_fails_loudly(mod, monkeypatch):
    install_fake_to_sql(monkeypatch)
    sink = _comp(mod, resource_key="missing_key").build_defs(None).assets[0]
    with pytest.raises(Exception, match="missing_key"):
        dg.materialize([_up(), sink])
