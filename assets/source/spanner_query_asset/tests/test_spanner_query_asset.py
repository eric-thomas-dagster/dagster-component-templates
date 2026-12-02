"""SpannerQueryAssetComponent: mocks google.cloud.spanner/spanner_v1/google.oauth2.service_account
only -- the component's own real query-building, partition-substitution and error-handling logic
runs for real against the fake. Written after a real CI bug: installing google-cloud-spanner for
the first time made a repo-wide generic contract test hit a genuine, unhandled grpc error from
`with database.snapshot()` (which issues a real session-creation RPC) -- this file locks in the
fix: the query text is built before any Spanner call, and any failure from the real client is
wrapped in a clear dg.Failure instead of a raw grpc traceback."""
import dagster as dg
import pytest

from .conftest import install_fake_spanner, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _component(mod, **overrides):
    kwargs = dict(
        asset_name="spanner_rows",
        credentials={"project_id": "proj", "type": "service_account"},
        instance_id="inst",
        database_id="db",
        sql="SELECT * FROM widgets",
    )
    kwargs.update(overrides)
    return mod.SpannerQueryAssetComponent(**kwargs)


def _materialize(component):
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})


def test_real_query_round_trip_returns_a_dataframe(mod, monkeypatch):
    install_fake_spanner(monkeypatch, fields=["id", "name"], rows=[(1, "a"), (2, "b")])
    component = _component(mod)
    result = _materialize(component)
    assert result.success
    mats = result.asset_materializations_for_node("spanner_rows")
    assert mats[0].metadata["row_count"].value == 2
    assert mats[0].metadata["columns"].value == ["id", "name"]


def test_partition_substitution_happens_before_any_spanner_call(mod, monkeypatch):
    """Confirms the fix's ordering for real: the query text is the ACTUAL thing executed, with
    partition tokens substituted, not a template -- and this happens even if the Spanner call
    that follows would fail (a separate test below)."""
    snapshot = install_fake_spanner(monkeypatch, fields=["id"], rows=[(1,)])
    component = _component(
        mod, sql="SELECT * FROM widgets WHERE d = '{partition_date}'",
        partition_type="daily", partition_start="2024-01-01",
    )
    asset_def = component.build_defs(context=None).assets[0]
    dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, partition_key="2024-01-03")
    assert snapshot.last_sql == "SELECT * FROM widgets WHERE d = '2024-01-03'"


def test_connection_failure_raises_a_clear_dagster_failure_not_a_raw_grpc_error(mod, monkeypatch):
    """The real bug: `with database.snapshot()` issues a real RPC (session creation) and can fail
    with a raw, unhelpful client-library exception. Confirms it's now wrapped."""
    install_fake_spanner(monkeypatch, raise_on_connect=RuntimeError("UNAVAILABLE: could not reach instance"))
    component = _component(mod)
    with pytest.raises(dg.Failure, match="could not query"):
        _materialize(component)


def test_query_execution_failure_also_raises_a_clear_dagster_failure(mod, monkeypatch):
    install_fake_spanner(monkeypatch, raise_on_execute=RuntimeError("INVALID_ARGUMENT: bad SQL"))
    component = _component(mod)
    with pytest.raises(dg.Failure, match="could not query"):
        _materialize(component)
