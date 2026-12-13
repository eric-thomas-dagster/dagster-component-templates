"""on_window_closed (skip_downstream | continue), run through real materializations with a downstream
asset. Before 0.10.230 a closed window returned None from a plain @asset, which Dagster recorded as
a materialization (so downstream ran, unlike the documented skip); skip_downstream now really skips."""
import dagster as dg
import pytest

from .conftest import load_component_module

CLOSED = {"run_window": "00:00-24:00 UTC", "run_window_only_on": ["2000-01-01"]}  # never today


@pytest.fixture()
def mod():
    return load_component_module()


class _Exploding:
    """A resource that fails the run if anything touches it: proves no work is done."""

    def __getattr__(self, name):
        if name.startswith("_"):  # Dagster's own introspection of the resource object
            raise AttributeError(name)
        raise AssertionError(f"resource touched: {name}")


def _run(defs, resources=None, *extra):
    return dg.materialize(
        [*defs.assets, *extra],
        resources={"io_manager": dg.InMemoryIOManager(), **(resources or {})}, raise_on_error=False,
    )


def _keys(result):
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}


def _freshness(defs):
    asset_def = list(defs.assets)[0]
    return asset_def.get_asset_spec(next(iter(asset_def.keys))).freshness_policy


def _assert_continue(result, key):
    assert result.success, [e.message for e in result.all_events if e.is_failure]
    assert _keys(result) == {key, "down"}
    md = [e for e in result.get_asset_materialization_events() if e.asset_key.to_user_string() == key][0]
    md = md.event_specific_data.materialization.metadata
    assert md["skipped"].value is True and md["skip_reason"].value == "window_closed"
    assert md["dry_run"].value is False
    return md

import sqlite3


@dg.asset(deps=["x"])
def down():
    return 1


def _comp(mod, tmp_path, monkeypatch, **kw):
    db = tmp_path / "src.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE t (id INTEGER)")
    conn.execute("INSERT INTO t VALUES (1)")
    conn.commit()
    conn.close()
    monkeypatch.setenv("OWC_TEST_DB_URL", f"sqlite:///{db}")
    return mod.SqlToFileAssetComponent(
        asset_key="x", database_url_env_var="OWC_TEST_DB_URL", query="SELECT * FROM t",
        sink_path=str(tmp_path / "out.csv"), sink_format="csv", **kw,
    )


def test_default_skip_downstream_skips_the_asset_and_its_downstream(mod, tmp_path, monkeypatch):
    result = _run(_comp(mod, tmp_path, monkeypatch, **CLOSED).build_defs(None), None, down)
    assert result.success and _keys(result) == set()
    assert not (tmp_path / "out.csv").exists()


def test_continue_materializes_writes_no_file_and_downstream_runs(mod, tmp_path, monkeypatch):
    comp = _comp(mod, tmp_path, monkeypatch, on_window_closed="continue", **CLOSED)
    _assert_continue(_run(comp.build_defs(None), None, down), "x")
    assert not (tmp_path / "out.csv").exists()


def test_no_window_still_writes_and_the_output_stays_required(mod, tmp_path, monkeypatch):
    comp = _comp(mod, tmp_path, monkeypatch)
    defs = comp.build_defs(None)
    assert list(defs.assets)[0].op.outs["result"].is_required
    result = _run(defs, None, down)
    assert result.success and _keys(result) == {"x", "down"}
    assert (tmp_path / "out.csv").exists()
