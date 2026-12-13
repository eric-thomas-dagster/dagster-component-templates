"""on_window_closed (skip_downstream | continue) and freshness_max_lag_minutes / freshness_cron, run
through real materializations with a downstream asset."""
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


@dg.asset(deps=["s"])
def down():
    return 1


def _comp(mod, **kw):
    return mod.SqlAssetComponent(asset_key="s", resource_key="db", sql="DELETE FROM t", **kw)


def test_default_skip_downstream_skips_the_asset_and_its_downstream(mod):
    result = _run(_comp(mod, **CLOSED).build_defs(None), {"db": _Exploding()}, down)
    assert result.success and _keys(result) == set()


def test_continue_materializes_runs_no_sql_and_downstream_runs(mod):
    result = _run(_comp(mod, on_window_closed="continue", **CLOSED).build_defs(None), {"db": _Exploding()}, down)
    _assert_continue(result, "s")


def test_continue_with_expose_rows_as_output_hands_downstream_an_empty_row_list(mod):
    seen = {}

    @dg.asset(ins={"rows": dg.AssetIn(key="s")})
    def consumer(rows):
        seen["rows"] = rows

    comp = _comp(mod, on_window_closed="continue", expose_rows_as_output=True, fetch_last_statement_rows=True, **CLOSED)
    result = _run(comp.build_defs(None), {"db": _Exploding()}, consumer)
    assert result.success and seen["rows"] == []


def test_freshness_fields_set_the_policy(mod):
    assert _freshness(_comp(mod).build_defs(None)) is None
    tw = _freshness(_comp(mod, freshness_max_lag_minutes=90).build_defs(None))
    assert tw is not None and type(tw).__name__ == "TimeWindowFreshnessPolicy"
    cron = _freshness(_comp(mod, freshness_max_lag_minutes=60, freshness_cron="0 6 * * *").build_defs(None))
    assert type(cron).__name__ == "CronFreshnessPolicy" and cron.deadline_cron == "0 6 * * *"
