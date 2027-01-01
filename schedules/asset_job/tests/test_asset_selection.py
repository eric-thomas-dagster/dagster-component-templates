"""`asset_selection`: a job over a group, or an asset and everything before it, without listing keys."""
import importlib.util
from pathlib import Path

import dagster as dg
import pytest

p = Path(__file__).resolve().parents[1] / "component.py"
spec = importlib.util.spec_from_file_location("asset_job_selection", p)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


@dg.asset(group_name="sales")
def orders():
    pass


@dg.asset(group_name="sales", deps=[orders])
def totals():
    pass


@dg.asset(group_name="other", deps=[totals])
def report():
    pass


@dg.asset_check(asset=orders)
def has_rows():
    return dg.AssetCheckResult(passed=True)


def _run(**settings):
    defs = dg.Definitions(assets=[orders, totals, report], asset_checks=[has_rows])
    result = dg.Definitions.merge(defs, mod.AssetJobComponent(job_name="j", **settings).build_defs(None)).resolve_job_def("j").execute_in_process()
    return {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}, len(result.get_asset_check_evaluations())


@pytest.mark.parametrize("settings, names, checks", [
    ({"asset_selection": 'group:"sales"'}, {"orders", "totals"}, 1),
    ({"asset_selection": '+key:"totals"'}, {"orders", "totals"}, 1),
    ({"asset_selection": 'key:"totals"', "asset_keys": ["report"]}, {"totals", "report"}, 0),
    ({"asset_selection": 'group:"sales"', "asset_checks": "listed"}, {"orders", "totals"}, 0),
])
def test_runs_the_selected_assets(settings, names, checks):
    assert _run(**settings) == (names, checks)
