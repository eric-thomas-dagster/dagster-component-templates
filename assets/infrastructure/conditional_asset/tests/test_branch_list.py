"""Branch mode with a LIST of followed branches -- Airflow's BranchPythonOperator returning a
list of task ids. Real dg.materialize(), asserting real STEP_SKIPPED/STEP_SUCCESS outcomes."""
import sys
from pathlib import Path

import dagster as dg
import pytest

from .conftest import step_statuses

_repo_root = Path(__file__).resolve()
for _parent in _repo_root.parents:
    if (_parent / "manifest.json").exists():
        _repo_root = _parent
        break
if str(_repo_root) not in sys.path:
    sys.path.insert(0, str(_repo_root))

FIXTURES_PATH = "assets.infrastructure.conditional_asset.tests.fixture_callables"
BRANCHES = {"a": "bl/a", "b": "bl/b", "c": "bl/c"}
DECISION = dg.AssetKey(["bl", "decision_a_b_c"])


def _downstream(key, upstream_key):
    @dg.asset(key=dg.AssetKey.from_user_string(key), ins={"u": dg.AssetIn(key=dg.AssetKey.from_user_string(upstream_key))})
    def _d(u):
        return f"ran: {u}"
    return _d


def _run(mod, fn, **kw):
    component = mod.ConditionalAssetComponent(
        mode="branch", callable_path=f"{FIXTURES_PATH}:{fn}", branches=BRANCHES, **kw,
    )
    branch_def = component.build_defs(context=None).assets[0]
    downstream = [_downstream(f"bl/after_{n}", k) for n, k in BRANCHES.items()]
    return dg.materialize(
        [branch_def, *downstream], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False,
    )


def test_list_return_yields_every_named_branch(mod):
    result = _run(mod, "choose_list_a_c")
    assert result.success
    st = step_statuses(result)
    assert st["bl__after_a"] == "STEP_SUCCESS"
    assert st["bl__after_c"] == "STEP_SUCCESS"
    assert st["bl__after_b"] == "STEP_SKIPPED"
    assert result.asset_value(DECISION) == {"chosen": ["a", "c"]}
    mat = [e.materialization for e in result.get_asset_materialization_events() if e.asset_key == DECISION]
    assert mat[0].metadata["chosen_branch"].value == "a,c"
    assert mat[0].metadata["chosen_branch_count"].value == 2


def test_list_return_with_decision_value_result_stores_the_list(mod):
    result = _run(mod, "choose_list_a_c", decision_value="result")
    assert result.success
    assert result.asset_value(DECISION) == ["a", "c"]


def test_empty_list_skips_every_branch(mod):
    result = _run(mod, "choose_empty_list")
    assert result.success
    st = step_statuses(result)
    assert all(st[f"bl__after_{n}"] == "STEP_SKIPPED" for n in BRANCHES)
    assert result.asset_value(DECISION) == {"chosen": []}


def test_list_with_an_undeclared_branch_fails_clearly(mod):
    result = _run(mod, "choose_list_with_undeclared")
    assert not result.success
    failures = [e for e in result.all_events if e.is_step_failure]
    assert "['nope']" in failures[0].event_specific_data.error.message


def test_string_return_with_decision_value_result_is_unchanged(mod):
    result = _run(mod, "choose_a", decision_value="result")
    assert result.success
    assert result.asset_value(DECISION) == "a"
    assert step_statuses(result)["bl__after_b"] == "STEP_SKIPPED"
