"""Real runs against a real (temporary) Dagster instance."""
import dagster as dg
import pytest

FIRST, LAST = dg.AssetKey("inbox_sort"), dg.AssetKey("inbox_answer")


def _component(mod, **more):
    return mod.AgentHealthChecksComponent(asset_key="inbox_answer", result_keys=["inbox_sort", "inbox_answer"], **more)


def _agent(cost, tokens=100, unknown=0):
    """Like agentic_pipeline: the totals are on its first asset only."""
    @dg.multi_asset(specs=[dg.AssetSpec(FIRST), dg.AssetSpec(LAST)])
    def inbox():
        yield dg.MaterializeResult(FIRST, metadata={"agentic_cost_usd": float(cost), "agentic_tokens": tokens, "agentic_unknown_cost_calls": unknown, "agentic_step_cost_usd": 0.0})
        yield dg.MaterializeResult(LAST, metadata={"agentic_step_cost_usd": float(cost)})
    return inbox


def _run(mod, instance, agent, **more):
    defs = _component(mod, **more).build_defs(None)
    done = dg.materialize([agent, *defs.asset_checks], instance=instance)
    assert done.success
    return {e.check_name: e for e in done.get_asset_check_evaluations()}


def test_says_when_it_costs_more_than_usual_and_when_it_is_fine_again(mod):
    with dg.DagsterInstance.ephemeral() as instance:
        for _ in range(8):
            got = _run(mod, instance, _agent(0.05))["usual_cost"]
        assert got.passed and "Usual is $0.0500" in got.description
        assert _run(mod, instance, _agent(0.5))["usual_cost"].passed  # a single odd one
        got = _run(mod, instance, _agent(0.5))["usual_cost"]
        assert not got.passed and "10.0 times the usual $0.0500" in got.description and got.metadata["times_usual"].value == 10
        assert got.severity == dg.AssetCheckSeverity.ERROR
        for _ in range(2):
            got = _run(mod, instance, _agent(0.05))["usual_cost"]
        assert got.passed


def test_too_few_runs_and_pennies_are_fine(mod):
    with dg.DagsterInstance.ephemeral() as instance:
        assert "Not enough runs to compare yet: 1 of 8" in _run(mod, instance, _agent(1))["usual_cost"].description
    with dg.DagsterInstance.ephemeral() as instance:
        for cost in [0.001] * 6 + [0.004] * 3:
            got = _run(mod, instance, _agent(cost))["usual_cost"]
        assert got.passed


@pytest.mark.parametrize("unknown", [0, 1])
def test_goes_by_tokens_when_there_is_no_price(mod, unknown):
    with dg.DagsterInstance.ephemeral() as instance:
        for tokens in [100] * 6 + [900] * 3:
            got = _run(mod, instance, _agent(0, tokens, unknown), severity="warn")["usual_cost"]
        assert not got.passed and got.metadata["measured_in"].value == "tokens" and "900 tokens" in got.description
        assert got.severity == dg.AssetCheckSeverity.WARN


def _rated(instance, values, key=LAST):
    ratings = [{"receipt_id": f"r{i}", "occurred_at": f"2026-12-{i + 1:02}T00:00:00", "signal": "x", "value": v, "outcome_ref": "ana"} for i, v in enumerate(values)]
    instance.report_runless_asset_event(dg.AssetObservation(key, metadata={"context_receipts/recent_ratings": {"schema_version": 1, "ratings": ratings}}))


@pytest.mark.parametrize("key", [FIRST, LAST])
def test_says_when_the_last_ratings_are_bad(mod, key):
    with dg.DagsterInstance.ephemeral() as instance:
        assert "Not enough ratings to judge yet: 0 of 5" in _run(mod, instance, _agent(0))["good_ratings"].description
        _rated(instance, [1.0] * 10, key)
        assert _run(mod, instance, _agent(0))["good_ratings"].passed
        _rated(instance, [1.0] * 10 + [-1.0] * 4, key)
        instance.report_runless_asset_event(dg.AssetObservation(key, metadata={"other": 1}))
        got = _run(mod, instance, _agent(0))["good_ratings"]
        assert not got.passed and got.description == "6 of its last 10 ratings are good."


def test_a_changed_rating_counts_once_and_one_taken_back_does_not(mod):
    one = {"receipt_id": "a", "outcome_ref": "ana", "signal": "x"}
    with dg.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(dg.AssetObservation(LAST, metadata={mod.RATINGS: {"ratings": [
            {**one, "occurred_at": "2", "value": 1.0}, {**one, "occurred_at": "1", "value": -1.0}, {**one, "receipt_id": "b", "occurred_at": "3", "value": 0}]}}))
        assert [r["value"] for r in mod.ratings_of(instance, [LAST])] == [1.0]


def test_only_the_ones_asked_for(mod):
    names = lambda **more: [k.name for c in _component(mod, **more).build_defs(None).asset_checks for k in c.check_keys]  # noqa: E731
    assert names() == ["usual_cost", "good_ratings"] and names(check_ratings=False) == ["usual_cost"] and names(check_cost=False) == ["good_ratings"]
    with pytest.raises(ValueError, match="nothing to check"):
        _component(mod, check_cost=False, check_ratings=False)
