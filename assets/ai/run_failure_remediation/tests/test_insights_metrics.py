"""insights_metrics_asset_name: reports real remediation activity (evidence/proposals/executed actions/outcomes)
since its own last materialization, for Dagster+ Insights. The real reported gap this closes: run_failure_remediation
did not exist when insights_custom_metrics_sync's PRESETS dict was written, so it was never wired up as a preset --
this component emitted zero numeric MetadataValue before this.

The double-count hazard this guards against: a result file is rewritten in place as it progresses
requested -> completed/outcome (see _finish_outcome in component.py). A naive mtime-based "what's new since last
time" cursor would count the SAME action as "executed" twice if the metrics asset happens to materialize once
between the two writes. These tests prove a transition is counted exactly once no matter how many times the
metrics asset runs in between."""
import json

import dagster as dg
import pytest

from .conftest import load_agentic_module, load_component_module
from .test_remediation import Env, approve, failed_and_triaged


@pytest.fixture
def mod():
    return load_component_module()


@pytest.fixture
def agentic():
    return load_agentic_module()


@pytest.fixture
def inst():
    with dg.instance_for_test() as i:
        yield i


def test_off_by_default_no_metrics_asset(mod, tmp_path):
    comp = mod.RunFailureRemediationComponent(
        evidence_dir=str(tmp_path / "evidence"), proposals_dir=str(tmp_path / "proposals"),
        approval_dir=str(tmp_path / "approvals"), results_dir=str(tmp_path / "results"),
        triage_asset_selection="group:triage",
    )
    assert comp.insights_metrics_asset_name is None
    assert list(comp.build_defs(None).assets or []) == []


def test_triage_and_proposal_counted_once_even_across_repeat_materializations(mod, tmp_path, inst, agentic):
    env = Env(mod, tmp_path, inst, insights_metrics_asset_name="run_remediation_insights_metrics")
    metrics_asset = env.defs.get_assets_def("run_remediation_insights_metrics")

    def materialize():
        r = dg.materialize([metrics_asset], instance=inst, raise_on_error=True)
        return r.asset_materializations_for_node("run_remediation_insights_metrics")[0].metadata

    # Nothing happened yet.
    md = materialize()
    assert md["remediation_triages_triggered"].value == 0
    assert md["remediation_proposals_received"].value == 0
    assert md["remediation_actions_executed"].value == 0

    run = failed_and_triaged(env)
    env.write_proposal(run.run_id, [{"kind": "retry_run", "params": {}, "reason": "transient"}])

    md = materialize()
    assert md["remediation_triages_triggered"].value == 1
    assert md["remediation_proposals_received"].value == 1
    assert md["remediation_actions_executed"].value == 0  # not yet approved/executed

    # A second, immediate re-materialization must not recount the same evidence/proposal.
    md = materialize()
    assert md["remediation_triages_triggered"].value == 0
    assert md["remediation_proposals_received"].value == 0


def test_executed_counted_once_not_twice_across_the_requested_to_completed_rewrite(mod, tmp_path, inst, agentic):
    """The core regression test: the SAME result file is written once as status='requested' and again later as
    status='completed' with an outcome. A materialization in between each write must not double-count 'executed'."""
    env = Env(mod, tmp_path, inst, insights_metrics_asset_name="run_remediation_insights_metrics")
    metrics_asset = env.defs.get_assets_def("run_remediation_insights_metrics")

    def materialize():
        r = dg.materialize([metrics_asset], instance=inst, raise_on_error=True)
        return r.asset_materializations_for_node("run_remediation_insights_metrics")[0].metadata

    materialize()  # establish baseline cursor

    run = failed_and_triaged(env)
    env.write_proposal(run.run_id, [{"kind": "retry_run", "params": {}, "reason": "transient"}])
    env.tick_approval()
    approve(agentic, env, run.run_id)
    env.flag.write_text("fixed", encoding="utf-8")
    rr = env.tick_approval().run_requests[0]

    # Materialize RIGHT AFTER the "requested" write, before the run even launches.
    md = materialize()
    assert md["remediation_actions_executed"].value == 1
    assert md["remediation_fixed"].value == 0
    assert md["remediation_not_fixed"].value == 0

    new = env.launch(rr)
    assert new.success
    rec = env.results(run.run_id)
    rec["outcome_due_at"] = "2000-01-01T00:00:00+00:00"
    (env.dirs["results"] / f"{run.run_id}.json").write_text(json.dumps(rec), encoding="utf-8")
    env.tick_approval()  # resolves the outcome -> status becomes 'completed', outcome 'fixed' -- same file, rewritten
    assert env.results(run.run_id)["outcome"] == "fixed"

    md = materialize()
    assert md["remediation_actions_executed"].value == 0  # NOT re-counted -- already counted as executed above
    assert md["remediation_fixed"].value == 1             # the NEW thing this time: the outcome resolved
    assert md["remediation_not_fixed"].value == 0

    # A third materialization with nothing new must report all zeros.
    md = materialize()
    assert md["remediation_triages_triggered"].value == 0
    assert md["remediation_proposals_received"].value == 0
    assert md["remediation_actions_executed"].value == 0
    assert md["remediation_fixed"].value == 0
    assert md["remediation_not_fixed"].value == 0
