"""Real test of the 3-part asset structure (artifact / accepted / sensor) + dynamic partitions,
through the real Dagster Components/Resolver YAML-loading path
(dagster.components.testing.create_defs_folder_sandbox + build_all_defs) -- the same harness
`sql_server_stored_procedure_workspace`'s own tests use. Proves a submitted artifact gets picked
up by the sensor, materializes with per-verifier checks, and the accepted asset follows only when
every blocking check passed (Dagster's own blocking-check semantics, not logic in this component)."""
import sys
from pathlib import Path

import dagster as dg
from dagster.components.testing import create_defs_folder_sandbox

from .conftest import load_component_module

mod = load_component_module()

_SHIM_NAME = "_checkpoint_component_shim"


def _write_shim(tmp_path: Path) -> None:
    comp_path = Path(__file__).resolve().parent.parent / "component.py"
    shim_path = tmp_path / f"{_SHIM_NAME}.py"
    shim_path.write_text(
        "import importlib.util\n"
        f"spec = importlib.util.spec_from_file_location('{_SHIM_NAME}_real', {str(comp_path)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        "CheckpointComponent = mod.CheckpointComponent\n", encoding="utf-8"
    )
    sys.path.insert(0, str(tmp_path))


def _cleanup_shim(tmp_path: Path) -> None:
    sys.path.remove(str(tmp_path))
    sys.modules.pop(f"{_SHIM_NAME}_real", None)
    sys.modules.pop(_SHIM_NAME, None)


def test_submitted_artifact_is_picked_up_materializes_and_accepted_follows(tmp_path):
    ledger_dir = tmp_path / "ledger"
    _write_shim(tmp_path)
    try:
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "checkpoint"
            d.mkdir()
            (d / "defs.yaml").write_text(
                "type: " + f"{_SHIM_NAME}.CheckpointComponent\n"
                "attributes:\n"
                "  asset_name: answer\n"
                "  upstream_asset_key: corpus\n"
                "  gated_asset_key: agent_asset\n"
                "  gated_tool_patterns: [run_query]\n"
                f"  ledger: {ledger_dir.as_posix()}\n", encoding="utf-8"
            )
            with sb.build_all_defs() as defs:
                instance = dg.DagsterInstance.ephemeral()

                # An artifact submitted BEFORE the sensor ever runs (e.g. an agent calling
                # submit_artifact mid-run) -- everything passes (no metric_definitions /
                # reproduction_source / context_sha_source configured, so those 3 verifiers
                # soft-pass; the artifact states its cited number and no metric is used).
                tools = mod.CheckpointTools(ledger=str(ledger_dir))
                submitted = tools.submit_artifact(
                    question="What was WAU last week?", answer="WAU was 1000.",
                    no_definition_reason="demo, no metric registry configured",
                    numbers_cited=[1000.0], run_id="run-1",
                )
                assert submitted["accepted"] is True
                artifact_id = submitted["artifact_id"]

                sensor_def = defs.get_sensor_def("answer_checkpoint_sensor")
                ctx = dg.build_sensor_context(instance=instance, definitions=defs)
                result = sensor_def(ctx)
                assert len(result.run_requests) == 1
                assert result.run_requests[0].partition_key == artifact_id
                assert len(result.dynamic_partitions_requests) == 1
                assert result.dynamic_partitions_requests[0].partition_keys == [artifact_id]

                # Apply the dynamic-partitions request the way the real daemon would.
                instance.add_dynamic_partitions("answer_artifacts", [artifact_id])

                # A second sensor tick sees nothing new.
                ctx2 = dg.build_sensor_context(instance=instance, definitions=defs)
                result2 = sensor_def(ctx2)
                assert result2.run_requests == []

                job = defs.resolve_implicit_global_asset_job_def()
                exec_result = job.execute_in_process(instance=instance, partition_key=artifact_id, raise_on_error=False)
                assert exec_result.success

                materialized_keys = {
                    e.event_specific_data.materialization.asset_key
                    for e in exec_result.all_events
                    if e.event_type_value == "ASSET_MATERIALIZATION"
                }
                assert dg.AssetKey(["answer_artifact"]) in materialized_keys
                assert dg.AssetKey(["answer_accepted"]) in materialized_keys

                check_results = exec_result.get_asset_check_evaluations()
                checks_by_name = {c.check_name: c.passed for c in check_results}
                assert checks_by_name["uses_a_defined_metric"] is True
                assert checks_by_name["answer_states_the_numbers"] is True
                assert all(checks_by_name.values())

                # Exact materialization metadata keys from the hand-rolled reference's shape.
                artifact_mat = next(
                    e.event_specific_data.materialization
                    for e in exec_result.get_asset_materialization_events()
                    if e.event_specific_data.materialization.asset_key == dg.AssetKey(["answer_artifact"])
                )
                expected_keys = {
                    "question", "artifact", "metric", "definition_from", "context_commit_at_submission",
                    "context_commit_now", "numbers_cited", "attempt", "accepted_at_submission",
                    "accepted_now", "agent_run_id",
                }
                assert expected_keys <= set(artifact_mat.metadata.keys())
                assert artifact_mat.metadata["agent_run_id"].value == "run-1"
                assert artifact_mat.metadata["accepted_now"].value is True
                assert artifact_mat.metadata["attempt"].value == 1
                assert artifact_mat.metadata["flavor"].value == "success"
    finally:
        _cleanup_shim(tmp_path)


def test_a_rejected_artifact_blocks_the_accepted_asset(tmp_path):
    ledger_dir = tmp_path / "ledger"
    _write_shim(tmp_path)
    try:
        with create_defs_folder_sandbox() as sb:
            d = sb.defs_folder_path / "checkpoint"
            d.mkdir()
            (d / "defs.yaml").write_text(
                "type: " + f"{_SHIM_NAME}.CheckpointComponent\n"
                "attributes:\n"
                "  asset_name: answer\n"
                "  upstream_asset_key: corpus\n"
                "  gated_asset_key: agent_asset\n"
                "  gated_tool_patterns: [run_query]\n"
                f"  ledger: {ledger_dir.as_posix()}\n", encoding="utf-8"
            )
            with sb.build_all_defs() as defs:
                instance = dg.DagsterInstance.ephemeral()

                tools = mod.CheckpointTools(ledger=str(ledger_dir))
                # No metric AND no no_definition_reason -> uses_a_defined_metric fails -> rejected.
                submitted = tools.submit_artifact(question="q", answer="an answer with no numbers", run_id="run-2")
                assert submitted["accepted"] is False
                artifact_id = submitted["artifact_id"]
                instance.add_dynamic_partitions("answer_artifacts", [artifact_id])

                job = defs.resolve_implicit_global_asset_job_def()
                exec_result = job.execute_in_process(instance=instance, partition_key=artifact_id, raise_on_error=False)
                assert exec_result.success is False

                materialized_keys = {
                    e.event_specific_data.materialization.asset_key
                    for e in exec_result.all_events
                    if e.event_type_value == "ASSET_MATERIALIZATION"
                }
                # The blocking check failure halts the dependent step in the SAME run --
                # the artifact still materializes (so the rejection is visible), accepted never does.
                assert dg.AssetKey(["answer_artifact"]) in materialized_keys
                assert dg.AssetKey(["answer_accepted"]) not in materialized_keys
    finally:
        _cleanup_shim(tmp_path)
