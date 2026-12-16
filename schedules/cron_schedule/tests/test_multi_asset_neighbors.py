"""A schedule that names one asset of a non-subsettable multi-asset still builds a job."""
import importlib.util
import pathlib

import dagster as dg

_spec = importlib.util.spec_from_file_location("cron_component", pathlib.Path(__file__).resolve().parents[1] / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


@dg.multi_asset(specs=[dg.AssetSpec("kb"), dg.AssetSpec("kb_chunk"), dg.AssetSpec("kb_embed")])  # can_subset=False
def kb_pipeline():
    yield dg.MaterializeResult(asset_key="kb_chunk")
    yield dg.MaterializeResult(asset_key="kb_embed")
    yield dg.MaterializeResult(asset_key="kb")


@dg.asset
def plain():
    return 1


def _job(asset_keys):
    comp = mod.CronScheduleComponent(schedule_name="s", cron_expression="0 2 * * *", asset_keys=asset_keys)
    defs = dg.Definitions.merge(dg.Definitions(assets=[kb_pipeline, plain]), comp.build_defs(None))
    return defs.get_job_def("s_job")


def test_selecting_one_key_of_a_multi_asset_builds_the_whole_multi_asset():
    job = _job(["kb"])
    keys = {k.to_user_string() for k in job.asset_layer.selected_asset_keys}
    assert keys == {"kb", "kb_chunk", "kb_embed"}


def test_plain_asset_selection_is_unchanged():
    job = _job(["plain"])
    assert {k.to_user_string() for k in job.asset_layer.selected_asset_keys} == {"plain"}
