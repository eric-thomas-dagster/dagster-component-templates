"""`description` -- a catalog description for the schedule/sensor this component builds,
distinct from `tags` (RUN tags applied to runs it creates, not catalog metadata). Real reported
gap: no way to carry a DAG's own description onto the schedule in the component output. Exercised
across all 4 schedule-construction branches (unpartitioned, partitioned, existing_job_name +
advanced, plain) plus the cadence='once' sensor path -- `self.description` is read directly in
each branch, no Resolver-vs-validator gotcha the way an aliased field would have, so direct
construction is sufficient (no YAML-sandbox needed)."""
import importlib.util
import pathlib

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("cron_schedule_component_description", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

CronScheduleComponent = _mod.CronScheduleComponent


def _comp(**kw):
    kw.setdefault("schedule_name", "s")
    kw.setdefault("asset_keys", ["orders"])
    return CronScheduleComponent(**kw)


def test_unpartitioned_advanced_schedule_carries_description():
    comp = _comp(cron_expression="0 9 * * *", description="Nightly orders refresh", add_logical_date_tag=True)
    defs = comp.build_defs(None)
    assert defs.schedules[0].description == "Nightly orders refresh"


def test_unpartitioned_plain_schedule_carries_description():
    comp = _comp(cron_expression="0 9 * * *", description="Nightly orders refresh")
    defs = comp.build_defs(None)
    assert defs.schedules[0].description == "Nightly orders refresh"


def test_existing_job_name_advanced_schedule_carries_description():
    comp = _comp(
        cron_expression="0 9 * * *", existing_job_name="some_job", asset_keys=None,
        description="Nightly orders refresh", add_logical_date_tag=True,
    )
    defs = comp.build_defs(None)
    assert defs.schedules[0].description == "Nightly orders refresh"


def test_partitioned_schedule_carries_description():
    comp = _comp(
        partition_type="daily", partition_start="2024-01-01",
        description="Daily partitioned refresh",
    )
    defs = comp.build_defs(None)
    assert defs.schedules[0].description == "Daily partitioned refresh"


def test_once_cadence_sensor_carries_description():
    comp = _comp(cadence="once", description="One-shot trigger")
    defs = comp.build_defs(None)
    assert defs.sensors[0].description == "One-shot trigger"


def test_description_unset_leaves_schedule_description_none():
    comp = _comp(cron_expression="0 9 * * *")
    defs = comp.build_defs(None)
    assert defs.schedules[0].description is None
