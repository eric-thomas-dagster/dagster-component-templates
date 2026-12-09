"""Real reported bug (ZKB): with partition_type='cron' (a custom, non-basic cron partitions_def
axis, e.g. weekday-only '0 0 * * 1-5'), cron_expression was silently dropped -- the schedule
ticked at the partitions_def's own native cadence (midnight) instead of the user's configured
time (e.g. '15 6 * * 1-5' for 06:15 weekdays).

Root cause: _cadence was derived only from ("hourly", "daily", "weekly", "monthly"), never
"cron" -- so the `if self.cron_expression and _cadence:` guard around
_decompose_cron_to_time_args never fired for a cron-type partition axis, and
build_schedule_from_partitioned_job was called with no time-offset kwargs at all.

Confirmed directly against the installed dagster package (not assumed) that simply adding
"cron" to that tuple and letting decomposition proceed would NOT have been the right fix either:
TimeWindowPartitionsDefinition.get_cron_schedule() raises the moment any offset kwarg is passed
if its own schedule_type property returns None (which it does for any cron whose shape doesn't
match the hourly/daily/weekly/monthly regexes -- '0 0 * * 1-5' has a restricted day-of-week
field, so it matches none of them). The real fix routes this combination through the existing
_advanced ScheduleDefinition(cron_schedule=..., execution_fn=...) path instead, which uses
cron_expression directly with no decomposition at all.
"""
import importlib.util
import pathlib

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("cron_schedule_component_cron_partition", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

CronScheduleComponent = _mod.CronScheduleComponent


def _comp(**kw):
    kw.setdefault("schedule_name", "s")
    kw.setdefault("asset_keys", ["orders"])
    return CronScheduleComponent(**kw)


def test_cron_partition_with_cron_expression_fires_at_the_configured_time_not_midnight():
    """The real reported bug: partition_type='cron' + partition_cron_schedule='0 0 * * 1-5'
    (the partitions_def's own native, midnight cadence) + cron_expression='15 6 * * 1-5' (the
    user's actually-configured 06:15 trigger time) must produce a schedule whose real cron is
    the configured 06:15 time -- not silently fall back to the partitions_def's own midnight
    cadence (the pre-fix bug), and not crash (what a naive "just decompose it" fix would do)."""
    comp = _comp(
        partition_type="cron",
        partition_start="2024-01-01",
        partition_cron_schedule="0 0 * * 1-5",
        cron_expression="15 6 * * 1-5",
    )
    defs = comp.build_defs(None)
    sched = list(defs.schedules)[0]
    assert sched.cron_schedule == "15 6 * * 1-5"


def test_cron_partition_without_cron_expression_still_uses_the_partitions_defs_own_cadence():
    """Back-compat: when cron_expression is NOT set, the schedule must still tick at the
    partitions_def's own native cron (unchanged, pre-existing behavior) -- this fix only
    changes what happens when cron_expression IS explicitly set."""
    comp = _comp(
        partition_type="cron",
        partition_start="2024-01-01",
        partition_cron_schedule="0 0 * * 1-5",
    )
    defs = comp.build_defs(None)
    sched = list(defs.schedules)[0]
    assert sched.cron_schedule == "0 0 * * 1-5"


def test_cron_partition_dimension_axis_with_cron_expression_also_fires_at_the_configured_time():
    """Same fix, via the multi-dimension partition_dimensions shape (a single 'cron'-type time
    axis) rather than the flat partition_type field."""
    comp = _comp(
        partition_dimensions=[
            {"name": "date", "type": "cron", "start": "2024-01-01", "cron_schedule": "0 0 * * 1-5"},
        ],
        cron_expression="30 6 * * 1-5",
    )
    defs = comp.build_defs(None)
    sched = list(defs.schedules)[0]
    assert sched.cron_schedule == "30 6 * * 1-5"
