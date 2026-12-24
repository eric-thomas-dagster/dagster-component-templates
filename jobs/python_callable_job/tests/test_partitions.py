"""python_callable_job: partition_* fields partition the job and pass `partition_key` to a callable that declares it."""
import datetime
import importlib.util
import pathlib
import sys

import dagster as dg
import pytest

HERE = pathlib.Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
_spec = importlib.util.spec_from_file_location("pcj_component_partitions", HERE.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)
import _partition_probe_pcj  # noqa: E402
SEEN = _partition_probe_pcj.SEEN


def _job(**attrs):
    c = mod.PythonCallableJobComponent(job_name="pj", **attrs)
    return c, c.build_defs(None)


def test_daily_partition_key_is_passed():
    SEEN.clear()
    _c, defs = _job(callable_path="_partition_probe_pcj:takes_key", partition_type="daily", partition_start="2026-01-01")
    job = defs.resolve_job_def("pj")
    assert job.execute_in_process(partition_key="2026-02-03").success
    assert SEEN["key"] == "2026-02-03"


def test_unpartitioned_passes_none_and_other_callables_are_untouched():
    SEEN.clear()
    _c, defs = _job(callable_path="_partition_probe_pcj:takes_key")
    assert defs.resolve_job_def("pj").execute_in_process().success and SEEN["key"] is None
    _c, defs = _job(callable_path="_partition_probe_pcj:takes_nothing", partition_type="static", partition_values=["a", "b"])
    assert defs.resolve_job_def("pj").execute_in_process(partition_key="b").success and SEEN["called"]


def test_schedule_runs_the_newest_finished_partition():
    _c, defs = _job(callable_path="_partition_probe_pcj:takes_nothing", partition_type="weekly",
                    partition_start="2026-01-05", schedule="0 1 * * 1")
    sched = defs.resolve_schedule_def("pj_schedule")
    ctx = dg.build_schedule_context(scheduled_execution_time=datetime.datetime(2026, 3, 9, 1, tzinfo=datetime.timezone.utc))
    reqs = [sched(ctx)]
    assert [r.partition_key for r in reqs] == ["2026-03-01"]


def test_schedule_on_dynamic_partitions_is_refused():
    with pytest.raises(ValueError, match="time-based partitions"):
        _job(callable_path="_partition_probe_pcj:takes_nothing", partition_type="dynamic",
             dynamic_partition_name="regions", schedule="0 1 * * *")
