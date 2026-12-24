"""task_graph_job: partition_* fields partition the job; steps see the key (dag_run.partition_key, PARTITION_KEY) and a
time partition's window as logical_date / data interval; a cron schedule runs the newest finished partition."""
import datetime
import pathlib
import sys

import dagster as dg
import pytest

TESTS_DIR = pathlib.Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import test_task_graph_job as base  # noqa: E402

mod = base.mod
HERE = "_partition_probe_tgj"
import _partition_probe_tgj  # noqa: E402
SEEN = _partition_probe_tgj.SEEN


def _steps(extra_cmd="echo key=$PARTITION_KEY"):
    return [
        {"id": "py", "type": "python", "callable_path": f"{HERE}:record"},
        {"id": "sh", "type": "command", "command": extra_cmd, "depends_on": ["py"]},
    ]


def test_daily_partition_reaches_python_and_command_steps():
    SEEN.clear()
    job = base.component(_steps(), partition_type="daily", partition_start="2026-01-01").build_job(str(TESTS_DIR))
    assert isinstance(job.partitions_def, dg.DailyPartitionsDefinition)
    r = job.execute_in_process(partition_key="2026-03-04")
    assert r.success
    assert SEEN["key"] == "2026-03-04" and SEEN["ds"] == "2026-03-04"
    assert SEEN["start"] == datetime.datetime(2026, 3, 4, tzinfo=datetime.timezone.utc)
    assert SEEN["end"] == datetime.datetime(2026, 3, 5, tzinfo=datetime.timezone.utc)
    assert SEEN["logical"] == SEEN["start"]
    assert r.output_for_node("sh", "result") in ("key=2026-03-04", {"state": "success", "value": "key=2026-03-04"})


def test_unpartitioned_job_has_no_partition_key():
    SEEN.clear()
    job = base.component(_steps("echo key=${PARTITION_KEY:-none}")).build_job(str(TESTS_DIR))
    assert job.partitions_def is None
    r = job.execute_in_process()
    assert r.success and SEEN["key"] is None
    assert r.output_for_node("sh", "result") in ("key=none", {"state": "success", "value": "key=none"})


def test_static_partitions():
    SEEN.clear()
    job = base.component(_steps(), partition_type="static", partition_values="us,eu").build_job(str(TESTS_DIR))
    assert job.partitions_def.get_partition_keys() == ["us", "eu"]
    assert job.execute_in_process(partition_key="eu").success and SEEN["key"] == "eu"


def test_cron_schedule_runs_the_newest_finished_partition():
    c = base.component(_steps(), partition_type="daily", partition_start="2026-01-01", cron_schedule="0 6 * * *")
    defs = c.build_defs(None)
    sched = defs.resolve_schedule_def("tg_schedule")
    when = datetime.datetime(2026, 3, 5, 6, 0, tzinfo=datetime.timezone.utc)
    ctx = dg.build_schedule_context(scheduled_execution_time=when)
    reqs = [sched(ctx)]
    assert [r.partition_key for r in reqs] == ["2026-03-04"]


def test_cron_schedule_on_static_partitions_is_refused():
    c = base.component(_steps(), partition_type="static", partition_values="us,eu", cron_schedule="0 6 * * *")
    with pytest.raises(ValueError, match="time-based partitions"):
        c.build_defs(None)


def test_partition_type_without_start_is_refused():
    with pytest.raises(ValueError, match="partition_start"):
        base.component(_steps(), partition_type="daily").build_job(str(TESTS_DIR))
