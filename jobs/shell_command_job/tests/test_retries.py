"""Retries for ShellCommandJobComponent (Airflow retries / retry_delay / retry_exponential_backoff)."""
import importlib.util
import pathlib
import shutil

import dagster as dg
import pytest
from pydantic import ValidationError


def _load():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("shell_command_job_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load()


def _job(**overrides):
    attrs = dict(job_name="cleanup", command="true")
    attrs.update(overrides)
    (job,) = mod.ShellCommandJobComponent(**attrs).build_defs(None).jobs
    return job


def _retry_policy(job):
    (node,) = job.graph.nodes
    return node.definition.retry_policy


def test_no_retry_policy_by_default():
    assert _retry_policy(_job()) is None


@pytest.mark.parametrize("name,expected", [
    ("fixed", None), ("linear", dg.Backoff.LINEAR), ("exponential", dg.Backoff.EXPONENTIAL),
])
def test_retry_policy_built(name, expected):
    rp = _retry_policy(_job(retry_policy_max_retries=2, retry_policy_delay_seconds=5,
                            retry_policy_backoff=name, retry_policy_jitter="full"))
    assert rp.max_retries == 2 and rp.delay == 5 and rp.backoff == expected and rp.jitter == dg.Jitter.FULL


@pytest.mark.parametrize("field,bad", [("retry_policy_backoff", "random"), ("retry_policy_jitter", "lots")])
def test_unknown_retry_values_rejected(field, bad):
    with pytest.raises(ValidationError, match=field):
        mod.ShellCommandJobComponent(job_name="j", command="true", **{field: bad})


def _restarts(result):
    return len([e for e in result.all_events if e.event_type_value == "STEP_RESTARTED"])


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_failing_command_is_retried_until_it_succeeds(tmp_path):
    # Appends a line per attempt; fails until the third attempt.
    cmd = "echo x >> attempts.txt; test $(wc -l < attempts.txt) -ge 3"
    job = _job(command=cmd, working_dir=str(tmp_path), retry_policy_max_retries=5, retry_policy_delay_seconds=0)
    result = job.execute_in_process(instance=dg.DagsterInstance.ephemeral())
    assert result.success
    assert _restarts(result) >= 2


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_retries_exhausted_fails():
    job = _job(command="exit 1", retry_policy_max_retries=2, retry_policy_delay_seconds=0)
    result = job.execute_in_process(instance=dg.DagsterInstance.ephemeral(), raise_on_error=False)
    assert not result.success
    assert _restarts(result) == 2
