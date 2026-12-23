"""Real, committed tests for BeamPipelineResource.run.

A real subprocess really runs (`sys.executable` against a tiny fake
"pipeline" script that echoes its own argv and exits with a chosen code) --
nothing about process execution is mocked, only the fact that there's no
real `apache-beam`/Dataflow runner available in this test environment
(exercised indirectly, via the args the fake pipeline receives).
"""
import os
import sys
import textwrap

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


def _write_pipeline(tmp_path, body):
    p = tmp_path / "fake_pipeline.py"
    p.write_text(textwrap.dedent(body), encoding="utf-8")
    return str(p)


def test_successful_run_returns_exit_code_zero(tmp_path):
    script = _write_pipeline(tmp_path, """
        import sys
        print("argv:", sys.argv[1:])
        sys.exit(0)
    """)
    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    result = resource.run(pipeline_file=script, runner="DirectRunner")
    assert result["exit_code"] == 0
    assert "--runner=DirectRunner" in result["command"]


def test_runner_project_region_and_pipeline_args_in_command(tmp_path):
    script = _write_pipeline(tmp_path, """
        import sys
        sys.exit(0)
    """)
    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    result = resource.run(
        pipeline_file=script,
        runner="DataflowRunner",
        project="my-proj",
        region="us-central1",
        pipeline_args={"temp_location": "gs://bucket/tmp", "job_name": "my-job"},
    )
    cmd = result["command"]
    assert "--runner=DataflowRunner" in cmd
    assert "--project=my-proj" in cmd
    assert "--region=us-central1" in cmd
    assert "--temp_location=gs://bucket/tmp" in cmd
    assert "--job_name=my-job" in cmd


def test_pipeline_module_uses_dash_m(tmp_path):
    # Use a real importable module, found via PYTHONPATH in the CHILD
    # process's env (monkeypatch.syspath_prepend only affects this process,
    # not the subprocess `python -m` actually runs in).
    pkg_dir = tmp_path / "fake_pkg"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("", encoding="utf-8")
    (pkg_dir / "pipeline.py").write_text("import sys\nsys.exit(0)\n", encoding="utf-8")

    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    result = resource.run(
        pipeline_module="fake_pkg.pipeline", runner="DirectRunner",
        env_vars={"PYTHONPATH": str(tmp_path)},
    )
    assert result["exit_code"] == 0
    assert "-m fake_pkg.pipeline" in result["command"]


def test_exactly_one_of_module_or_file_required(tmp_path):
    script = _write_pipeline(tmp_path, "import sys\nsys.exit(0)\n")
    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    with pytest.raises(ValueError, match="exactly one of"):
        resource.run(pipeline_file=script, pipeline_module="x.y")
    with pytest.raises(ValueError, match="exactly one of"):
        resource.run()


def test_nonzero_exit_raises_failure_with_stderr(tmp_path):
    script = _write_pipeline(tmp_path, """
        import sys
        sys.stderr.write("boom\\n")
        sys.exit(2)
    """)
    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    with pytest.raises(dg.Failure, match="exited 2"):
        resource.run(pipeline_file=script)


def test_success_exit_codes_allows_nonzero(tmp_path):
    script = _write_pipeline(tmp_path, "import sys\nsys.exit(3)\n")
    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    result = resource.run(pipeline_file=script, success_exit_codes=[3])
    assert result["exit_code"] == 3


def test_timeout_kills_process_and_raises(tmp_path):
    script = _write_pipeline(tmp_path, """
        import time
        time.sleep(30)
    """)
    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    with pytest.raises(dg.Failure, match="timed out"):
        resource.run(pipeline_file=script, timeout_seconds=1)


def test_timeout_zero_is_not_falsy_disabled(tmp_path):
    # Regression: timeout_seconds=0 must mean "kill almost immediately", not
    # "no timeout" -- the falsy-zero bug class this session fixed elsewhere
    # (http_resource/ssh_resource/spark_submit_resource).
    script = _write_pipeline(tmp_path, """
        import time
        time.sleep(5)
    """)
    resource = mod.BeamPipelineResource(python_executable=sys.executable)
    with pytest.raises(dg.Failure, match="timed out"):
        resource.run(pipeline_file=script, timeout_seconds=0)


def test_python_executable_env_var_overrides_default(tmp_path, monkeypatch):
    script = _write_pipeline(tmp_path, "import sys\nsys.exit(0)\n")
    monkeypatch.setenv("MY_PYTHON_BIN", sys.executable)
    resource = mod.BeamPipelineResource(python_executable="python3-does-not-exist")
    result = resource.run(pipeline_file=script, python_executable_env_var="MY_PYTHON_BIN")
    assert result["exit_code"] == 0
    assert sys.executable in result["command"]


def test_literal_python_executable_wins_over_env_var(tmp_path, monkeypatch):
    script = _write_pipeline(tmp_path, "import sys\nsys.exit(0)\n")
    monkeypatch.setenv("MY_PYTHON_BIN", "python-does-not-exist")
    resource = mod.BeamPipelineResource(python_executable="python3-does-not-exist")
    result = resource.run(
        pipeline_file=script, python_executable=sys.executable,
        python_executable_env_var="MY_PYTHON_BIN",
    )
    assert result["exit_code"] == 0


def test_component_registers_resource():
    from unittest.mock import MagicMock

    component = mod.BeamPipelineResourceComponent(resource_key="my_beam")
    defs = component.build_defs(context=MagicMock())
    assert "my_beam" in defs.resources
    assert isinstance(defs.resources["my_beam"], mod.BeamPipelineResource)
