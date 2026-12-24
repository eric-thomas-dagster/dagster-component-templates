"""BeamPipelineResourceComponent -- DEPRECATED: use shell_command_asset
(`command: python -m <pipeline_module> --runner=... --project=... --<key>=<value>`, with its
env_vars/timeout_seconds/success_exit_codes/cwd), or pipes_python_asset to run the pipeline
script with Dagster Pipes. A Beam pipeline is a plain Python script, so this resource only
added flag formatting. Kept so existing defs.yaml files still load; build_defs emits a
DeprecationWarning.

Register a reusable `BeamPipelineResource` exposing `run(...)` for an Apache Beam Python
pipeline, as an injectable resource method.

Shape mirrors `resources/spark_submit_resource` exactly (a real subprocess
wrapper, streamed stdout/stderr, `dg.Failure` on a non-zero exit code unless
listed in `success_exit_codes`, falsy-zero-safe `timeout_seconds` handling)
-- this is the SAME pattern, applied to `python -m <pipeline_module>` (or a
pipeline script file) instead of `spark-submit`. Beam's own Python SDK has no
single blessed CLI entry point the way Spark has `spark-submit`; a Beam
pipeline IS a Python script/module that parses its own `--runner`/
`PipelineOptions` args (confirmed via Apache Beam's own
`python-programming-guide`/`pipeline-lifecycle` docs: `PipelineOptions` reads
`sys.argv` conventionally as `--key=value` pairs), so invoking it as a
subprocess with those flags is the real, documented way to run one --
not a guess.
"""
import warnings
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


def _build_beam_command(
    python_executable: str, pipeline_module: Optional[str], pipeline_file: Optional[str],
    runner: Optional[str], project: Optional[str], region: Optional[str],
    pipeline_args: Optional[Dict[str, str]], extra_args: Optional[List[str]],
) -> List[str]:
    if bool(pipeline_module) == bool(pipeline_file):
        raise ValueError("BeamPipelineResource.run: exactly one of pipeline_module/pipeline_file is required.")
    cmd: List[str] = [python_executable]
    if pipeline_module:
        cmd += ["-m", pipeline_module]
    else:
        cmd.append(pipeline_file)
    if runner:
        cmd.append(f"--runner={runner}")
    if project:
        cmd.append(f"--project={project}")
    if region:
        cmd.append(f"--region={region}")
    for k, v in (pipeline_args or {}).items():
        cmd.append(f"--{k}={v}")
    cmd += list(extra_args or [])
    return cmd


class BeamPipelineResource(dg.ConfigurableResource):
    """Run an Apache Beam Python pipeline via subprocess. Injectable into any op or asset
    you write.

    Requires the pipeline's own Python environment (with `apache-beam` and any
    pipeline-specific dependencies) to already be set up -- this resource does
    not manage a venv, matching `spark_submit_resource`'s own scope (it
    requires a `spark-submit` binary, not a Spark install it manages itself).
    """

    python_executable: str = "python3"

    def run(
        self,
        pipeline_module: Optional[str] = None,
        pipeline_file: Optional[str] = None,
        runner: Optional[str] = "DirectRunner",
        project: Optional[str] = None,
        region: Optional[str] = None,
        pipeline_args: Optional[Dict[str, str]] = None,
        extra_args: Optional[List[str]] = None,
        env_vars: Optional[Dict[str, str]] = None,
        python_executable: Optional[str] = None,
        python_executable_env_var: Optional[str] = None,
        timeout_seconds: Optional[int] = None,
        success_exit_codes: Optional[List[int]] = None,
        log=None,
    ) -> Dict[str, Any]:
        """Run `python -m <pipeline_module>` (or `python <pipeline_file>`) with
        Beam's conventional `--runner`/`--project`/`--region`/`--<key>=<value>`
        flags (`pipeline_args` for anything else the pipeline's own
        `PipelineOptions` subclass parses -- e.g. `temp_location`,
        `staging_location`, `job_name`, `machine_type`, `num_workers`, ...).

        Returns `{"exit_code", "command", "stdout_preview"}`. Raises
        `dg.Failure` with the captured stderr on a non-zero exit code (unless
        the code is in `success_exit_codes`) or a timeout.

        `python_executable`/`python_executable_env_var` -- per-call override
        of the resource-level `python_executable` default, matching
        `pipes_python_asset`'s convention for this exact field pairing
        (literal wins over env var if both are set).

        For `runner="DataflowRunner"`, Beam itself submits the job to
        Dataflow and this call returns once the LOCAL launcher process exits
        (which, depending on the pipeline's own `wait_until_finish()` call,
        may be immediately after submission or only after the remote job
        completes -- that's a property of how the pipeline script itself was
        written, the same "the behavior lives in the pipeline, not in this
        resource's flags" caveat `resources/dataflow_resource`'s module
        docstring documents for classic/Flex template launches).
        """
        import os
        import subprocess
        import sys
        import threading

        resolved_python = python_executable or self.python_executable
        if python_executable is None and python_executable_env_var:
            resolved_python = os.environ[python_executable_env_var]

        cmd = _build_beam_command(
            resolved_python, pipeline_module, pipeline_file,
            runner, project, region, pipeline_args, extra_args,
        )
        merged_env = {**os.environ, **(env_vars or {})}
        if log:
            log.info(f"beam_pipeline_resource: $ {' '.join(cmd)}")

        proc = subprocess.Popen(
            cmd, env=merged_env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, bufsize=1, encoding="utf-8", errors="replace",
        )

        timed_out = {"flag": False}
        timer = None
        if timeout_seconds is not None:
            def _kill():
                timed_out["flag"] = True
                proc.kill()
            timer = threading.Timer(timeout_seconds, _kill)
            timer.start()

        stdout_lines: List[str] = []
        stderr_data = ""
        try:
            for line in proc.stdout or []:
                sys.stdout.write(line)
                sys.stdout.flush()
                stdout_lines.append(line)
            stderr_data = (proc.stderr.read() if proc.stderr else "") or ""
            if stderr_data:
                sys.stderr.write(stderr_data)
                sys.stderr.flush()
            proc.wait()
        finally:
            if timer:
                timer.cancel()

        if timed_out["flag"]:
            raise dg.Failure(
                description=f"Beam pipeline timed out after {timeout_seconds}s and was killed.",
                metadata={"stderr": dg.MetadataValue.text(stderr_data[-2000:])},
            )

        success_codes = set(success_exit_codes or []) | {0}
        if proc.returncode not in success_codes:
            raise dg.Failure(
                description=f"Beam pipeline exited {proc.returncode}",
                metadata={"stderr": dg.MetadataValue.text(stderr_data[-2000:])},
            )

        return {
            "exit_code": proc.returncode,
            "command": " ".join(cmd),
            "stdout_preview": "".join(stdout_lines)[-2000:],
        }


class BeamPipelineResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a BeamPipelineResource (run an Apache Beam Python pipeline via
    subprocess as a reusable resource method) for use by other components.
    Deprecated: use shell_command_asset or pipes_python_asset.
    """

    resource_key: str = Field(
        default="beam_pipeline_resource",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    python_executable: str = Field(
        default="python3",
        description="Default Python interpreter used to invoke pipelines. Per-call overridable via run()'s python_executable/python_executable_env_var.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Beam Pipeline Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        warnings.warn(
            'beam_pipeline_resource is deprecated: use shell_command_asset (command: python -m <pipeline> --runner=... --project=...), or pipes_python_asset to run the pipeline with Dagster Pipes',
            DeprecationWarning,
            stacklevel=2,
        )
        resource = BeamPipelineResource(python_executable=self.python_executable)
        return dg.Definitions(resources={self.resource_key: resource})
