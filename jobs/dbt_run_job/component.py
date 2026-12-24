"""DbtRunJobComponent.

Run a `dbt` command (run, build, test, snapshot) as a Dagster job — no asset modeling.

The op runs dbt through `DbtCommandResource.run` from `resources/dbt_command_resource` (loaded from
the sibling file, see `_dbt_cli`), the one dbt CLI implementation shared with
`assets/infrastructure/dbt_command_asset`: output streams into the run log line by line, relative
project/profiles paths resolve against the working directory, `source` runs `dbt source freshness`,
and a non-zero exit fails the op with the exit code, command and stderr as metadata.
"""

from typing import Optional

import dagster as dg
from pydantic import Field



# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


def _dbt_cli():
    """The shared dbt CLI implementation: resources/dbt_command_resource/component.py (the same
    code DbtCommandResource.run and dbt_command_asset use). Loaded from the sibling file so the
    two always match, else from the installed package."""
    import importlib
    import importlib.util
    import pathlib
    import sys

    name = "_dagster_community_shared_dbt_cli"
    cached = sys.modules.get(name)
    if cached is not None:
        return cached
    path = pathlib.Path(__file__).resolve().parents[2] / "resources" / "dbt_command_resource" / "component.py"
    if path.is_file():
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        try:
            spec.loader.exec_module(mod)
        except BaseException:
            sys.modules.pop(name, None)
            raise
        return mod
    try:
        return importlib.import_module("dagster_community_components.resources.dbt_command_resource.component")
    except ImportError as exc:
        raise ImportError(
            "dbt_run_job uses resources/dbt_command_resource/component.py from Eric's component library at the same relative path "
            "(the library's folder layout) -- or pip install dagster-community-components."
        ) from exc


class DbtRunJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a `dbt` command (run, build, test, snapshot) as a Dagster job — no asset modeling."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    project_dir: str = Field(description="Path to dbt project root (where dbt_project.yml lives)")
    profiles_dir: Optional[str] = Field(default=None, description="Path to profiles.yml (default: ~/.dbt)")
    target: Optional[str] = Field(default=None, description="dbt target name (overrides default)")
    command: str = Field(default="run", description="dbt subcommand: run | build | test | snapshot | seed | source")
    select: Optional[str] = Field(default=None, description="--select expression")
    exclude: Optional[str] = Field(default=None, description="--exclude expression")
    full_refresh: bool = Field(default=False)
    vars: Optional[dict] = Field(default=None, description="--vars passed as JSON")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dbt Run Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            resource = _dbt_cli().DbtCommandResource(project_dir=self.project_dir, profiles_dir=self.profiles_dir)
            result = resource.run(
                command=self.command, select=self.select, exclude=self.exclude,
                full_refresh=self.full_refresh, target=self.target, vars=self.vars,
                log=context.log,
            )
            context.log.info(f"dbt {self.command} finished: exit={result['exit_code']}")
            return None

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _the_op()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule, job=_the_job,
                default_status=dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)
