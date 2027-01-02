"""ShellCommandJobComponent.

Run a shell command as a Dagster job (no asset materialized) — for cleanup, maintenance, ad-hoc tasks.
"""

import os
from typing import Optional

import dagster as dg
from pydantic import Field, field_validator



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
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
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


# retry_policy_backoff -> dagster Backoff; 'fixed' is backoff=None, which Dagster's calculate_delay()
# turns into the same base delay before every retry.
_RETRY_BACKOFFS = {"fixed": None, "linear": dg.Backoff.LINEAR, "exponential": dg.Backoff.EXPONENTIAL}


class ShellCommandJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a shell command as a Dagster job (no asset materialized) — for cleanup, maintenance, ad-hoc tasks."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    command: str = Field(description="Shell command to execute (passed to `bash -c`)")
    working_dir: Optional[str] = Field(default=None, description="cwd for the command")
    env_vars: Optional[dict] = Field(default=None, description="Extra environment variables")
    timeout_seconds: int = Field(default=600, description="Timeout in seconds")
    fail_on_nonzero: bool = Field(default=True, description="Fail the job if exit code != 0")
    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries when the command fails or times out. Defines a RetryPolicy on the op. Unset: no retries.",
    )
    retry_policy_delay_seconds: Optional[float] = Field(
        default=None,
        description="Seconds to wait before each retry (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "How the delay grows between retries: 'fixed' (default -- the same delay every retry), "
            "'linear', or 'exponential'. Any other value is rejected."
        ),
    )
    retry_policy_jitter: Optional[str] = Field(
        default=None,
        description=(
            "Random jitter added to each retry delay: 'full' or 'plus_minus' (Dagster's Jitter). "
            "Unset: no jitter."
        ),
    )

    @field_validator("retry_policy_backoff", mode="before")
    @classmethod
    def _validate_retry_backoff(cls, v):
        name = "fixed" if v is None else str(v).strip().lower()
        if name not in _RETRY_BACKOFFS:
            raise ValueError(f"retry_policy_backoff must be one of {sorted(_RETRY_BACKOFFS)}, got {v!r}.")
        return name

    @field_validator("retry_policy_jitter", mode="before")
    @classmethod
    def _validate_retry_jitter(cls, v):
        if v is None:
            return None
        name = str(v).strip().lower()
        if name not in ("full", "plus_minus"):
            raise ValueError(f"retry_policy_jitter must be 'full' or 'plus_minus', got {v!r}.")
        return name

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Shell Command Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds if self.retry_policy_delay_seconds is not None else 1,
                backoff=_RETRY_BACKOFFS[self.retry_policy_backoff],
                jitter=dg.Jitter[self.retry_policy_jitter.upper()] if self.retry_policy_jitter else None,
            )

        @dg.op(name=f"{self.job_name}_op", retry_policy=retry_policy)
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            import subprocess, os
            env = {**os.environ, **(self.env_vars or {})}
            context.log.info(f"running: {self.command}")
            r = subprocess.run(["bash", "-c", self.command], cwd=self.working_dir, env=env,
                               capture_output=True, text=True, timeout=self.timeout_seconds, encoding="utf-8", errors="replace")
            if r.stdout: context.log.info(r.stdout)
            if r.stderr: context.log.warning(r.stderr)
            if self.fail_on_nonzero and r.returncode != 0:
                raise Exception(f"command failed exit={r.returncode}")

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
