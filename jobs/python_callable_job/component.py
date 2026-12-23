"""PythonCallableJobComponent.

Run an arbitrary Python callable as a Dagster job — Airflow PythonOperator equivalent.
"""

import os
import re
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


class PythonCallableJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run an arbitrary Python callable as a Dagster job — Airflow PythonOperator equivalent."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    callable_path: str = Field(description="'module.path:function_name' (e.g. 'mypkg.cleanup:run')")
    kwargs: Optional[dict] = Field(default=None, description="Keyword arguments passed to the callable")
    op_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of the job's single op (letters, digits and underscores, e.g. the Airflow task_id "
            "'extract_orders'). Unset (default): '<job_name>_op', as before."
        ),
    )

    params: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Default params for the callable -- Airflow's DAG `params` / `dag_run.conf`. The callable "
            "receives them as the keyword argument `params` (a dict), next to `kwargs`, if its "
            "signature declares `params` or `**kwargs`. Override them per run in the launchpad or "
            "run config: `ops: {<op name>: {config: {params: {...}}}}` -- run values replace the "
            "same keys, other keys keep these defaults. Unset and no run params: `params` is not "
            "passed, as before."
        ),
    )
    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries when the callable raises (Airflow `retries`). Defines a RetryPolicy on the op. Unset: no retries.",
    )
    retry_policy_delay_seconds: Optional[float] = Field(
        default=None,
        description="Seconds before each retry (Airflow `retry_delay`; default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "How the delay grows between retries: 'fixed' (default -- the same delay every retry, "
            "Airflow's default), 'linear', or 'exponential' (Airflow `retry_exponential_backoff`). "
            "Any other value is rejected."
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

    @field_validator("op_name")
    @classmethod
    def _validate_op_name(cls, v):
        if v is not None and not re.fullmatch(r"[A-Za-z0-9_]+", v):
            raise ValueError(
                f"op_name {v!r} is not a valid Dagster name: use only letters, digits and underscores "
                "(e.g. replace '-' and '.' in an Airflow task_id with '_')."
            )
        return v

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Python Callable Job', editable=True)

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

        @dg.op(
            name=self.op_name or f"{self.job_name}_op",
            retry_policy=retry_policy,
            # Permissive: any params, set per run in the launchpad (Airflow `dag_run.conf`).
            config_schema={"params": dg.Field(dg.Permissive(), is_required=False)},
        )
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            import importlib
            import inspect
            mod_path, fn_name = self.callable_path.split(":")
            mod = importlib.import_module(mod_path)
            fn = getattr(mod, fn_name)
            call_kwargs = dict(self.kwargs or {})
            run_params = (context.op_config or {}).get("params")
            if self.params is not None or run_params is not None:
                params = {**(self.params or {}), **(run_params or {})}
                try:
                    sig = inspect.signature(fn).parameters
                    accepts = "params" in sig or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.values())
                except (TypeError, ValueError):  # builtins without a signature
                    accepts = True
                if not accepts:
                    raise dg.Failure(
                        description=(
                            f"{self.callable_path} takes no `params` argument, but params are set "
                            f"({sorted(params)}). Add `params=None` (or `**kwargs`) to its signature, "
                            "or remove params."
                        )
                    )
                call_kwargs["params"] = params
            context.log.info(f"calling {self.callable_path}({call_kwargs})")
            result = fn(**call_kwargs)
            context.log.info(f"returned: {result!r}"[:500])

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
