"""DatabricksJobsResource component -- DEPRECATED: use databricks_resource
(DatabricksResourceComponent; workspace_host -> host, workspace_token_env_var ->
token_env_var, auth_profile/client_id_env_var/client_secret_env_var unchanged), whose
resource has the same run_now_and_wait/submit_run_and_wait/repair_run_and_wait methods.
Kept so existing defs.yaml files still load; build_defs emits a DeprecationWarning.

Reusable Databricks job run_now-and-wait logic as a `ConfigurableResource`.
Call `.run_now_and_wait(...)` from your own `@dg.asset`/`@dg.op` body
when you want this wired into your pipeline; this component only registers
the resource, it does not materialize anything on its own. See
`resources/http_resource` for the same pattern.

Real databricks-sdk API, verified directly against the installed
`databricks.sdk.service.jobs` module: `JobsAPI.run_now(job_id=..., ...) ->
Wait[Run]`, whose `.response` is a `RunNowResponse(run_id=...)`. Polling is
done ourselves via `JobsAPI.get_run(run_id=...) -> Run` rather than the SDK's
own `wait_get_run_job_terminated_or_skipped` helper, which hard-codes its own
poll cadence with no way to control it -- our own loop is what makes
`poll_interval_seconds` actually mean something. `Run.state` is a
`RunState(life_cycle_state, result_state, state_message)`; success is
`result_state == RunResultState.SUCCESS`; terminal `life_cycle_state` values
are `TERMINATED`, `SKIPPED`, `INTERNAL_ERROR` (confirmed against the real
`RunLifeCycleState` enum). `JobsAPI.submit(**run_json) -> Wait[Run]` (an ad-hoc run with no
pre-existing job, `tasks` entries converted to `SubmitTask` via
`SubmitTask.from_dict`; `idempotency_token` IS a real `submit` parameter,
confirmed against the installed SDK), `JobsAPI.list(name=...) ->
Iterator[BaseJob]` (job-id lookup by name), and `JobsAPI.repair_run(run_id=...,
rerun_tasks=..., ...) -> Wait[Run]` (re-run only the failed tasks of a prior
run; its real signature has NO `idempotency_token` parameter, confirmed
directly -- `submit`/`run_now` support it, `repair_run` does not) are all
confirmed directly against the installed SDK's real signatures, not guessed.
"""
import warnings
import time
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field

_TERMINAL_LIFE_CYCLE_STATES = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}


class DatabricksJobsResource(dg.ConfigurableResource):
    """Trigger, submit, or repair a Databricks job run and wait for completion."""

    workspace_host: Optional[str] = Field(default=None, description="Databricks workspace URL, e.g. 'https://dbc-abc123.cloud.databricks.com'. Unset: databricks-sdk unified auth resolves it (DATABRICKS_HOST, or the config profile).")
    workspace_token_env_var: Optional[str] = Field(default=None, description="Env var holding a Databricks personal access token (or workspace-scoped token). Unset: databricks-sdk unified auth picks the credentials (DATABRICKS_* env vars, ~/.databrickscfg profile, Azure CLI / managed identity, OAuth M2M, ...).", json_schema_extra={"ui:widget": "env_var"})
    auth_profile: Optional[str] = Field(default=None, description="databricks-sdk config profile name from ~/.databrickscfg (unified auth). Ignored when workspace_token_env_var is set.")
    client_id_env_var: Optional[str] = Field(default=None, description="OAuth M2M (service principal) auth: env var holding the client id. Use with client_secret_env_var. Ignored when workspace_token_env_var is set.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="OAuth M2M (service principal) auth: env var holding the client secret. Ignored when workspace_token_env_var is set.", json_schema_extra={"ui:widget": "env_var"})

    @staticmethod
    def _env(name: str, field: str) -> str:
        value = dg.EnvVar(name).get_value()
        if value is None:
            raise KeyError(
                f"Environment variable {name!r} is not set. Set it in the "
                f"environment of the Dagster code location (or point {field} at one that is)."
            )
        return value

    def _client_kwargs(self) -> Dict[str, Any]:
        """WorkspaceClient kwargs. With workspace_token_env_var: host + token (exactly as before).
        Without it: only what is configured -- databricks-sdk unified auth resolves the rest."""
        kwargs: Dict[str, Any] = {}
        if self.workspace_host:
            kwargs["host"] = self.workspace_host
        if self.workspace_token_env_var:
            kwargs["token"] = self._env(self.workspace_token_env_var, "workspace_token_env_var")
            return kwargs
        if self.auth_profile:
            kwargs["profile"] = self.auth_profile
        if self.client_id_env_var:
            kwargs["client_id"] = self._env(self.client_id_env_var, "client_id_env_var")
        if self.client_secret_env_var:
            kwargs["client_secret"] = self._env(self.client_secret_env_var, "client_secret_env_var")
        return kwargs

    def _client(self):
        from databricks.sdk import WorkspaceClient

        return WorkspaceClient(**self._client_kwargs())

    def _resolve_job_id(self, client, job_id: Optional[int], job_name: Optional[str]) -> int:
        if job_id is not None and job_name is not None:
            raise ValueError("Pass only one of job_id or job_name, not both.")
        if job_id is not None:
            return job_id
        if job_name is None:
            raise ValueError("One of job_id or job_name is required.")
        matches = list(client.jobs.list(name=job_name))
        if not matches:
            raise ValueError(f"No Databricks job named {job_name!r} was found.")
        if len(matches) > 1:
            raise ValueError(
                f"{len(matches)} Databricks jobs are named {job_name!r} "
                f"(ids: {[m.job_id for m in matches]}) -- pass job_id instead to disambiguate."
            )
        return matches[0].job_id

    @staticmethod
    def _attr(obj, name):
        if obj is None:
            return None
        if isinstance(obj, dict):
            return obj.get(name)
        return getattr(obj, name, None)

    def _output_of(self, client, run_id) -> Dict[str, Any]:
        """One run's output via jobs.get_run_output: notebook_output.result (dbutils.notebook.exit
        value), plus error / error_trace / logs when present."""
        out = client.jobs.get_run_output(run_id=run_id)
        nb = self._attr(out, "notebook_output")
        return {
            "notebook_output": self._attr(nb, "result"),
            "notebook_output_truncated": self._attr(nb, "truncated"),
            "error": self._attr(out, "error"),
            "error_trace": self._attr(out, "error_trace"),
            "logs": self._attr(out, "logs"),
        }

    def _collect_outputs(self, client, final_run, run_id) -> Dict[str, Any]:
        """{notebook_output, task_outputs}. A multi-task run's output lives on each task run
        (get_run_output on the parent run fails), so each task's run_id is asked separately;
        notebook_output is the single task's result when the run has exactly one task."""
        tasks = self._attr(final_run, "tasks") or []
        task_outputs: Dict[str, Any] = {}
        notebook_output = None
        try:
            if tasks:
                for t in tasks:
                    key = self._attr(t, "task_key") or str(self._attr(t, "run_id"))
                    try:
                        task_outputs[key] = self._output_of(client, self._attr(t, "run_id"))
                    except Exception as e:  # one task's output missing shouldn't hide the others
                        task_outputs[key] = {"notebook_output": None, "output_error": str(e)}
                if len(task_outputs) == 1:
                    notebook_output = next(iter(task_outputs.values())).get("notebook_output")
            else:
                notebook_output = self._output_of(client, run_id)["notebook_output"]
        except Exception as e:
            return {"notebook_output": None, "task_outputs": task_outputs, "output_error": str(e)}
        return {"notebook_output": notebook_output, "task_outputs": task_outputs}

    def _wait_and_summarize(
        self, client, waiter, poll_timeout_seconds: int, fail_on_non_success: bool, label: str,
        poll_interval_seconds: float = 5.0, fetch_output: bool = True,
    ) -> Dict[str, Any]:
        """Polls `jobs.get_run` ourselves (not the SDK's own
        `wait_get_run_job_terminated_or_skipped`, which hard-codes its own poll cadence
        with no way to control it) so `poll_interval_seconds` is actually honored."""
        run_id = waiter.response.run_id
        deadline = (time.monotonic() + poll_timeout_seconds) if poll_timeout_seconds is not None else None
        while True:
            final_run = client.jobs.get_run(run_id=run_id)
            life_cycle_state = final_run.state.life_cycle_state if final_run.state else None
            if life_cycle_state is not None and str(life_cycle_state).split(".")[-1] in _TERMINAL_LIFE_CYCLE_STATES:
                break
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Databricks {label} (run_id={run_id}) did not reach a terminal state within "
                    f"{poll_timeout_seconds}s (last life_cycle_state={life_cycle_state!r})."
                )
            time.sleep(poll_interval_seconds)

        state = final_run.state
        life_cycle_state = str(state.life_cycle_state) if state and state.life_cycle_state else "UNKNOWN"
        result_state = str(state.result_state) if state and state.result_state else None
        state_message = state.state_message if state else None

        result: Dict[str, Any] = {
            "run_id": run_id,
            "run_page_url": final_run.run_page_url,
            "life_cycle_state": life_cycle_state,
            "result_state": result_state,
            "state_message": state_message,
        }
        if fetch_output:
            result.update(self._collect_outputs(client, final_run, run_id))

        if fail_on_non_success and result_state not in (None, "RunResultState.SUCCESS", "SUCCESS"):
            raise dg.Failure(
                f"Databricks {label} (run_id={run_id}) finished with "
                f"result_state={result_state!r}: {state_message}",
                metadata={"run_page_url": dg.MetadataValue.url(result["run_page_url"])} if result["run_page_url"] else None,
            )

        return result

    def run_now_and_wait(
        self,
        job_id: Optional[int] = None,
        job_name: Optional[str] = None,
        job_parameters: Optional[Dict[str, Any]] = None,
        notebook_params: Optional[Dict[str, str]] = None,
        python_params: Optional[List[str]] = None,
        jar_params: Optional[List[str]] = None,
        spark_submit_params: Optional[List[str]] = None,
        idempotency_token: Optional[str] = None,
        python_named_params: Optional[Dict[str, Any]] = None,
        sql_params: Optional[Dict[str, Any]] = None,
        dbt_commands: Optional[List[str]] = None,
        only: Optional[List[str]] = None,
        poll_timeout_seconds: int = 3600,
        poll_interval_seconds: float = 5.0,
        fail_on_non_success: bool = True,
        fetch_output: bool = True,
    ) -> Dict[str, Any]:
        """Trigger a job (by `job_id`, or by `job_name` looked up via `jobs.list`) via
        `run_now`, wait for a terminal state, return
        {run_id, run_page_url, life_cycle_state, result_state, state_message,
        notebook_output, task_outputs}. notebook_output is the dbutils.notebook.exit()
        value of a single-task run; task_outputs maps each task_key to its own
        {notebook_output, error, error_trace, logs} (from jobs.get_run_output). Output
        fetching never fails the call (an error lands in output_error);
        fetch_output=False skips it.
        Raises `dagster.Failure` on a non-SUCCESS `result_state` unless
        fail_on_non_success=False."""
        client = self._client()
        resolved_job_id = self._resolve_job_id(client, job_id, job_name)

        run_now_kwargs: Dict[str, Any] = {"job_id": resolved_job_id}
        if job_parameters:
            run_now_kwargs["job_parameters"] = {str(k): str(v) for k, v in job_parameters.items()}
        if notebook_params:
            run_now_kwargs["notebook_params"] = {str(k): str(v) for k, v in notebook_params.items()}
        if python_params:
            run_now_kwargs["python_params"] = [str(v) for v in python_params]
        if jar_params:
            run_now_kwargs["jar_params"] = [str(v) for v in jar_params]
        if spark_submit_params:
            run_now_kwargs["spark_submit_params"] = [str(v) for v in spark_submit_params]
        if idempotency_token:
            run_now_kwargs["idempotency_token"] = idempotency_token
        if python_named_params:
            run_now_kwargs["python_named_params"] = {str(k): str(v) for k, v in python_named_params.items()}
        if sql_params:
            run_now_kwargs["sql_params"] = {str(k): str(v) for k, v in sql_params.items()}
        if dbt_commands:
            run_now_kwargs["dbt_commands"] = [str(v) for v in dbt_commands]
        if only:
            run_now_kwargs["only"] = [str(v) for v in only]

        waiter = client.jobs.run_now(**run_now_kwargs)
        return self._wait_and_summarize(
            client, waiter, poll_timeout_seconds, fail_on_non_success,
            label=f"job {resolved_job_id}", poll_interval_seconds=poll_interval_seconds,
            fetch_output=fetch_output,
        )

    def submit_run_and_wait(
        self,
        run_json: Dict[str, Any],
        idempotency_token: Optional[str] = None,
        poll_timeout_seconds: int = 3600,
        poll_interval_seconds: float = 5.0,
        fail_on_non_success: bool = True,
        fetch_output: bool = True,
    ) -> Dict[str, Any]:
        """Submit a one-time, ad-hoc run from a JSON body (no pre-existing job
        required),
        wait for a terminal state, return the same result shape as `run_now_and_wait`.
        `run_json` matches the Databricks Jobs API's "submit a one-time run" request
        body (e.g. {"run_name": ..., "tasks": [{...}], "timeout_seconds": ...});
        each entry in `tasks` is converted to a `SubmitTask` via `SubmitTask.from_dict`.
        `idempotency_token` is a real `jobs.submit` parameter (confirmed against the
        installed SDK) -- pass it here instead of burying it in `run_json`, or leave
        both unset. The explicit argument takes precedence over any `idempotency_token`
        key already present in `run_json`."""
        from databricks.sdk.service.jobs import SubmitTask

        client = self._client()

        submit_kwargs = dict(run_json)
        if "tasks" in submit_kwargs and submit_kwargs["tasks"] is not None:
            submit_kwargs["tasks"] = [
                t if isinstance(t, SubmitTask) else SubmitTask.from_dict(t)
                for t in submit_kwargs["tasks"]
            ]
        if idempotency_token:
            submit_kwargs["idempotency_token"] = idempotency_token

        waiter = client.jobs.submit(**submit_kwargs)
        return self._wait_and_summarize(
            client, waiter, poll_timeout_seconds, fail_on_non_success,
            label=f"submitted run {run_json.get('run_name', '')!r}".strip(),
            poll_interval_seconds=poll_interval_seconds, fetch_output=fetch_output,
        )

    def repair_run_and_wait(
        self,
        run_id: int,
        rerun_tasks: Optional[List[str]] = None,
        rerun_all_failed_tasks: Optional[bool] = None,
        job_parameters: Optional[Dict[str, Any]] = None,
        poll_timeout_seconds: int = 3600,
        poll_interval_seconds: float = 5.0,
        fail_on_non_success: bool = True,
        fetch_output: bool = True,
    ) -> Dict[str, Any]:
        """Repair a prior run -- re-run only `rerun_tasks` (or all failed tasks, via
        `rerun_all_failed_tasks=True`) -- wait for a terminal state, return the same
        result shape as `run_now_and_wait`. No `idempotency_token` parameter here: the
        installed databricks-sdk's `JobsAPI.repair_run` signature has no such argument
        (confirmed directly, not guessed) -- `jobs.submit`/`jobs.run_now` support it,
        `jobs.repair_run` does not."""
        client = self._client()

        repair_kwargs: Dict[str, Any] = {"run_id": run_id}
        if rerun_tasks:
            repair_kwargs["rerun_tasks"] = list(rerun_tasks)
        if rerun_all_failed_tasks is not None:
            repair_kwargs["rerun_all_failed_tasks"] = rerun_all_failed_tasks
        if job_parameters:
            repair_kwargs["job_parameters"] = {str(k): str(v) for k, v in job_parameters.items()}

        waiter = client.jobs.repair_run(**repair_kwargs)
        return self._wait_and_summarize(
            client, waiter, poll_timeout_seconds, fail_on_non_success,
            label=f"repair of run {run_id}", poll_interval_seconds=poll_interval_seconds,
            fetch_output=fetch_output,
        )


class DatabricksJobsResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a `DatabricksJobsResource` for use by any op/asset in this code location.

    Call `context.resources.<resource_key>.run_now_and_wait(job_id=...)` from your own
    asset/op body. Wrap it in your own `@dg.asset` only when you want the trigger itself to
    participate in the Dagster asset graph (deps, freshness, automation conditions).
    Distinct from `integrations/databricks_asset_bundle` (submits ad-hoc tasks defined
    inline from a `databricks.yml` bundle) and `integrations/databricks_clean_room_notebook_run`
    (ad-hoc Clean Rooms notebook submission) -- neither of those calls `run_now` against a
    pre-existing job.
    """

    resource_key: str = Field(default="databricks_jobs_resource", description="Key used to register this resource. Other components/assets reference it via resource_key.")
    workspace_host: Optional[str] = Field(default=None, description="Databricks workspace URL, e.g. 'https://dbc-abc123.cloud.databricks.com'. Unset: databricks-sdk unified auth resolves it (DATABRICKS_HOST, or the config profile).")
    workspace_token_env_var: Optional[str] = Field(default=None, description="Env var holding a Databricks personal access token (or workspace-scoped token). Unset: databricks-sdk unified auth picks the credentials (DATABRICKS_* env vars, ~/.databrickscfg profile, Azure CLI / managed identity, OAuth M2M, ...).", json_schema_extra={"ui:widget": "env_var"})
    auth_profile: Optional[str] = Field(default=None, description="databricks-sdk config profile name from ~/.databrickscfg (unified auth). Ignored when workspace_token_env_var is set.")
    client_id_env_var: Optional[str] = Field(default=None, description="OAuth M2M (service principal) auth: env var holding the client id. Use with client_secret_env_var. Ignored when workspace_token_env_var is set.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="OAuth M2M (service principal) auth: env var holding the client secret. Ignored when workspace_token_env_var is set.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Databricks Jobs Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        warnings.warn(
            'databricks_jobs_resource is deprecated: use databricks_resource (DatabricksResourceComponent: workspace_host -> host, workspace_token_env_var -> token_env_var), whose resource has the same run_now_and_wait/submit_run_and_wait/repair_run_and_wait methods',
            DeprecationWarning,
            stacklevel=2,
        )
        resource = DatabricksJobsResource(
            workspace_host=self.workspace_host,
            workspace_token_env_var=self.workspace_token_env_var,
            auth_profile=self.auth_profile,
            client_id_env_var=self.client_id_env_var,
            client_secret_env_var=self.client_secret_env_var,
        )
        return dg.Definitions(resources={self.resource_key: resource})
