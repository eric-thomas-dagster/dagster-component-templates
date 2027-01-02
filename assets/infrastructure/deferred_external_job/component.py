"""Deferred External Job Component.

Run a Databricks job, a dbt Cloud job or a Snowflake statement as a Dagster asset
WITHOUT a Dagster run waiting on it. A normal "trigger and poll" asset holds a run
worker (and its pod) for the job's whole duration; with hundreds of long jobs, that
is the cluster's biggest cost. Here, waiting costs one sensor poll on the code server.

How it works:

1. Submit run (seconds). The asset starts the job, records a small JSON handle
   (e.g. ``{"run_id": 123}``) as an ``AssetObservation`` on itself, and ends WITHOUT
   materializing.
2. Collector sensor. Reads new handles, polls the external system in batches, and
   requests a collect run for the same partition once a job finishes or times out.
3. Collect run (seconds). Polls once more, then materializes the asset with the
   job's metadata, or fails the run so run-failure alerts fire.

Everything lives in the code location: no custom agent image, no custom run launcher,
works on Hybrid and Serverless.

Observations don't count as updates for materializable assets in declarative
automation, so the submit step never triggers downstream assets; only the collect
run's materialization does.

Pipes on Databricks: with ``databricks_pipes_volume`` set, the job receives the Pipes
bootstrap (context inline, messages to a file on that Unity Catalog volume) as job
parameters. The collect run downloads the file and replays it through Dagster's
``PipesMessageHandler``, so metadata, check results and logs land on the collect run
as if they had streamed live.

Also supports Kubernetes Jobs, AWS Step Functions, AWS Glue jobs, AWS Batch jobs, BigQuery
queries and Redshift Data API statements the same deferred way.

Verified against the installed SDKs (not guessed): ``JobsAPI.run_now(job_id=...,
job_parameters=..., idempotency_token=...) -> Wait[Run]`` whose ``.response`` is a
``RunNowResponse(run_id=...)``; ``Run.state`` is ``RunState(life_cycle_state,
result_state, state_message)``; ``SnowflakeCursor.execute_async`` / ``.sfqid``,
``SnowflakeConnection.get_query_status`` / ``is_still_running`` / ``is_an_error``;
dbt Cloud Administrative API v2 run status codes 10 (success), 20 (error), 30 (cancelled);
``BatchV1Api.create_namespaced_job`` / ``read_namespaced_job_status`` -> ``V1Job.status``
with ``.succeeded`` / ``.failed`` / ``.active`` counts and ``.conditions`` (``V1JobCondition``
with ``type`` in ``Complete`` / ``Failed`` and ``status`` ``"True"``/``"False"``); boto3
``stepfunctions`` ``DescribeExecution`` status in ``RUNNING``, ``SUCCEEDED``, ``FAILED``,
``TIMED_OUT``, ``ABORTED``, ``PENDING_REDRIVE`` (confirmed against the installed botocore
service model); boto3 ``glue`` ``GetJobRun`` -> ``JobRun.JobRunState`` in ``STARTING``,
``RUNNING``, ``STOPPING``, ``STOPPED``, ``SUCCEEDED``, ``FAILED``, ``TIMEOUT``, ``ERROR``,
``WAITING``, ``EXPIRED`` (also confirmed against botocore; more granular than the other
backends -- see ``_GlueJobBackend`` for the exact mapping); boto3 ``batch``
``SubmitJob``/``DescribeJobs`` -> ``JobDetail.status`` in ``SUBMITTED``, ``PENDING``,
``RUNNABLE``, ``STARTING``, ``RUNNING``, ``SUCCEEDED``, ``FAILED`` (confirmed against the
installed botocore service model; ``DescribeJobs`` genuinely batches, unlike the other AWS
backends -- see ``_AwsBatchBackend.poll_many``); ``google.cloud.bigquery`` ``Client.query()``
submits via ``jobs.insert`` and returns a ``QueryJob`` immediately without blocking (confirmed
against the installed SDK: blocking only happens if ``.result()`` is called); ``QueryJob.state``
in ``PENDING``, ``RUNNING``, ``DONE``, with ``.error_result`` set on a failed ``DONE`` job;
named query parameters are ``@name`` via ``bigquery.ScalarQueryParameter`` (confirmed against the
installed SDK -- distinct from Snowflake's ``%(name)s`` pyformat style); boto3 ``redshift-data``
``ExecuteStatement``/``DescribeStatement`` -> ``Status`` in ``SUBMITTED``, ``PICKED``,
``STARTED``, ``FINISHED``, ``ABORTED``, ``FAILED`` (confirmed against the installed botocore
service model), with named parameters as a ``[{"name": ..., "value": ...}]`` list bound to
``:name`` markers in the SQL (a third, distinct parameter-binding convention).
"""
import hashlib
import json
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Iterator, List, Literal, Mapping, Optional, Sequence

import dagster as dg
from pydantic import Field

PHASE_TAG = "deferred/phase"
HANDLE_TAG = "deferred/handle"
STATE_TAG = "deferred/state"
SUBMIT_OBS_TAG = "deferred/submit_storage_id"
SUBMIT_RUN_TAG = "deferred/submit_run_id"

HANDLE_KEY = "deferred/handle"
CLOSED_KEY = "deferred/closed"
MODE_KEY = "deferred/mode"
SUBMITTED_AT_KEY = "deferred/submitted_at"
TAGS_KEY = "deferred/tags"

BACKFILL_TAG = "dagster/backfill"
# Handles travel in run tags, so keep them small.
MAX_HANDLE_CHARS = 2000

RUNNING, SUCCEEDED, FAILED, CANCELED, TIMED_OUT = "RUNNING", "SUCCEEDED", "FAILED", "CANCELED", "TIMED_OUT"


@dataclass(frozen=True)
class JobState:
    status: str
    message: str = ""
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @property
    def is_terminal(self) -> bool:
        return self.status != RUNNING


def _env(name: Optional[str], label: str) -> str:
    """Read a credential env var at run time, so an unset var never breaks code location load."""
    if not name:
        raise ValueError(f"{label} is not configured.")
    value = os.environ.get(name)
    if not value:
        raise KeyError(f"Environment variable {name!r} ({label}) is not set in this code location.")
    return value


# ---------------------------------------------------------------------------
# Backends: submit / poll / collect / cancel for one external system
# ---------------------------------------------------------------------------


class _Backend:
    kind = ""

    def submit(self, context, tokens: Mapping[str, str]) -> Dict[str, Any]:
        raise NotImplementedError

    def poll(self, handle: Mapping[str, Any]) -> JobState:
        return self.poll_many([handle])[0]

    def poll_many(self, handles: Sequence[Mapping[str, Any]]) -> List[JobState]:
        return [self.poll(h) for h in handles]

    def collect(self, context, handle: Mapping[str, Any], state: JobState) -> Iterable[Any]:
        return [dg.MaterializeResult(metadata=dict(state.metadata))]

    def cancel(self, handle: Mapping[str, Any]) -> None:
        return None


class _DatabricksBackend(_Backend):
    kind = "databricks"

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _client(self):
        from databricks.sdk import WorkspaceClient

        host = self.c.databricks.host or _env(self.c.databricks.host_env_var, "databricks.host_env_var")
        return WorkspaceClient(host=host, token=_env(self.c.databricks.token_env_var, "databricks.token_env_var"))

    def submit(self, context, tokens):
        if self.c.databricks.job_id is None:
            raise ValueError("databricks.job_id is required for backend 'databricks'.")
        params = {str(k): str(v) for k, v in _substitute_partition(dict(self.c.databricks.job_parameters or {}), tokens).items()}
        if tokens.get("partition_key"):
            params.setdefault("partition_key", tokens["partition_key"])
        handle: Dict[str, Any] = {}
        if self.c.databricks.pipes_volume:
            name = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{context.run.run_id}-{tokens.get('partition_key', '')}".strip("-"))
            path = f"{self.c.databricks.pipes_volume.rstrip('/')}/{name}.jsonl"
            params.update(_pipes_bootstrap_params(context, path))
            handle["messages_path"] = path
        # A retry of the same run and partition returns the same Databricks run.
        token = hashlib.sha1(f"{context.run.run_id}:{tokens.get('partition_key', '')}".encode()).hexdigest()
        waiter = self._client().jobs.run_now(
            job_id=int(self.c.databricks.job_id), job_parameters=params, idempotency_token=token
        )
        run_id = getattr(waiter.response, "run_id", None) if getattr(waiter, "response", None) else None
        handle["run_id"] = int(run_id if run_id is not None else waiter.run_id)
        return handle

    def poll_many(self, handles):
        client = self._client()
        return [self._state(client, h) for h in handles]

    def _state(self, client, handle):
        run = client.jobs.get_run(run_id=handle["run_id"])
        state = run.state
        life = str(state.life_cycle_state).split(".")[-1] if state and state.life_cycle_state else "PENDING"
        result = str(state.result_state).split(".")[-1] if state and state.result_state else None
        message = (state.state_message if state else "") or life
        metadata: Dict[str, Any] = {"databricks_run_id": handle["run_id"]}
        if run.run_page_url:
            metadata["databricks_run_url"] = dg.MetadataValue.url(run.run_page_url)
        if life in ("INTERNAL_ERROR", "SKIPPED"):
            return JobState(FAILED, f"{life}: {message}", metadata)
        if life != "TERMINATED":
            return JobState(RUNNING, message, metadata)
        if result == "SUCCESS":
            return JobState(SUCCEEDED, message, metadata)
        if result == "CANCELED":
            return JobState(CANCELED, message, metadata)
        return JobState(FAILED, f"{result}: {message}", metadata)

    def collect(self, context, handle, state):
        path = handle.get("messages_path")
        if not path:
            return [dg.MaterializeResult(metadata=dict(state.metadata))]
        content = self._client().files.download(path).contents.read().decode()
        return _merge_metadata(_replay_pipes_messages(context, content.splitlines()), state.metadata)

    def cancel(self, handle):
        self._client().jobs.cancel_run(run_id=handle["run_id"])


class _DbtCloudBackend(_Backend):
    kind = "dbt_cloud"
    _SUCCESS, _ERROR, _CANCELLED = 10, 20, 30

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _request(self, method: str, path: str, **kwargs) -> Dict[str, Any]:
        import requests

        if self.c.dbt_cloud.account_id is None:
            raise ValueError("dbt_cloud.account_id is required for backend 'dbt_cloud'.")
        base = self.c.dbt_cloud.base_url.rstrip("/")
        response = requests.request(
            method,
            f"{base}/api/v2/accounts/{self.c.dbt_cloud.account_id}/{path}",
            headers={
                "Authorization": f"Token {_env(self.c.dbt_cloud.auth_token_env_var, 'dbt_cloud.auth_token_env_var')}",
                "Accept": "application/json",
            },
            timeout=30,
            **kwargs,
        )
        response.raise_for_status()
        return response.json()

    def submit(self, context, tokens):
        if self.c.dbt_cloud.job_id is None:
            raise ValueError("dbt_cloud.job_id is required for backend 'dbt_cloud'.")
        body: Dict[str, Any] = {"cause": f"Dagster run {context.run.run_id}"}
        if self.c.dbt_cloud.steps_override:
            body["steps_override"] = _substitute_partition(list(self.c.dbt_cloud.steps_override), tokens)
        data = self._request("POST", f"jobs/{self.c.dbt_cloud.job_id}/run/", json=body)["data"]
        return {"run_id": int(data["id"])}

    def poll(self, handle):
        data = self._request("GET", f"runs/{handle['run_id']}/")["data"]
        status = data.get("status")
        message = data.get("status_message") or data.get("status_humanized") or ""
        metadata: Dict[str, Any] = {"dbt_cloud_run_id": handle["run_id"]}
        if data.get("href"):
            metadata["dbt_cloud_run_url"] = dg.MetadataValue.url(data["href"])
        if status == self._SUCCESS:
            return JobState(SUCCEEDED, message, metadata)
        if status == self._ERROR:
            return JobState(FAILED, message, metadata)
        if status == self._CANCELLED:
            return JobState(CANCELED, message, metadata)
        return JobState(RUNNING, message, metadata)

    def collect(self, context, handle, state):
        from collections import Counter

        metadata = dict(state.metadata)
        if self.c.dbt_cloud.fetch_run_results:
            try:
                results = self._request("GET", f"runs/{handle['run_id']}/artifacts/run_results.json").get("results", [])
                metadata["dbt_nodes"] = len(results)
                for status, n in Counter(r.get("status", "unknown") for r in results).items():
                    metadata[f"dbt_nodes_{status}"] = n
            except Exception as e:  # noqa: BLE001 - node counts are a nice-to-have
                context.log.warning(f"Could not fetch run_results.json: {e}")
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        self._request("POST", f"runs/{handle['run_id']}/cancel/")


class _SnowflakeBackend(_Backend):
    kind = "snowflake"

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _connect(self):
        import snowflake.connector

        c = self.c.snowflake
        args: Dict[str, Any] = {
            "account": c.account or _env(c.account_env_var, "snowflake.account_env_var"),
            "user": c.user or _env(c.user_env_var, "snowflake.user_env_var"),
        }
        if c.password_env_var:
            args["password"] = _env(c.password_env_var, "snowflake.password_env_var")
        if c.private_key_path_env_var:
            args["private_key_file"] = _env(c.private_key_path_env_var, "snowflake.private_key_path_env_var")
        for key, value in (("warehouse", c.warehouse), ("role", c.role),
                           ("database", c.database), ("schema", c.schema_name)):
            if value:
                args[key] = value
        return snowflake.connector.connect(**args)

    def submit(self, context, tokens):
        if not self.c.snowflake.sql:
            raise ValueError("snowflake.sql is required for backend 'snowflake'.")
        params = {"partition_key": None, "partition_date": None, "partition_start": None, "partition_end": None, **tokens}
        conn = self._connect()
        try:
            cursor = conn.cursor()
            cursor.execute_async(self.c.snowflake.sql, params, num_statements=self.c.snowflake.num_statements)
            return {"query_id": cursor.sfqid}
        finally:
            conn.close()

    def poll_many(self, handles):
        conn = self._connect()
        try:
            return [self._state(conn, h) for h in handles]
        finally:
            conn.close()

    def _state(self, conn, handle):
        query_id = handle["query_id"]
        status = conn.get_query_status(query_id)
        metadata = {"snowflake_query_id": query_id}
        if conn.is_still_running(status):
            return JobState(RUNNING, status.name, metadata)
        if conn.is_an_error(status):
            message = status.name
            try:
                conn.get_query_status_throw_if_error(query_id)
            except Exception as e:  # noqa: BLE001 - only used for the error text
                message = str(e)
            return JobState(FAILED, message, metadata)
        if status.name == "SUCCESS":
            return JobState(SUCCEEDED, status.name, metadata)
        return JobState(RUNNING, status.name, metadata)

    def collect(self, context, handle, state):
        metadata = dict(state.metadata)
        conn = self._connect()
        try:
            cursor = conn.cursor()
            cursor.get_results_from_sfqid(handle["query_id"])
            if cursor.rowcount is not None and cursor.rowcount >= 0:
                metadata["rows_affected"] = cursor.rowcount
        finally:
            conn.close()
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        conn = self._connect()
        try:
            conn.cursor().execute("SELECT SYSTEM$CANCEL_QUERY(%s)", (handle["query_id"],))
        finally:
            conn.close()


def _aws_client(service: str, region: Optional[str], region_env_var: Optional[str],
                 access_key_env_var: Optional[str], secret_key_env_var: Optional[str],
                 session_token_env_var: Optional[str]):
    """boto3 client shared by the Step Functions and Glue backends: region is explicit (literal
    value or env var, required); credentials default to boto3's own chain (IAM role, ambient env
    vars, ~/.aws/credentials) unless explicit credential env vars are set -- matching how this
    registry's other AWS components (step_functions_asset, aws_glue) let the code location's own
    role supply credentials rather than requiring them."""
    import boto3

    resolved_region = region or (_env(region_env_var, "region_env_var") if region_env_var else None)
    if not resolved_region:
        raise ValueError(f"An AWS region is required for {service} (set a *_region or *_region_env_var field).")
    session_kwargs: Dict[str, Any] = {"region_name": resolved_region}
    if access_key_env_var:
        session_kwargs["aws_access_key_id"] = _env(access_key_env_var, "access_key_env_var")
    if secret_key_env_var:
        session_kwargs["aws_secret_access_key"] = _env(secret_key_env_var, "secret_key_env_var")
    if session_token_env_var:
        session_kwargs["aws_session_token"] = _env(session_token_env_var, "session_token_env_var")
    return boto3.Session(**session_kwargs).client(service)


def _k8s_load_config(kubeconfig_file: Optional[str], kube_context: Optional[str], in_cluster: Optional[bool]) -> None:
    """Mirrors k8s_job_asset's own kubeconfig/in-cluster precedence: an explicit kubeconfig_file
    always wins; otherwise in_cluster=False loads local kubeconfig discovery (~/.kube/config or
    $KUBECONFIG); in_cluster=True or unset assumes in-cluster service-account config (this
    component's historical default, same as k8s_job_asset's execute_k8s_job path)."""
    from kubernetes import config as k8s_config

    if kubeconfig_file:
        k8s_config.load_kube_config(config_file=kubeconfig_file, context=kube_context)
    elif in_cluster is False:
        k8s_config.load_kube_config(context=kube_context)
    else:
        k8s_config.load_incluster_config()


class _KubernetesJobBackend(_Backend):
    kind = "kubernetes_job"

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _apis(self):
        from kubernetes import client as k8s_client

        _k8s_load_config(self.c.kubernetes_job.kubeconfig_file, self.c.kubernetes_job.kube_context, self.c.kubernetes_job.in_cluster)
        return k8s_client.BatchV1Api(), k8s_client.CoreV1Api()

    def submit(self, context, tokens):
        from kubernetes import client as k8s_client

        c = self.c.kubernetes_job
        if not c.image:
            raise ValueError("kubernetes_job.image is required for backend 'kubernetes_job'.")
        batch, _ = self._apis()

        # Not idempotent across a retried submit run (unlike Databricks' idempotency token): a
        # random suffix means a retry always creates a new Job rather than reusing one, same as
        # dbt Cloud and Snowflake's own retry behavior documented on retry_policy_max_retries.
        raw = f"deferred-{context.run.run_id[:8]}-{tokens.get('partition_key', '')}-{uuid.uuid4().hex[:8]}"
        name = re.sub(r"[^a-z0-9-]+", "-", raw.lower()).strip("-")[:63]

        env_vars = _substitute_partition(dict(c.env_vars or {}), tokens)
        args = _substitute_partition(list(c.args or []), tokens) or None
        limits = {k: v for k, v in {"cpu": c.cpu_limit, "memory": c.memory_limit}.items() if v}
        requests = {k: v for k, v in {"cpu": c.cpu_request, "memory": c.memory_request}.items() if v}
        resources = k8s_client.V1ResourceRequirements(limits=limits or None, requests=requests or None) if (limits or requests) else None

        container = k8s_client.V1Container(
            name="main", image=c.image, command=c.command, args=args,
            env=[k8s_client.V1EnvVar(name=k, value=str(v)) for k, v in env_vars.items()] or None,
            resources=resources, image_pull_policy=c.image_pull_policy,
        )
        pod_spec = k8s_client.V1PodSpec(
            containers=[container], restart_policy="Never", service_account_name=c.service_account_name,
        )
        job = k8s_client.V1Job(
            api_version="batch/v1", kind="Job",
            metadata=k8s_client.V1ObjectMeta(name=name, labels=c.labels or None),
            spec=k8s_client.V1JobSpec(
                template=k8s_client.V1PodTemplateSpec(
                    metadata=k8s_client.V1ObjectMeta(labels=c.labels or None), spec=pod_spec,
                ),
                backoff_limit=0,
                ttl_seconds_after_finished=c.ttl_seconds_after_finished,
            ),
        )
        batch.create_namespaced_job(namespace=c.namespace, body=job)
        return {"namespace": c.namespace, "job_name": name}

    def poll_many(self, handles):
        batch, _ = self._apis()
        return [self._state(batch, h) for h in handles]

    def _state(self, batch, handle):
        status = batch.read_namespaced_job_status(name=handle["job_name"], namespace=handle["namespace"]).status
        metadata: Dict[str, Any] = {"kubernetes_job_name": handle["job_name"], "kubernetes_namespace": handle["namespace"]}
        conditions = {cond.type: (cond.status, cond.message) for cond in (status.conditions or [])}
        # Conditions are the more reliable terminal signal (confirmed live: a Job can show
        # succeeded=0/failed=0 for a moment after its last pod exits, before the condition lands);
        # raw succeeded/failed counts are the fallback for older clusters whose Jobs lack them.
        if conditions.get("Complete", (None, None))[0] == "True":
            return JobState(SUCCEEDED, "Complete", metadata)
        if conditions.get("Failed", (None, None))[0] == "True":
            return JobState(FAILED, conditions["Failed"][1] or "Failed", metadata)
        if (status.succeeded or 0) > 0:
            return JobState(SUCCEEDED, "succeeded", metadata)
        if (status.failed or 0) > 0:
            return JobState(FAILED, "failed", metadata)
        return JobState(RUNNING, "active" if status.active else "pending", metadata)

    def collect(self, context, handle, state):
        metadata = dict(state.metadata)
        if self.c.kubernetes_job.fetch_pod_logs:
            try:
                _, core = self._apis()
                pods = core.list_namespaced_pod(namespace=handle["namespace"], label_selector=f"job-name={handle['job_name']}")
                if pods.items:
                    log_text = core.read_namespaced_pod_log(
                        name=pods.items[0].metadata.name, namespace=handle["namespace"],
                        tail_lines=self.c.kubernetes_job.log_tail_lines,
                    )
                    metadata["kubernetes_pod_log_tail"] = dg.MetadataValue.text(log_text[-8000:])
            except Exception as e:  # noqa: BLE001 - pod logs are a nice-to-have
                context.log.warning(f"Could not fetch pod logs for job {handle['job_name']}: {e}")
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        from kubernetes import client as k8s_client

        batch, _ = self._apis()
        batch.delete_namespaced_job(
            name=handle["job_name"], namespace=handle["namespace"],
            body=k8s_client.V1DeleteOptions(propagation_policy="Background"),
        )


class _StepFunctionsBackend(_Backend):
    kind = "step_functions"
    # Confirmed against the installed botocore service model's DescribeExecution output shape.
    # PENDING_REDRIVE is a non-terminal state (the execution failed/timed out but is queued for a
    # redrive/retry) -- treated as RUNNING rather than FAILED so the collect run doesn't fire
    # while AWS may still bring the execution to a real terminal status.
    _TERMINAL = {"SUCCEEDED": SUCCEEDED, "FAILED": FAILED, "TIMED_OUT": TIMED_OUT, "ABORTED": CANCELED}

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _client(self):
        c = self.c.step_functions
        return _aws_client(
            "stepfunctions", c.aws_region, c.aws_region_env_var,
            c.aws_access_key_id_env_var, c.aws_secret_access_key_env_var,
            c.aws_session_token_env_var,
        )

    def submit(self, context, tokens):
        c = self.c.step_functions
        if not c.state_machine_arn:
            raise ValueError("step_functions.state_machine_arn is required for backend 'step_functions'.")
        payload = _substitute_partition(dict(c.input or {}), tokens)
        name = f"dagster-{context.run.run_id[:8]}-{uuid.uuid4().hex[:8]}"
        response = self._client().start_execution(
            stateMachineArn=c.state_machine_arn, name=name, input=json.dumps(payload),
        )
        return {"execution_arn": response["executionArn"]}

    # poll_many is left as the base class default (one poll() call per handle): confirmed via the
    # installed botocore stepfunctions service model that DescribeExecution takes a single
    # executionArn and there is no batch-describe operation, unlike Databricks' get_run (also
    # single) which this component already polls one-by-one for the same reason.
    def poll(self, handle):
        description = self._client().describe_execution(executionArn=handle["execution_arn"])
        status = description["status"]
        metadata = {"step_functions_execution_arn": handle["execution_arn"]}
        if status in ("RUNNING", "PENDING_REDRIVE"):
            return JobState(RUNNING, status, metadata)
        return JobState(self._TERMINAL.get(status, FAILED), status, metadata)

    def collect(self, context, handle, state):
        metadata = dict(state.metadata)
        description = self._client().describe_execution(executionArn=handle["execution_arn"])
        raw_output = description.get("output")
        if raw_output is not None:
            try:
                metadata["step_functions_output"] = dg.MetadataValue.json(json.loads(raw_output))
            except (TypeError, ValueError):
                metadata["step_functions_output"] = dg.MetadataValue.text(str(raw_output))
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        self._client().stop_execution(executionArn=handle["execution_arn"])


class _GlueJobBackend(_Backend):
    kind = "glue_job"
    # Confirmed against the installed botocore glue service model's GetJobRun output shape.
    # Glue has more granular states than the other backends: STARTING/WAITING/STOPPING are
    # in-progress (not yet a final outcome); STOPPED is a successful cancel (-> CANCELED, not
    # FAILED); TIMEOUT is this run's own execution timeout (-> this component's TIMED_OUT, not
    # FAILED, so it reads the same as this component's own timeout_seconds path); ERROR/EXPIRED
    # are both terminal failures with no separate JobState status of their own, so both map FAILED.
    _RUNNING_STATES = {"STARTING", "RUNNING", "WAITING", "STOPPING"}
    _TERMINAL = {"SUCCEEDED": SUCCEEDED, "STOPPED": CANCELED, "TIMEOUT": TIMED_OUT, "FAILED": FAILED, "ERROR": FAILED, "EXPIRED": FAILED}

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _client(self):
        c = self.c.glue_job
        return _aws_client(
            "glue", c.aws_region, c.aws_region_env_var,
            c.aws_access_key_id_env_var, c.aws_secret_access_key_env_var,
            c.aws_session_token_env_var,
        )

    def submit(self, context, tokens):
        c = self.c.glue_job
        if not c.job_name:
            raise ValueError("glue_job.job_name is required for backend 'glue_job'.")
        args = {str(k): str(v) for k, v in _substitute_partition(dict(c.arguments or {}), tokens).items()}
        response = self._client().start_job_run(JobName=c.job_name, Arguments=args)
        return {"job_name": c.job_name, "run_id": response["JobRunId"]}

    # poll_many is left as the base class default: confirmed via the installed botocore glue
    # service model that GetJobRun takes a single JobName+RunId and Glue has no batch-describe
    # operation for job RUNS (BatchGetJobs only covers job DEFINITIONS, a different resource).
    def poll(self, handle):
        run = self._client().get_job_run(JobName=handle["job_name"], RunId=handle["run_id"])["JobRun"]
        state = run.get("JobRunState", "")
        metadata = {"glue_job_run_id": handle["run_id"]}
        if state in self._RUNNING_STATES:
            return JobState(RUNNING, state, metadata)
        return JobState(self._TERMINAL.get(state, FAILED), run.get("ErrorMessage") or state, metadata)

    def collect(self, context, handle, state):
        run = self._client().get_job_run(JobName=handle["job_name"], RunId=handle["run_id"])["JobRun"]
        metadata = dict(state.metadata)
        metadata["glue_execution_time_seconds"] = run.get("ExecutionTime") or 0
        if run.get("MaxCapacity") is not None:
            metadata["glue_max_capacity"] = run["MaxCapacity"]
        if run.get("WorkerType"):
            metadata["glue_worker_type"] = run["WorkerType"]
        if run.get("NumberOfWorkers") is not None:
            metadata["glue_number_of_workers"] = run["NumberOfWorkers"]
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        self._client().batch_stop_job_run(JobName=handle["job_name"], JobRunIds=[handle["run_id"]])


class _AwsBatchBackend(_Backend):
    kind = "aws_batch"
    # Confirmed against the installed botocore batch service model's JobDetail.status enum:
    # SUBMITTED, PENDING, RUNNABLE, STARTING, RUNNING are all in-progress; SUCCEEDED/FAILED are
    # the only two terminal states AWS Batch has (no separate "cancelled" status -- a terminated
    # job that hadn't started yet still lands on FAILED with a statusReason explaining why).
    _RUNNING_STATES = {"SUBMITTED", "PENDING", "RUNNABLE", "STARTING", "RUNNING"}
    _TERMINAL = {"SUCCEEDED": SUCCEEDED, "FAILED": FAILED}
    # AWS Batch's documented DescribeJobs limit (not encoded in the botocore service model itself).
    _MAX_DESCRIBE_JOBS = 100

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _client(self):
        c = self.c.aws_batch
        return _aws_client(
            "batch", c.aws_region, c.aws_region_env_var,
            c.aws_access_key_id_env_var, c.aws_secret_access_key_env_var,
            c.aws_session_token_env_var,
        )

    def submit(self, context, tokens):
        c = self.c.aws_batch
        if not c.job_queue:
            raise ValueError("aws_batch.job_queue is required for backend 'aws_batch'.")
        if not c.job_definition:
            raise ValueError("aws_batch.job_definition is required for backend 'aws_batch'.")
        prefix = c.job_name_prefix or "dagster"
        raw = f"{prefix}-{context.run.run_id[:8]}-{tokens.get('partition_key', '')}-{uuid.uuid4().hex[:8]}"
        name = re.sub(r"[^A-Za-z0-9_-]+", "-", raw).strip("-")[:128]

        kwargs: Dict[str, Any] = {"jobName": name, "jobQueue": c.job_queue, "jobDefinition": c.job_definition}
        params = {str(k): str(v) for k, v in _substitute_partition(dict(c.parameters or {}), tokens).items()}
        if params:
            kwargs["parameters"] = params

        container_overrides: Dict[str, Any] = {}
        if c.command_override:
            container_overrides["command"] = list(_substitute_partition(list(c.command_override), tokens))
        if c.environment_overrides:
            env = _substitute_partition(dict(c.environment_overrides), tokens)
            container_overrides["environment"] = [{"name": str(k), "value": str(v)} for k, v in env.items()]
        if container_overrides:
            kwargs["containerOverrides"] = container_overrides

        response = self._client().submit_job(**kwargs)
        return {"job_id": response["jobId"]}

    def poll_many(self, handles):
        if not handles:
            return []
        client = self._client()
        job_ids = [h["job_id"] for h in handles]
        jobs_by_id: Dict[str, Any] = {}
        for i in range(0, len(job_ids), self._MAX_DESCRIBE_JOBS):
            chunk = job_ids[i : i + self._MAX_DESCRIBE_JOBS]
            for job in client.describe_jobs(jobs=chunk)["jobs"]:
                jobs_by_id[job["jobId"]] = job
        return [self._state(jobs_by_id.get(h["job_id"]), h["job_id"]) for h in handles]

    def _state(self, job, job_id):
        metadata: Dict[str, Any] = {"aws_batch_job_id": job_id}
        if job is None:
            # Not yet visible to DescribeJobs (eventual consistency right after SubmitJob).
            return JobState(RUNNING, "not yet visible", metadata)
        status = job.get("status", "")
        if status in self._RUNNING_STATES:
            return JobState(RUNNING, status, metadata)
        return JobState(self._TERMINAL.get(status, FAILED), job.get("statusReason") or status, metadata)

    def collect(self, context, handle, state):
        job = self._client().describe_jobs(jobs=[handle["job_id"]])["jobs"][0]
        metadata = dict(state.metadata)
        container = job.get("container") or {}
        if container.get("exitCode") is not None:
            metadata["aws_batch_exit_code"] = container["exitCode"]
        if job.get("startedAt") is not None:
            metadata["aws_batch_started_at"] = job["startedAt"]
        if job.get("stoppedAt") is not None:
            metadata["aws_batch_stopped_at"] = job["stoppedAt"]
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        self._client().terminate_job(jobId=handle["job_id"], reason="Cancelled by deferred_external_job (timeout_seconds exceeded).")


class _BigQueryBackend(_Backend):
    kind = "bigquery"
    # Confirmed against the installed google-cloud-bigquery SDK: QueryJob.state is one of
    # PENDING, RUNNING, DONE (confirmed via the base _AsyncJob.state property's docstring);
    # a DONE job can still be a failure, checked via error_result.
    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _client(self):
        from google.cloud import bigquery

        c = self.c.bigquery
        credentials = None
        if c.credentials_path_env_var:
            from google.oauth2 import service_account

            path = _env(c.credentials_path_env_var, "bigquery.credentials_path_env_var")
            credentials = service_account.Credentials.from_service_account_file(path)
        return bigquery.Client(project=c.project, location=c.location, credentials=credentials)

    def submit(self, context, tokens):
        from google.cloud import bigquery

        c = self.c.bigquery
        if not c.sql:
            raise ValueError("bigquery.sql is required for backend 'bigquery'.")
        client = self._client()
        # Named parameters (@name), BigQuery's own placeholder style -- distinct from Snowflake's
        # %(name)s pyformat and Redshift Data API's {"name": ..., "value": ...} list. Always bound
        # (None when unpartitioned or the dimension doesn't apply), same as _SnowflakeBackend.submit.
        params = {"partition_key": None, "partition_date": None, "partition_start": None, "partition_end": None, **tokens}
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter(name, "STRING", value) for name, value in params.items()],
        )
        if c.dataset:
            job_config.default_dataset = bigquery.DatasetReference(c.project or client.project, c.dataset)
        # .query() submits via jobs.insert and returns immediately with a QueryJob; it does not
        # block on completion (that only happens if .result() is called, which this component
        # never does until collect()). The job keeps running in BigQuery regardless.
        job = client.query(c.sql, job_config=job_config, location=c.location)
        return {"job_id": job.job_id, "project": job.project, "location": job.location}

    def poll(self, handle):
        job = self._client().get_job(handle["job_id"], project=handle.get("project"), location=handle.get("location"))
        metadata: Dict[str, Any] = {"bigquery_job_id": handle["job_id"]}
        if job.state != "DONE":
            return JobState(RUNNING, job.state or "PENDING", metadata)
        if job.error_result:
            message = job.error_result.get("message") or str(job.error_result)
            return JobState(FAILED, message, metadata)
        return JobState(SUCCEEDED, "DONE", metadata)

    def collect(self, context, handle, state):
        client = self._client()
        job = client.get_job(handle["job_id"], project=handle.get("project"), location=handle.get("location"))
        metadata = dict(state.metadata)
        if job.total_bytes_processed is not None:
            metadata["bigquery_bytes_processed"] = job.total_bytes_processed
        if job.total_bytes_billed is not None:
            metadata["bigquery_bytes_billed"] = job.total_bytes_billed
        try:
            rows = job.result()  # Already DONE, so this returns immediately (no further waiting).
            if rows.total_rows is not None:
                metadata["bigquery_total_rows"] = rows.total_rows
        except Exception as e:  # noqa: BLE001 - row count is a nice-to-have
            context.log.warning(f"Could not fetch result row count for job {handle['job_id']}: {e}")
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        self._client().cancel_job(handle["job_id"], project=handle.get("project"), location=handle.get("location"))


class _RedshiftDataBackend(_Backend):
    kind = "redshift_data"
    # Confirmed against the installed botocore redshift-data service model's DescribeStatement
    # Status enum: SUBMITTED, PICKED, STARTED are in-progress; FINISHED is success; ABORTED is a
    # cancellation; FAILED is a failure. ("ALL" also appears in the enum but is a filter value for
    # ListStatements, never a real per-statement status.)
    _RUNNING_STATES = {"SUBMITTED", "PICKED", "STARTED"}
    _TERMINAL = {"FINISHED": SUCCEEDED, "ABORTED": CANCELED, "FAILED": FAILED}

    def __init__(self, c: "DeferredExternalJobComponent"):
        self.c = c

    def _client(self):
        c = self.c.redshift_data
        return _aws_client(
            "redshift-data", c.aws_region, c.aws_region_env_var,
            c.aws_access_key_id_env_var, c.aws_secret_access_key_env_var,
            c.aws_session_token_env_var,
        )

    def submit(self, context, tokens):
        c = self.c.redshift_data
        if not c.sql:
            raise ValueError("redshift_data.sql is required for backend 'redshift_data'.")
        if not c.database:
            raise ValueError("redshift_data.database is required for backend 'redshift_data'.")
        if bool(c.cluster_identifier) == bool(c.workgroup_name):
            raise ValueError(
                "Set exactly one of redshift_data.cluster_identifier (provisioned cluster) or "
                "redshift_data.workgroup_name (Redshift Serverless), not both and not neither."
            )
        if c.cluster_identifier and not (c.db_user or c.secret_arn):
            raise ValueError(
                "redshift_data.cluster_identifier requires either redshift_data.db_user "
                "(temporary IAM credentials) or redshift_data.secret_arn (Secrets Manager auth)."
            )

        kwargs: Dict[str, Any] = {"Database": c.database, "Sql": c.sql}
        if c.cluster_identifier:
            kwargs["ClusterIdentifier"] = c.cluster_identifier
            if c.db_user:
                kwargs["DbUser"] = c.db_user
        if c.workgroup_name:
            kwargs["WorkgroupName"] = c.workgroup_name
        if c.secret_arn:
            kwargs["SecretArn"] = c.secret_arn
        # Redshift Data API's own parameter style: a list of {"name": ..., "value": ...} dicts,
        # bound in the SQL as :name -- distinct from Snowflake's %(name)s and BigQuery's @name.
        # Unlike _SnowflakeBackend.submit, only tokens that actually apply to this run are bound:
        # the Data API errors on a Parameters entry with no matching :name marker in the SQL, so
        # the always-four-keys-with-None pattern Snowflake uses isn't safe here.
        if tokens:
            kwargs["Parameters"] = [{"name": k, "value": str(v)} for k, v in tokens.items()]

        response = self._client().execute_statement(**kwargs)
        return {"statement_id": response["Id"]}

    def poll(self, handle):
        description = self._client().describe_statement(Id=handle["statement_id"])
        status = description["Status"]
        metadata = {"redshift_data_statement_id": handle["statement_id"]}
        if status in self._RUNNING_STATES:
            return JobState(RUNNING, status, metadata)
        message = description.get("Error") or status
        return JobState(self._TERMINAL.get(status, FAILED), message, metadata)

    def collect(self, context, handle, state):
        description = self._client().describe_statement(Id=handle["statement_id"])
        metadata = dict(state.metadata)
        if description.get("ResultRows") is not None:
            metadata["redshift_data_result_rows"] = description["ResultRows"]
        if description.get("ResultSize") is not None:
            metadata["redshift_data_result_size"] = description["ResultSize"]
        return [dg.MaterializeResult(metadata=metadata)]

    def cancel(self, handle):
        self._client().cancel_statement(Id=handle["statement_id"])


_BACKENDS = {
    "databricks": _DatabricksBackend, "dbt_cloud": _DbtCloudBackend, "snowflake": _SnowflakeBackend,
    "kubernetes_job": _KubernetesJobBackend, "step_functions": _StepFunctionsBackend, "glue_job": _GlueJobBackend,
    "aws_batch": _AwsBatchBackend, "bigquery": _BigQueryBackend, "redshift_data": _RedshiftDataBackend,
}


# ---------------------------------------------------------------------------
# Pipes replay: a Pipes session split across the submit and collect runs
# ---------------------------------------------------------------------------


def _pipes_bootstrap_params(context, messages_path: str) -> Dict[str, str]:
    """Params for ``open_dagster_pipes(params_loader=PipesMappingParamsLoader(...))``: context inline,
    messages to a file the job writes. Keys match the env vars ``PipesEnvVarParamsLoader`` reads."""
    from dagster._core.pipes.context import build_external_execution_context_data
    from dagster_pipes import DAGSTER_PIPES_CONTEXT_ENV_VAR, DAGSTER_PIPES_MESSAGES_ENV_VAR, encode_param

    return {
        DAGSTER_PIPES_CONTEXT_ENV_VAR: encode_param({"data": build_external_execution_context_data(context, None)}),
        DAGSTER_PIPES_MESSAGES_ENV_VAR: encode_param({"path": messages_path}),
    }


def _replay_pipes_messages(context, lines: Iterable[str]) -> List[Any]:
    """Process a Pipes message log (one JSON message per line) as if it had streamed live."""
    from contextlib import contextmanager

    from dagster._core.pipes.context import PipesMessageHandler

    class _ReplayReader(dg.PipesMessageReader):
        @contextmanager
        def read_messages(self, handler):
            yield {}

        def no_messages_debug_text(self) -> str:
            return "The external job wrote no Pipes messages."

    handler = PipesMessageHandler(context, _ReplayReader())
    count = 0
    for line in lines:
        if line.strip():
            handler.handle_message(json.loads(line))
            count += 1
    if count == 0:
        context.log.warning("The external job wrote no Pipes messages.")
    elif not handler.received_closed_message:
        context.log.warning("The Pipes message log has no 'closed' message; it may be truncated.")
    return list(handler.get_reported_results())


def _merge_metadata(results: Sequence[Any], extra: Mapping[str, Any]) -> List[Any]:
    """Add job-level metadata (run URL, ids) to every materialization the job reported."""
    merged = []
    for r in results:
        if isinstance(r, dg.MaterializeResult) and extra:
            r = dg.MaterializeResult(
                asset_key=r.asset_key, metadata={**extra, **(r.metadata or {})},
                check_results=r.check_results, data_version=r.data_version, tags=r.tags,
            )
        merged.append(r)
    return merged


# ---------------------------------------------------------------------------
# Submit / collect phases of the asset
# ---------------------------------------------------------------------------


def _partition(context) -> Optional[str]:
    if context.has_partition_key:
        return context.partition_key
    if context.has_partition_key_range:
        raise dg.Failure("Deferred external jobs run one partition per run; don't use a single-run backfill policy.")
    return None


def _propagated_tags(tags: Mapping[str, str]) -> Dict[str, str]:
    """Tags the collect run inherits: the backfill id and the user's own tags."""
    return {k: v for k, v in tags.items() if k == BACKFILL_TAG or not k.startswith(("dagster/", "deferred/", ".dagster"))}


def _in_flight(context, backend: _Backend, key: dg.AssetKey, partition: Optional[str], timeout_seconds: float):
    records = context.instance.fetch_observations(
        dg.AssetRecordsFilter(asset_key=key, asset_partitions=[partition] if partition is not None else None), limit=1
    ).records
    if not records or records[0].asset_observation is None:
        return None
    metadata = records[0].asset_observation.metadata
    if HANDLE_KEY not in metadata or time.time() - float(metadata[SUBMITTED_AT_KEY].value) > timeout_seconds:
        return None
    # Ask the backend: a collect run that never started leaves no "closed" record behind.
    try:
        if backend.poll(dict(metadata[HANDLE_KEY].value)).is_terminal:
            return None
    except Exception as e:  # noqa: BLE001 - when unsure, submit rather than block
        context.log.warning(f"Could not check the previous job ({e}); submitting a new one.")
        return None
    return records[0]


def _submit_phase(context, backend: _Backend, key: dg.AssetKey, c: "DeferredExternalJobComponent", wait: bool) -> Iterator[Any]:
    partition = _partition(context)
    if c.skip_if_in_flight and not wait:
        in_flight = _in_flight(context, backend, key, partition, c.timeout_seconds)
        if in_flight is not None:
            context.log.info(f"A job for this partition is already running (submitted by run {in_flight.run_id}). Skipping.")
            return

    handle = backend.submit(context, _partition_vars(context))
    encoded = json.dumps(handle, sort_keys=True)
    if len(encoded) > MAX_HANDLE_CHARS:
        backend.cancel(handle)
        raise dg.Failure(f"Handle is {len(encoded)} characters; the limit is {MAX_HANDLE_CHARS}.")

    submitted_at = time.time()
    yield dg.AssetObservation(
        asset_key=key,
        partition=partition,
        metadata={
            HANDLE_KEY: dg.MetadataValue.json(handle),
            SUBMITTED_AT_KEY: dg.MetadataValue.float(submitted_at),
            MODE_KEY: "wait" if wait else "defer",
            TAGS_KEY: dg.MetadataValue.json(_propagated_tags(context.run.tags)),
        },
    )
    if not wait:
        context.log.info(f"Submitted {backend.kind} job {encoded}; the collector sensor will materialize it when it finishes.")
        return

    context.log.info(f"Submitted {backend.kind} job {encoded}; waiting in-process (asset backfill run).")
    while True:
        state = backend.poll(handle)
        if state.is_terminal:
            break
        if time.time() - submitted_at > c.timeout_seconds:
            state = JobState(TIMED_OUT, f"No result after {c.timeout_seconds:.0f}s")
            break
        time.sleep(c.wait_poll_interval_seconds)
    yield from _finish(context, backend, key, partition, handle, state, closes=None)


def _collect_phase(context, backend: _Backend, key: dg.AssetKey) -> Iterator[Any]:
    tags = context.run.tags
    handle = json.loads(tags[HANDLE_TAG])
    if tags.get(STATE_TAG) == TIMED_OUT:
        state = JobState(TIMED_OUT, "The external job did not finish before the timeout.")
    else:
        state = backend.poll(handle)
        if not state.is_terminal:
            raise dg.Failure(f"External job {handle} is still running ({state.message}).")
    yield from _finish(context, backend, key, _partition(context), handle, state, closes=tags.get(SUBMIT_OBS_TAG))


def _finish(context, backend: _Backend, key, partition, handle, state: JobState, closes: Optional[str]) -> Iterator[Any]:
    # Recorded before any failure, so a failed job doesn't block resubmission.
    yield dg.AssetObservation(
        asset_key=key,
        partition=partition,
        metadata={CLOSED_KEY: closes or "in-process", "deferred/status": state.status, "deferred/message": state.message[:1000]},
    )
    if state.status == TIMED_OUT:
        try:
            backend.cancel(handle)
        except Exception as e:  # noqa: BLE001 - cancelling is best effort
            context.log.warning(f"Could not cancel timed-out job {handle}: {e}")
    if state.status != SUCCEEDED:
        raise dg.Failure(
            description=f"{backend.kind} job {state.status.lower()}: {state.message}",
            metadata={"handle": dg.MetadataValue.json(dict(handle))},
        )
    materialized = False
    for result in backend.collect(context, handle, state):
        materialized = materialized or isinstance(result, dg.MaterializeResult)
        yield result
    if not materialized:
        yield dg.MaterializeResult(metadata=dict(state.metadata))


# ---------------------------------------------------------------------------
# Collector sensor
# ---------------------------------------------------------------------------


def _load_cursor(raw: Optional[str]) -> Dict[str, Any]:
    data = json.loads(raw) if raw else {}
    return {"after": data.get("after"), "pending": data.get("pending", {})}


def _ingest(instance, key: dg.AssetKey, cursor: Dict[str, Any]) -> None:
    while True:
        result = instance.fetch_observations(
            dg.AssetRecordsFilter(asset_key=key, after_storage_id=cursor["after"]), limit=500, ascending=True
        )
        for record in result.records:
            cursor["after"] = record.storage_id
            obs = record.asset_observation
            if obs is None:
                continue
            md = obs.metadata
            if CLOSED_KEY in md:
                cursor["pending"].pop(str(md[CLOSED_KEY].value), None)
            elif HANDLE_KEY in md and md[MODE_KEY].value == "defer":
                cursor["pending"][str(record.storage_id)] = {
                    "handle": dict(md[HANDLE_KEY].value),
                    "partition": obs.partition,
                    "run_id": record.run_id,
                    "submitted_at": float(md[SUBMITTED_AT_KEY].value),
                    "tags": dict(md[TAGS_KEY].value) if TAGS_KEY in md else {},
                    "polled_at": 0.0,
                }
        if not result.has_more:
            return


def evaluate_collector(context, backend: _Backend, key: dg.AssetKey, *, timeout_seconds: float,
                       max_polls_per_tick: int, now: Optional[float] = None) -> dg.SensorResult:
    cursor = _load_cursor(context.cursor)
    _ingest(context.instance, key, cursor)
    now = time.time() if now is None else now
    pending = cursor["pending"]

    # Least recently polled first, so a long backlog is worked through over several ticks.
    batch = sorted(pending, key=lambda sid: (pending[sid]["polled_at"], int(sid)))[:max_polls_per_tick]
    states: Dict[str, JobState] = {
        sid: JobState(TIMED_OUT, "timed out") for sid in batch if now - pending[sid]["submitted_at"] > timeout_seconds
    }
    to_poll = [sid for sid in batch if sid not in states]
    if to_poll:
        try:
            polled = backend.poll_many([pending[sid]["handle"] for sid in to_poll])
        except Exception as e:  # noqa: BLE001 - a backend outage must not drop pending jobs
            context.log.warning(f"Polling {backend.kind} failed; will retry next tick: {e}")
            polled = []
        for sid, state in zip(to_poll, polled, strict=False):  # empty after an outage
            pending[sid]["polled_at"] = now
            states[sid] = state

    run_requests = []
    for sid, state in states.items():
        if not state.is_terminal:
            continue
        entry = pending.pop(sid)
        run_requests.append(
            dg.RunRequest(
                run_key=f"deferred-collect-{sid}",
                asset_selection=[key],
                partition_key=entry["partition"],
                tags={
                    **entry["tags"],
                    PHASE_TAG: "collect",
                    HANDLE_TAG: json.dumps(entry["handle"], sort_keys=True),
                    STATE_TAG: state.status,
                    SUBMIT_OBS_TAG: sid,
                    SUBMIT_RUN_TAG: entry["run_id"],
                },
            )
        )
    if pending or run_requests:
        context.log.info(f"{len(run_requests)} {backend.kind} job(s) finished; {len(pending)} still running.")
    return dg.SensorResult(run_requests=run_requests, cursor=json.dumps(cursor, sort_keys=True))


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


# ---------------------------------------------------------------------------
# Per-backend nested config blocks
#
# Each backend's own fields live under one nested dg.Model field on the component
# (e.g. `databricks:`, `dbt_cloud:`), instead of a `{backend}_*`-prefixed flat field
# directly on the component. Dagster's Resolver loads a nested dg.Model natively from
# nested YAML -- no custom resolution logic needed (same pattern as
# sql_server_stored_procedure_workspace's `connection: SqlServerConnectionConfig`).
#
# A field that needed shape-coercion under the old flat name (e.g. databricks_job_parameters
# accepting a numeric-looking YAML scalar as a dict value) gets its own small
# @model_validator(mode="before") on ITS OWN nested class, rather than the top-level
# component reaching into a nested sub-dict. Confirmed live (not assumed) that a nested
# dg.Model's own model_validator(mode="before") is actually invoked by the real Resolver
# YAML-loading path (dagster.components.testing.create_defs_folder_sandbox + build_all_defs),
# with the raw pre-coercion dict -- same mechanism this repo already confirmed matters for
# soda_check and sql_server_stored_procedure_workspace's own Resolver quirks.
# ---------------------------------------------------------------------------


class DatabricksConfig(dg.Model):
    """Databricks connection and job to trigger with ``run_now``."""

    host: Optional[str] = Field(default=None, description="Databricks workspace URL, e.g. 'https://dbc-abc123.cloud.databricks.com'. Set this or host_env_var.")
    host_env_var: Optional[str] = Field(default=None, description="Env var holding the Databricks workspace URL.", json_schema_extra={"ui:widget": "env_var"})
    token_env_var: Optional[str] = Field(default=None, description="Env var holding a Databricks access token. Read at run time.", json_schema_extra={"ui:widget": "env_var"})
    job_id: Optional[int] = Field(default=None, description="Databricks job to trigger with run_now.")
    job_parameters: Optional[Dict[str, str]] = Field(default=None, description="Job parameters for run_now. {partition_key}, {partition_date}, {partition_start} and {partition_end} are filled in; partitioned runs also get a partition_key parameter.")
    pipes_volume: Optional[str] = Field(default=None, description="Unity Catalog volume path, e.g. '/Volumes/main/ops/dagster_pipes'. Enables Dagster Pipes: the job receives DAGSTER_PIPES_CONTEXT and DAGSTER_PIPES_MESSAGES job parameters and writes its messages there; the collect run replays them.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, strs=("job_parameters",))


class DbtCloudConfig(dg.Model):
    """dbt Cloud account, job and auth."""

    account_id: Optional[int] = Field(default=None, description="dbt Cloud account ID (numeric).")
    job_id: Optional[int] = Field(default=None, description="dbt Cloud job to trigger.")
    auth_token_env_var: Optional[str] = Field(default=None, description="Env var holding the dbt Cloud API token. Read at run time.", json_schema_extra={"ui:widget": "env_var"})
    base_url: str = Field(default="https://cloud.getdbt.com", description="Your dbt Cloud access URL, e.g. 'https://ab123.us1.dbt.com'.")
    steps_override: Optional[List[str]] = Field(default=None, description="Per-run steps_override. Partition tokens are filled in, e.g. \"dbt build --vars '{day: {partition_date}}'\".")
    fetch_run_results: bool = Field(default=True, description="On success, read run_results.json and record node counts by status.")


class SnowflakeConfig(dg.Model):
    """Snowflake connection and statement to run asynchronously."""

    account: Optional[str] = Field(default=None, description="Snowflake account identifier. Set this or account_env_var.")
    account_env_var: Optional[str] = Field(default=None, description="Env var holding the Snowflake account identifier.", json_schema_extra={"ui:widget": "env_var"})
    user: Optional[str] = Field(default=None, description="Snowflake username. Set this or user_env_var.")
    user_env_var: Optional[str] = Field(default=None, description="Env var holding the Snowflake username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the Snowflake password or a programmatic access token.", json_schema_extra={"ui:widget": "env_var"})
    private_key_path_env_var: Optional[str] = Field(default=None, description="Env var holding the path to an RSA private key file, for key-pair auth.", json_schema_extra={"ui:widget": "env_var"})
    warehouse: Optional[str] = Field(default=None, description="Warehouse to run the statement on.")
    role: Optional[str] = Field(default=None, description="Role to run the statement as.")
    database: Optional[str] = Field(default=None, description="Default database.")
    schema_name: Optional[str] = Field(default=None, description="Default schema.")
    sql: Optional[str] = Field(default=None, description="Statement to run asynchronously. Bind partition values with %(partition_key)s, %(partition_date)s, %(partition_start)s or %(partition_end)s. Async queries outlive the session only while ABORT_DETACHED_QUERY is FALSE (Snowflake's default).")
    num_statements: int = Field(default=1, description="Number of statements in sql; 0 allows any number.")


class KubernetesJobConfig(dg.Model):
    """Kubernetes Job spec and kubeconfig/in-cluster resolution."""

    image: Optional[str] = Field(default=None, description="Container image to run, e.g. 'my-registry/my-job:v1'. Required for backend 'kubernetes_job'.")
    command: Optional[List[str]] = Field(default=None, description="Override container command.")
    args: Optional[List[str]] = Field(default=None, description="Container args. {partition_key}, {partition_date}, {partition_start} and {partition_end} are filled in.")
    namespace: str = Field(default="default", description="Kubernetes namespace the Job is created in.")
    env_vars: Optional[Dict[str, str]] = Field(default=None, description="Env vars injected into the container. Partition tokens are filled in.")
    labels: Optional[Dict[str, str]] = Field(default=None, description="Kubernetes labels applied to the Job and its Pod template.")
    service_account_name: Optional[str] = Field(default=None, description="Kubernetes service account the Job's Pod runs under. Defaults to the namespace's 'default' service account.")
    image_pull_policy: Optional[str] = Field(default=None, description="Override the image pull policy, e.g. 'Always', 'IfNotPresent', 'Never'.")
    cpu_limit: Optional[str] = Field(default=None, description="CPU limit, e.g. '1000m'.")
    memory_limit: Optional[str] = Field(default=None, description="Memory limit, e.g. '2Gi'.")
    cpu_request: Optional[str] = Field(default=None, description="CPU request, e.g. '500m' -- the guaranteed minimum, as distinct from cpu_limit's ceiling.")
    memory_request: Optional[str] = Field(default=None, description="Memory request, e.g. '1Gi'.")
    ttl_seconds_after_finished: Optional[int] = Field(default=None, description="Kubernetes' own .spec.ttlSecondsAfterFinished -- the cluster's TTL controller deletes the finished Job after this long, regardless of success or failure.")
    fetch_pod_logs: bool = Field(default=True, description="On success, fetch the last log_tail_lines of the Job's pod log as materialization metadata.")
    log_tail_lines: int = Field(default=200, description="Pod log lines fetched when fetch_pod_logs is set.")
    kubeconfig_file: Optional[str] = Field(default=None, description="Path to a kubeconfig file for out-of-cluster execution (e.g. a local dev machine or a CI runner outside the target cluster). When set, in-cluster config loading is disabled in favor of this file.")
    kube_context: Optional[str] = Field(default=None, description="Context within kubeconfig_file to use. Ignored if that field is unset.")
    in_cluster: Optional[bool] = Field(default=None, description="Force in-cluster service-account config (True) or local kubeconfig discovery -- ~/.kube/config or $KUBECONFIG -- (False) when kubeconfig_file is unset. Leave unset to assume in-cluster (this component's historical default, matching k8s_job_asset's execute_k8s_job path).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("command", "args"), tags=("labels",), strs=("env_vars",))


class StepFunctionsConfig(dg.Model):
    """AWS Step Functions state machine to start, and AWS region/credentials."""

    state_machine_arn: Optional[str] = Field(default=None, description="ARN of the Step Functions state machine to start. Required for backend 'step_functions'.")
    input: Optional[Dict[str, Any]] = Field(default=None, description="StartExecution input, rendered to JSON. {partition_key}, {partition_date}, {partition_start} and {partition_end} are filled into string values.")
    aws_region: Optional[str] = Field(default=None, description="AWS region. Set this or aws_region_env_var.")
    aws_region_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS region.", json_schema_extra={"ui:widget": "env_var"})
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS access key ID. Leave unset to use the code location's own IAM role / boto3's default credential chain.", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS secret access key.", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS session token, for temporary credentials.", json_schema_extra={"ui:widget": "env_var"})


class GlueJobConfig(dg.Model):
    """AWS Glue job to trigger with StartJobRun, and AWS region/credentials."""

    job_name: Optional[str] = Field(default=None, description="AWS Glue job to trigger with StartJobRun. Required for backend 'glue_job'.")
    arguments: Optional[Dict[str, str]] = Field(default=None, description="Glue job Arguments. {partition_key}, {partition_date}, {partition_start} and {partition_end} are filled in.")
    aws_region: Optional[str] = Field(default=None, description="AWS region. Set this or aws_region_env_var.")
    aws_region_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS region.", json_schema_extra={"ui:widget": "env_var"})
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS access key ID. Leave unset to use the code location's own IAM role / boto3's default credential chain.", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS secret access key.", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS session token, for temporary credentials.", json_schema_extra={"ui:widget": "env_var"})

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, strs=("arguments",))


class AwsBatchConfig(dg.Model):
    """AWS Batch job queue/definition to submit, and AWS region/credentials."""

    job_queue: Optional[str] = Field(default=None, description="AWS Batch job queue to submit to. Required for backend 'aws_batch'.")
    job_definition: Optional[str] = Field(default=None, description="AWS Batch job definition (name or ARN, optionally with a :revision). Required for backend 'aws_batch'.")
    job_name_prefix: Optional[str] = Field(default=None, description="Prefix for the generated job name (defaults to 'dagster'). Each submission gets a fresh, randomly-suffixed name -- AWS Batch job names aren't idempotency keys.")
    parameters: Optional[Dict[str, str]] = Field(default=None, description="AWS Batch job Parameters (substituted into the job definition's command placeholders). {partition_key}, {partition_date}, {partition_start} and {partition_end} are filled in.")
    command_override: Optional[List[str]] = Field(default=None, description="Override the container command. Partition tokens are filled in.")
    environment_overrides: Optional[Dict[str, str]] = Field(default=None, description="Override/add container environment variables. Partition tokens are filled in.")
    aws_region: Optional[str] = Field(default=None, description="AWS region. Set this or aws_region_env_var.")
    aws_region_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS region.", json_schema_extra={"ui:widget": "env_var"})
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS access key ID. Leave unset to use the code location's own IAM role / boto3's default credential chain.", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS secret access key.", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS session token, for temporary credentials.", json_schema_extra={"ui:widget": "env_var"})

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("command_override",), strs=("parameters", "environment_overrides"))


class BigQueryConfig(dg.Model):
    """BigQuery query to run asynchronously, and project/location/credentials."""

    sql: Optional[str] = Field(default=None, description="Query to run asynchronously. Bind partition values with @partition_key, @partition_date, @partition_start or @partition_end (BigQuery named query parameters). Required for backend 'bigquery'.")
    project: Optional[str] = Field(default=None, description="GCP project to run the query in. Defaults to the credentials' own project.")
    location: Optional[str] = Field(default=None, description="BigQuery location/region, e.g. 'US' or 'EU'. BigQuery jobs are region-scoped; re-fetching a job's status requires the same location it was submitted with.")
    dataset: Optional[str] = Field(default=None, description="Default dataset unqualified table names in sql resolve against.")
    credentials_path_env_var: Optional[str] = Field(default=None, description="Env var holding the path to a GCP service-account JSON key file. Unset uses Application Default Credentials (gcloud SDK login, or the GCE/Cloud Run/Cloud Function metadata server).", json_schema_extra={"ui:widget": "env_var"})


class RedshiftDataConfig(dg.Model):
    """Redshift Data API statement to run asynchronously, cluster/workgroup target and AWS region/credentials."""

    cluster_identifier: Optional[str] = Field(default=None, description="Provisioned Redshift cluster to run the statement on. Set this (with db_user or secret_arn) OR workgroup_name, not both.")
    db_user: Optional[str] = Field(default=None, description="Database user for temporary IAM credentials. Only valid with cluster_identifier.")
    workgroup_name: Optional[str] = Field(default=None, description="Redshift Serverless workgroup to run the statement on. Set this OR cluster_identifier, not both.")
    secret_arn: Optional[str] = Field(default=None, description="Secrets Manager secret ARN holding database credentials.")
    database: Optional[str] = Field(default=None, description="Database to run the statement against. Required for backend 'redshift_data'.")
    sql: Optional[str] = Field(default=None, description="Statement to run asynchronously. Bind partition values with :partition_key, :partition_date, :partition_start or :partition_end (Redshift Data API named parameters) -- only bind the ones your SQL actually references. Required for backend 'redshift_data'.")
    aws_region: Optional[str] = Field(default=None, description="AWS region. Set this or aws_region_env_var.")
    aws_region_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS region.", json_schema_extra={"ui:widget": "env_var"})
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS access key ID. Leave unset to use the code location's own IAM role / boto3's default credential chain.", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS secret access key.", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Env var holding an AWS session token, for temporary credentials.", json_schema_extra={"ui:widget": "env_var"})


class DeferredExternalJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a long external job (Databricks, dbt Cloud, Snowflake, a Kubernetes Job, an AWS Step
    Functions execution, an AWS Glue job, an AWS Batch job, a BigQuery query, or a Redshift Data
    API statement) as an asset without holding a Dagster run open.

    The asset's run starts the job and ends in seconds; a collector sensor polls the job from the
    code server; a short collect run materializes the asset (or fails) when the job finishes. No
    custom agent image or run launcher is needed.

    Example:
        ```yaml
        type: dagster_community_components.DeferredExternalJobComponent
        attributes:
          asset_name: analytics/daily_trades
          backend: databricks
          databricks:
            host: https://dbc-abc123.cloud.databricks.com
            token_env_var: DATABRICKS_TOKEN
            job_id: 123
            job_parameters: {run_date: "{partition_date}"}
          partition_type: daily
          partition_start: "2026-01-01"
        ```

    Only the nested block matching `backend` is required (e.g. `backend: databricks` requires
    `databricks:` to be set); the other 8 blocks are simply left unset. Setting an unrelated
    block alongside the active `backend` is accepted and ignored -- it's inert, not an error,
    since the inactive backend's own code path never reads it.
    """

    asset_name: str = Field(description="Asset key this component produces, e.g. 'analytics/daily_trades' (slash-separated for a multi-part key).")
    backend: Literal["databricks", "dbt_cloud", "snowflake", "kubernetes_job", "step_functions", "glue_job", "aws_batch", "bigquery", "redshift_data"] = Field(description="The external system that runs the job.")

    databricks: Optional[DatabricksConfig] = Field(default=None, description="Databricks connection and job. Required when backend='databricks'.")
    dbt_cloud: Optional[DbtCloudConfig] = Field(default=None, description="dbt Cloud account and job. Required when backend='dbt_cloud'.")
    snowflake: Optional[SnowflakeConfig] = Field(default=None, description="Snowflake connection and statement. Required when backend='snowflake'.")
    kubernetes_job: Optional[KubernetesJobConfig] = Field(default=None, description="Kubernetes Job spec. Required when backend='kubernetes_job'.")
    step_functions: Optional[StepFunctionsConfig] = Field(default=None, description="AWS Step Functions state machine. Required when backend='step_functions'.")
    glue_job: Optional[GlueJobConfig] = Field(default=None, description="AWS Glue job. Required when backend='glue_job'.")
    aws_batch: Optional[AwsBatchConfig] = Field(default=None, description="AWS Batch job queue/definition. Required when backend='aws_batch'.")
    bigquery: Optional[BigQueryConfig] = Field(default=None, description="BigQuery query. Required when backend='bigquery'.")
    redshift_data: Optional[RedshiftDataConfig] = Field(default=None, description="Redshift Data API statement. Required when backend='redshift_data'.")

    timeout_seconds: float = Field(default=86400, description="A job not finished after this many seconds is cancelled and its collect run fails.")
    sensor_interval_seconds: int = Field(default=30, description="How often the collector sensor polls running jobs.")
    max_polls_per_tick: int = Field(default=200, description="Most jobs polled per sensor tick; a longer backlog is worked through across ticks.")
    skip_if_in_flight: bool = Field(default=True, description="Skip a new submission while a job for the same partition is still running (protects against automation re-requests and repeated clicks).")
    backfill_mode: Literal["wait", "defer"] = Field(default="wait", description="Asset backfills mark a partition failed when its run succeeds without materializing it, so by default runs launched by a backfill wait in-process like a normal trigger-and-poll asset. 'defer' defers inside backfills too, at the cost of the backfill reporting false failures.")
    wait_poll_interval_seconds: float = Field(default=30, description="Seconds between polls in wait mode.")
    sensor_default_status: Literal["RUNNING", "STOPPED"] = Field(default="RUNNING", description="Whether the collector sensor starts running when deployed. It must run for submitted jobs to be collected.")

    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this asset depends on (lineage only).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners — team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Defaults to the backend name.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale. Builds a FreshnessPolicy when set.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays 9am).")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic', 'multi', or None for unpartitioned.")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static or multi partitioning, e.g. 'nyse,nasdaq'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the DynamicPartitionsDefinition when partition_type='dynamic'.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression for the date axis, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.")
    partition_end_offset: int = Field(default=0, description="Passed through to the time-based partitions definition. 0 (Dagster's default) holds only COMPLETED windows; 1 includes the current, in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the time-based partitions definition (UTC when unset).")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on failure of the submit or collect step. Defines a RetryPolicy when set. Databricks submissions are idempotent per run and partition; dbt Cloud and Snowflake retries submit again.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default), 'linear', or 'exponential'.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(
            data, lists=("deps", "owners", "kinds"), csv=("partition_values",), tags=("asset_tags",),
        )

    @model_validator(mode="after")
    def _require_active_backend_config(self):
        # Centralized: only the nested block matching `backend` must be set. An unrelated block
        # set alongside it is accepted silently (not an error, not even a warning) -- it's inert,
        # since _BACKENDS[self.backend] never reads any other block.
        if getattr(self, self.backend) is None:
            raise ValueError(f"backend={self.backend!r} requires the '{self.backend}:' config block to be set.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Deferred External Job", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        key = dg.AssetKey.from_user_string(self.asset_name)
        backend = _BACKENDS[self.backend](self)
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            None,  # partition_dimensions: not a field of this component
            cron_schedule=self.partition_cron_schedule,
            cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            backoff_name = (self.retry_policy_backoff or "fixed").lower()
            retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=None if backoff_name == "fixed" else dg.Backoff[backoff_name.upper()],
            )
        freshness_policy = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )
        tags = self.asset_tags if isinstance(self.asset_tags, dict) else None
        _self = self

        # output_required=False lets the submit run finish without materializing anything.
        @dg.asset(
            key=key,
            output_required=False,
            deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
            description=self.description or f"{self.backend} job run without holding a Dagster run open.",
            group_name=self.group_name,
            owners=self.owners,
            tags=tags,
            kinds=set(self.kinds or [self.backend]),
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
            retry_policy=retry_policy,
        )
        def _deferred_asset(context):
            if context.run.tags.get(PHASE_TAG) == "collect":
                yield from _collect_phase(context, backend, key)
                return
            wait = _self.backfill_mode == "wait" and BACKFILL_TAG in context.run.tags
            yield from _submit_phase(context, backend, key, _self, wait)

        @dg.sensor(
            name=f"{key.to_python_identifier()}_deferred_collector",
            minimum_interval_seconds=self.sensor_interval_seconds,
            asset_selection=[key],
            default_status=dg.DefaultSensorStatus[self.sensor_default_status],
            description=f"Collects finished {self.backend} jobs for {key.to_user_string()}.",
        )
        def _collector(context: dg.SensorEvaluationContext):
            return evaluate_collector(
                context, backend, key, timeout_seconds=_self.timeout_seconds, max_polls_per_tick=_self.max_polls_per_tick
            )

        return dg.Definitions(assets=[_deferred_asset], sensors=[_collector])


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END partitions-def builder


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper
