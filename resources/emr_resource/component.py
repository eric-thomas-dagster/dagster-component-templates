"""EmrResourceComponent.

Register a reusable `EmrResource` exposing `submit_step_and_wait(...)` -- the
Airflow `EmrAddStepsOperator` + `EmrStepSensor` equivalent as an injectable
resource method, callable from any op/asset you write, rather than baked
into a single-purpose asset component.

Real boto3 EMR API, verified against the botocore reference:
  - `add_job_flow_steps(JobFlowId=..., Steps=[{'Name', 'ActionOnFailure',
    'HadoopJarStep': {'Jar', 'MainClass', 'Args', 'Properties'}}])` ->
    `{'StepIds': [...]}`.
  - `describe_step(ClusterId=..., StepId=...)` ->
    `{'Step': {'Status': {'State', 'FailureDetails': {'Reason', 'Message',
    'LogFile'}, 'Timeline': {...}}}}`. States: PENDING, CANCEL_PENDING,
    RUNNING, COMPLETED, CANCELLED, FAILED, INTERRUPTED.
  - `list_clusters(ClusterStates=[...])` -> `{'Clusters': [{'Id', 'Name',
    ...}]}`, used to resolve `cluster_name` to a cluster id when `cluster_id`
    isn't given directly.

`jar` defaults to EMR's bundled `command-runner.jar`, the standard way to run
an arbitrary shell command (including `spark-submit`) as a step without a
custom JAR -- `args` then starts with the command itself, e.g.
`["spark-submit", "--deploy-mode", "cluster", "s3://bucket/job.py"]`.
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field

_SUCCESS_STATES = {"COMPLETED"}
_FAILURE_STATES = {"CANCELLED", "FAILED", "INTERRUPTED"}

_CLUSTER_READY_STATES = {"RUNNING", "WAITING"}
_CLUSTER_TERMINAL_FAILURE_STATES = {"TERMINATED_WITH_ERRORS"}
_CLUSTER_TERMINATED_STATES = {"TERMINATED", "TERMINATED_WITH_ERRORS"}


class _NullLog:
    def info(self, msg):
        pass


def _resolve_cluster_id(client, cluster_id: Optional[str], cluster_name: Optional[str]) -> str:
    if cluster_id:
        return cluster_id
    if not cluster_name:
        raise ValueError("Set either cluster_id or cluster_name.")
    matches = []
    paginator = client.get_paginator("list_clusters")
    for page in paginator.paginate(ClusterStates=["STARTING", "BOOTSTRAPPING", "RUNNING", "WAITING"]):
        matches.extend(c for c in page["Clusters"] if c["Name"] == cluster_name)
    if not matches:
        raise RuntimeError(f"No active EMR cluster found with name {cluster_name!r}.")
    if len(matches) > 1:
        ids = ", ".join(c["Id"] for c in matches)
        raise RuntimeError(f"Multiple active EMR clusters named {cluster_name!r}: {ids}. Use cluster_id instead.")
    return matches[0]["Id"]


def _build_hadoop_jar_step(
    jar: str, main_class: Optional[str], args: List[str], properties: Optional[Dict[str, str]],
) -> Dict[str, Any]:
    hadoop_jar_step: Dict[str, Any] = {"Jar": jar, "Args": list(args)}
    if main_class:
        hadoop_jar_step["MainClass"] = main_class
    if properties:
        hadoop_jar_step["Properties"] = [{"Key": k, "Value": v} for k, v in properties.items()]
    return hadoop_jar_step


def _add_step(
    client, cluster_id: str, step_name: str, action_on_failure: str,
    jar: str, main_class: Optional[str], args: List[str], properties: Optional[Dict[str, str]],
    execution_role_arn: Optional[str] = None,
) -> str:
    return _add_steps(
        client, cluster_id,
        [{
            "step_name": step_name, "action_on_failure": action_on_failure,
            "jar": jar, "main_class": main_class, "args": args, "properties": properties,
        }],
        execution_role_arn=execution_role_arn,
    )[0]


def _add_steps(
    client, cluster_id: str, steps: List[Dict[str, Any]], execution_role_arn: Optional[str] = None,
) -> List[str]:
    """Add one or more steps to a cluster in a SINGLE `add_job_flow_steps` call --
    the real API already accepts a list (`Steps=[...]`), matching Airflow's
    `EmrAddStepsOperator`, which submits its whole step list in one request
    rather than one call per step.

    Each `steps` entry: `{step_name, action_on_failure?, jar?, main_class?,
    args?, properties?}` -- same per-step fields `submit_step_and_wait` takes.
    """
    emr_steps = [
        {
            "Name": s.get("step_name", "dagster-emr-step"),
            "ActionOnFailure": s.get("action_on_failure", "CONTINUE"),
            "HadoopJarStep": _build_hadoop_jar_step(
                s.get("jar", "command-runner.jar"), s.get("main_class"),
                s.get("args") or [], s.get("properties"),
            ),
        }
        for s in steps
    ]
    kwargs: Dict[str, Any] = {"JobFlowId": cluster_id, "Steps": emr_steps}
    if execution_role_arn:
        kwargs["ExecutionRoleArn"] = execution_role_arn
    response = client.add_job_flow_steps(**kwargs)
    return list(response["StepIds"])


def _describe_step(client, cluster_id: str, step_id: str) -> Dict[str, Any]:
    return client.describe_step(ClusterId=cluster_id, StepId=step_id)["Step"]


def _describe_cluster(client, cluster_id: str) -> Dict[str, Any]:
    return client.describe_cluster(ClusterId=cluster_id)["Cluster"]


def _poll_cluster_until(client, cluster_id: str, target_states: set, log, poll_interval_seconds: float, timeout_seconds: int) -> Dict[str, Any]:
    import time
    deadline = time.monotonic() + timeout_seconds
    cluster = _describe_cluster(client, cluster_id)
    state = cluster["Status"]["State"]
    while state not in target_states and state not in _CLUSTER_TERMINATED_STATES:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"EMR cluster {cluster_id} did not reach {target_states} within {timeout_seconds}s (last state={state!r}).")
        log.info(f"emr_resource: cluster {cluster_id} state={state!r}")
        time.sleep(poll_interval_seconds)
        cluster = _describe_cluster(client, cluster_id)
        state = cluster["Status"]["State"]
    return cluster


def _poll_until_terminal(client, cluster_id: str, step_id: str, log, poll_interval_seconds: float, timeout_seconds: int) -> Dict[str, Any]:
    import time
    deadline = time.monotonic() + timeout_seconds
    step = _describe_step(client, cluster_id, step_id)
    state = step["Status"]["State"]
    while state not in _SUCCESS_STATES and state not in _FAILURE_STATES:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"EMR step {step_id} on cluster {cluster_id} did not reach a terminal state within {timeout_seconds}s (last state={state!r}).")
        log.info(f"emr_resource: step {step_id} state={state!r}")
        time.sleep(poll_interval_seconds)
        step = _describe_step(client, cluster_id, step_id)
        state = step["Status"]["State"]
    return step


def _poll_all_until_terminal(
    client, cluster_id: str, step_ids: List[str], log, poll_interval_seconds: float, timeout_seconds: int,
) -> Dict[str, Dict[str, Any]]:
    """Poll a BATCH of steps together (one `describe_step` per still-pending step per
    tick) until every one reaches a terminal state. Returns {step_id: step_dict}."""
    import time
    deadline = time.monotonic() + timeout_seconds
    results: Dict[str, Dict[str, Any]] = {}
    pending = list(step_ids)
    while pending:
        still_pending = []
        for step_id in pending:
            step = _describe_step(client, cluster_id, step_id)
            state = step["Status"]["State"]
            if state in _SUCCESS_STATES or state in _FAILURE_STATES:
                results[step_id] = step
            else:
                log.info(f"emr_resource: step {step_id} state={state!r}")
                still_pending.append(step_id)
        pending = still_pending
        if not pending:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"EMR step(s) {pending} on cluster {cluster_id} did not reach a terminal "
                f"state within {timeout_seconds}s."
            )
        time.sleep(poll_interval_seconds)
    return results


class EmrResource(dg.ConfigurableResource):
    """Thin wrapper around boto3's EMR client exposing submit_step_and_wait(...).

    Injectable into any op or asset you write -- not tied to a single
    pre-built asset shape.
    """

    region_name: Optional[str] = None
    profile_name: Optional[str] = None
    aws_access_key_id: Optional[str] = None
    aws_secret_access_key: Optional[str] = None
    aws_session_token: Optional[str] = None

    def _client(self):
        import boto3
        kwargs: Dict[str, Any] = {}
        if self.profile_name:
            kwargs["profile_name"] = self.profile_name
        if self.aws_access_key_id:
            kwargs["aws_access_key_id"] = self.aws_access_key_id
        if self.aws_secret_access_key:
            kwargs["aws_secret_access_key"] = self.aws_secret_access_key
        if self.aws_session_token:
            kwargs["aws_session_token"] = self.aws_session_token
        if self.region_name:
            kwargs["region_name"] = self.region_name
        session = boto3.Session(**kwargs)
        return session.client("emr")

    def submit_step_and_wait(
        self,
        cluster_id: Optional[str] = None,
        cluster_name: Optional[str] = None,
        step_name: str = "dagster-emr-step",
        action_on_failure: str = "CONTINUE",
        jar: str = "command-runner.jar",
        main_class: Optional[str] = None,
        args: Optional[List[str]] = None,
        properties: Optional[Dict[str, str]] = None,
        wait_for_completion: bool = True,
        poll_interval_seconds: float = 15.0,
        timeout_seconds: int = 3600,
        fail_on_step_failure: bool = True,
        execution_role_arn: Optional[str] = None,
        log=None,
    ) -> Dict[str, Any]:
        """Add a step to an EMR cluster and (by default) poll it to a terminal state.

        Returns {"cluster_id", "step_id"} immediately when
        wait_for_completion=False, or {"cluster_id", "step_id", "state"} once
        terminal. Raises RuntimeError on a CANCELLED/FAILED/INTERRUPTED step
        unless fail_on_step_failure=False.

        `execution_role_arn` -- real top-level `add_job_flow_steps` parameter
        (confirmed against the installed botocore service model), for running
        steps on a cluster with runtime roles enabled.
        """
        if not cluster_id and not cluster_name:
            raise ValueError("Set either cluster_id or cluster_name.")
        log = log or _NullLog()
        client = self._client()
        resolved_cluster_id = _resolve_cluster_id(client, cluster_id, cluster_name)

        step_id = _add_step(
            client, resolved_cluster_id, step_name, action_on_failure, jar, main_class, args or [], properties,
            execution_role_arn=execution_role_arn,
        )
        log.info(f"emr_resource: added step_id={step_id} to cluster={resolved_cluster_id}")

        result: Dict[str, Any] = {"cluster_id": resolved_cluster_id, "step_id": step_id}
        if not wait_for_completion:
            return result

        step = _poll_until_terminal(client, resolved_cluster_id, step_id, log, poll_interval_seconds, timeout_seconds)
        state = step["Status"]["State"]
        result["state"] = state

        if state in _FAILURE_STATES and fail_on_step_failure:
            failure = step["Status"].get("FailureDetails") or {}
            raise RuntimeError(
                f"EMR step {step_id} on cluster {resolved_cluster_id} ended {state!r} instead of 'COMPLETED'. "
                f"Reason: {failure.get('Reason')!r} Message: {failure.get('Message')!r} LogFile: {failure.get('LogFile')!r}"
            )
        return result

    def submit_steps_and_wait(
        self,
        steps: List[Dict[str, Any]],
        cluster_id: Optional[str] = None,
        cluster_name: Optional[str] = None,
        wait_for_completion: bool = True,
        poll_interval_seconds: float = 15.0,
        timeout_seconds: int = 3600,
        fail_on_step_failure: bool = True,
        execution_role_arn: Optional[str] = None,
        log=None,
    ) -> Dict[str, Any]:
        """Add MULTIPLE steps to an EMR cluster in a single `add_job_flow_steps`
        call -- the Airflow `EmrAddStepsOperator` equivalent, which submits its
        whole step list in one request rather than one call per step (the gap
        `submit_step_and_wait`, singular, has: one step per call).

        Each `steps` entry: `{step_name, action_on_failure?, jar?, main_class?,
        args?, properties?}` -- same per-step fields `submit_step_and_wait` takes.

        Returns {"cluster_id", "step_ids": [...]} immediately when
        wait_for_completion=False, or {"cluster_id", "step_ids", "steps": [...]}
        once every step reaches a terminal state, where each `steps` entry is
        {"step_id", "state"}. Raises RuntimeError if any step ends
        CANCELLED/FAILED/INTERRUPTED, unless fail_on_step_failure=False.
        """
        if not cluster_id and not cluster_name:
            raise ValueError("Set either cluster_id or cluster_name.")
        if not steps:
            raise ValueError("submit_steps_and_wait: steps must be a non-empty list.")
        log = log or _NullLog()
        client = self._client()
        resolved_cluster_id = _resolve_cluster_id(client, cluster_id, cluster_name)

        step_ids = _add_steps(client, resolved_cluster_id, steps, execution_role_arn=execution_role_arn)
        log.info(f"emr_resource: added step_ids={step_ids} to cluster={resolved_cluster_id}")

        result: Dict[str, Any] = {"cluster_id": resolved_cluster_id, "step_ids": step_ids}
        if not wait_for_completion:
            return result

        terminal_by_id = _poll_all_until_terminal(
            client, resolved_cluster_id, step_ids, log, poll_interval_seconds, timeout_seconds,
        )
        result["steps"] = [
            {"step_id": sid, "state": terminal_by_id[sid]["Status"]["State"]} for sid in step_ids
        ]

        failed = [
            (sid, terminal_by_id[sid]) for sid in step_ids
            if terminal_by_id[sid]["Status"]["State"] in _FAILURE_STATES
        ]
        if failed and fail_on_step_failure:
            details = "; ".join(
                f"{sid} ended {step['Status']['State']!r} "
                f"(Reason: {(step['Status'].get('FailureDetails') or {}).get('Reason')!r})"
                for sid, step in failed
            )
            raise RuntimeError(
                f"{len(failed)} of {len(step_ids)} EMR step(s) on cluster {resolved_cluster_id} "
                f"did not complete successfully: {details}"
            )
        return result

    def create_cluster_and_wait(
        self,
        name: str,
        instances: Dict[str, Any],
        release_label: Optional[str] = None,
        applications: Optional[List[str]] = None,
        job_flow_role: Optional[str] = None,
        service_role: Optional[str] = None,
        log_uri: Optional[str] = None,
        visible_to_all_users: bool = True,
        extra_job_flow_args: Optional[Dict[str, Any]] = None,
        wait_for_running: bool = True,
        poll_interval_seconds: float = 15.0,
        timeout_seconds: int = 1800,
        log=None,
    ) -> Dict[str, Any]:
        """Launch an EMR job flow (`run_job_flow`) and (by default) poll until it's ready
        for steps (RUNNING or WAITING).

        `instances` is the real EMR `Instances` request shape (e.g.
        `{"InstanceCount": 3, "MasterInstanceType": "m5.xlarge",
        "SlaveInstanceType": "m5.xlarge", "KeepJobFlowAliveWhenNoSteps": True}`)
        -- passed straight through, not re-validated, since the API itself
        only requires `Name`/`Instances` at the top level and nothing inside
        `Instances` is strictly required. `extra_job_flow_args` merges
        additional top-level `run_job_flow` kwargs (e.g. `Tags`,
        `Configurations`) you need beyond the named ones here.

        Returns {"cluster_id"} immediately when wait_for_running=False, or
        {"cluster_id", "state"} once ready. Raises RuntimeError if the
        cluster terminates with errors while waiting.
        """
        log = log or _NullLog()
        client = self._client()

        kwargs: Dict[str, Any] = {"Name": name, "Instances": instances, "VisibleToAllUsers": visible_to_all_users}
        if release_label:
            kwargs["ReleaseLabel"] = release_label
        if applications:
            kwargs["Applications"] = [{"Name": a} for a in applications]
        if job_flow_role:
            kwargs["JobFlowRole"] = job_flow_role
        if service_role:
            kwargs["ServiceRole"] = service_role
        if log_uri:
            kwargs["LogUri"] = log_uri
        if extra_job_flow_args:
            kwargs.update(extra_job_flow_args)

        response = client.run_job_flow(**kwargs)
        cluster_id = response["JobFlowId"]
        log.info(f"emr_resource: launched cluster_id={cluster_id}")

        result: Dict[str, Any] = {"cluster_id": cluster_id}
        if not wait_for_running:
            return result

        cluster = _poll_cluster_until(client, cluster_id, _CLUSTER_READY_STATES, log, poll_interval_seconds, timeout_seconds)
        state = cluster["Status"]["State"]
        result["state"] = state
        if state in _CLUSTER_TERMINAL_FAILURE_STATES:
            reason = cluster["Status"].get("StateChangeReason") or {}
            raise RuntimeError(f"EMR cluster {cluster_id} ended {state!r} while waiting to become ready. Reason: {reason.get('Message')!r}")
        return result

    def terminate_cluster(
        self,
        cluster_id: Optional[str] = None,
        cluster_name: Optional[str] = None,
        wait_for_termination: bool = True,
        poll_interval_seconds: float = 15.0,
        timeout_seconds: int = 1800,
        log=None,
    ) -> Dict[str, Any]:
        """Terminate an EMR job flow (`terminate_job_flows`) and (by default) poll until
        it reaches a terminal state (TERMINATED or TERMINATED_WITH_ERRORS).

        Returns {"cluster_id"} immediately when wait_for_termination=False, or
        {"cluster_id", "state"} once terminal. Idempotent against a cluster
        that's already terminating/terminated.
        """
        if not cluster_id and not cluster_name:
            raise ValueError("Set either cluster_id or cluster_name.")
        log = log or _NullLog()
        client = self._client()
        resolved_cluster_id = _resolve_cluster_id(client, cluster_id, cluster_name)

        client.terminate_job_flows(JobFlowIds=[resolved_cluster_id])
        log.info(f"emr_resource: requested termination of cluster_id={resolved_cluster_id}")

        result: Dict[str, Any] = {"cluster_id": resolved_cluster_id}
        if not wait_for_termination:
            return result

        cluster = _poll_cluster_until(client, resolved_cluster_id, _CLUSTER_TERMINATED_STATES, log, poll_interval_seconds, timeout_seconds)
        result["state"] = cluster["Status"]["State"]
        return result


class EmrResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an EmrResource (submit-step-and-wait on an AWS EMR cluster) for use by other components."""

    resource_key: str = Field(default="emr_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    region_name: Optional[str] = Field(default=None, description="AWS region, e.g. 'us-east-1'.")
    profile_name: Optional[str] = Field(default=None, description="Named AWS CLI/SDK profile. Omit to use the default boto3 credential chain (env vars, instance role, etc.).")
    aws_access_key_id_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS access key ID.", json_schema_extra={"ui:widget": "env_var"})
    aws_secret_access_key_env_var: Optional[str] = Field(default=None, description="Env var holding the AWS secret access key.", json_schema_extra={"ui:widget": "env_var"})
    aws_session_token_env_var: Optional[str] = Field(default=None, description="Env var holding a temporary AWS session token, paired with the access key/secret above.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='EMR Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = EmrResource(
            region_name=self.region_name,
            profile_name=self.profile_name,
            aws_access_key_id=dg.EnvVar(self.aws_access_key_id_env_var) if self.aws_access_key_id_env_var else None,
            aws_secret_access_key=dg.EnvVar(self.aws_secret_access_key_env_var) if self.aws_secret_access_key_env_var else None,
            aws_session_token=dg.EnvVar(self.aws_session_token_env_var) if self.aws_session_token_env_var else None,
        )
        return dg.Definitions(resources={self.resource_key: resource})
