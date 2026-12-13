"""DataprocJobAssetComponent.

Run one Google Cloud Dataproc job as a Dagster asset -- the Airflow `DataprocSubmitJobOperator` (PySpark, Spark,
Spark SQL, Hive or Pig job on a cluster) and `DataprocCreateBatchOperator` (Dataproc Serverless batch) equivalents.

The Google calls go through the `DataprocResource` registered by `resources/dataproc_resource` (looked up by
`resource_key`), so credentials live in one place:
  - `mode: cluster` submits to an existing `cluster_name` and polls the job to a terminal state
    (`submit_job_and_wait`); with `ephemeral_cluster: true` it creates the cluster first and always deletes it
    afterwards (`run_on_ephemeral_cluster`), the create / submit / delete-with-all_done Airflow pattern.
  - `mode: serverless` creates a Dataproc Serverless batch and waits for it (`create_batch_and_wait`).
A failed, cancelled or timed-out job fails the asset. Job id, state, driver output URI and a console link are
recorded as metadata. `dry_run` records the job request without calling Google.
"""
import re
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


_CLUSTER_JOB_TYPES = ("pyspark", "spark", "spark_sql", "hive", "pig")
_SERVERLESS_JOB_TYPES = ("pyspark", "spark", "spark_sql")


def _deep_merge(base: Dict[str, Any], overrides: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge overrides onto base (dicts merge, anything else is replaced)."""
    merged = dict(base)
    for key, value in overrides.items():
        if isinstance(merged.get(key), dict) and isinstance(value, dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def _resource_id(prefix: str, run_id: str) -> str:
    """A Dataproc batch / cluster id: lowercase letters, digits and hyphens, starting with a letter, <= 50 chars,
    ending in the first 8 characters of the run id so each run gets its own."""
    base = re.sub(r"[^a-z0-9-]+", "-", prefix.lower()).strip("-") or "dagster"
    if not base[0].isalpha():
        base = "d-" + base
    return f"{base[:40].rstrip('-')}-{run_id[:8].lower()}"


def build_job_config(component) -> Dict[str, Any]:
    """The job_config dict DataprocResource.submit_job_and_wait takes for component.job_type."""
    cfg: Dict[str, Any] = {}
    for key in ("main_python_file_uri", "main_jar_file_uri", "main_class", "query_file_uri"):
        value = getattr(component, key)
        if value:
            cfg[key] = value
    for key in ("args", "python_file_uris", "jar_file_uris", "file_uris", "archive_uris", "query_list"):
        value = getattr(component, key)
        if value:
            cfg[key] = list(value)
    for key in ("properties", "labels", "script_variables"):
        value = getattr(component, key)
        if value:
            cfg[key] = dict(value)
    if component.continue_on_failure:
        cfg["continue_on_failure"] = True
    return cfg


def build_batch_config(component) -> Dict[str, Any]:
    """The google.cloud.dataproc_v1.Batch dict for a serverless batch, with batch_overrides deep-merged on top."""
    batch: Dict[str, Any] = {}
    if component.job_type == "pyspark":
        body: Dict[str, Any] = {"main_python_file_uri": component.main_python_file_uri}
        for key in ("args", "python_file_uris", "jar_file_uris", "file_uris", "archive_uris"):
            if getattr(component, key):
                body[key] = list(getattr(component, key))
        batch["pyspark_batch"] = body
    elif component.job_type == "spark":
        body = {"main_jar_file_uri": component.main_jar_file_uri} if component.main_jar_file_uri else {"main_class": component.main_class}
        for key in ("args", "jar_file_uris", "file_uris", "archive_uris"):
            if getattr(component, key):
                body[key] = list(getattr(component, key))
        batch["spark_batch"] = body
    else:  # spark_sql
        body = {"query_file_uri": component.query_file_uri}
        if component.script_variables:
            body["query_variables"] = dict(component.script_variables)
        if component.jar_file_uris:
            body["jar_file_uris"] = list(component.jar_file_uris)
        batch["spark_sql_batch"] = body
    runtime: Dict[str, Any] = {}
    if component.runtime_version:
        runtime["version"] = component.runtime_version
    if component.properties:
        runtime["properties"] = dict(component.properties)
    if runtime:
        batch["runtime_config"] = runtime
    if component.labels:
        batch["labels"] = dict(component.labels)
    if component.batch_overrides:
        batch = _deep_merge(batch, component.batch_overrides)
    return batch


class DataprocJobAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Submit a Dataproc job (PySpark, Spark, Spark SQL, Hive, Pig) to a cluster -- existing or ephemeral -- or run
    a Dataproc Serverless batch, and wait for it, as a Dagster asset. Uses the DataprocResource at resource_key.

    ```yaml
    type: dagster_community_components.DataprocJobAssetComponent
    attributes:
      asset_name: sessions_pyspark
      project_id: my-gcp-project
      region: us-central1
      cluster_name: etl-cluster
      job_type: pyspark
      main_python_file_uri: gs://my-bucket/jobs/sessions.py
      args: ["--date", "2026-12-12"]
    ```
    """

    asset_name: str = Field(description="Dagster asset key for the Dataproc job.")
    resource_key: str = Field(default="dataproc_resource", description="Key of the DataprocResource (resources/dataproc_resource) that makes the Google calls.")
    project_id: str = Field(description="GCP project id.")
    region: str = Field(description="Dataproc region, e.g. 'us-central1'.")
    mode: str = Field(default="cluster", description="'cluster' (submit a job to a Dataproc cluster) or 'serverless' (a Dataproc Serverless batch).")
    cluster_name: Optional[str] = Field(default=None, description="mode cluster: the cluster to run on. Required unless ephemeral_cluster is true (then it defaults to the asset name plus the run id).")
    job_type: str = Field(default="pyspark", description="pyspark, spark, spark_sql, hive or pig (serverless: pyspark, spark or spark_sql).")

    main_python_file_uri: Optional[str] = Field(default=None, description="pyspark: the driver .py file, e.g. gs://bucket/job.py.")
    main_jar_file_uri: Optional[str] = Field(default=None, description="spark: jar containing the main class.")
    main_class: Optional[str] = Field(default=None, description="spark: main class (in main_jar_file_uri or jar_file_uris).")
    args: Optional[List[str]] = Field(default=None, description="pyspark/spark: arguments passed to the driver.")
    python_file_uris: Optional[List[str]] = Field(default=None, description="pyspark: extra .py/.zip/.egg files for the PYTHONPATH.")
    jar_file_uris: Optional[List[str]] = Field(default=None, description="Jars for the driver and executor classpaths (all job types).")
    file_uris: Optional[List[str]] = Field(default=None, description="pyspark/spark: files copied into each executor's working directory.")
    archive_uris: Optional[List[str]] = Field(default=None, description="pyspark/spark: archives extracted into each executor's working directory.")
    query_file_uri: Optional[str] = Field(default=None, description="spark_sql/hive/pig: a script in Cloud Storage. Serverless spark_sql needs this.")
    query_list: Optional[List[str]] = Field(default=None, description="spark_sql/hive/pig (cluster mode): inline queries, run in order, instead of query_file_uri.")
    script_variables: Optional[Dict[str, str]] = Field(default=None, description="spark_sql/hive/pig: script variables (SET name=\"value\"); serverless spark_sql query_variables.")
    continue_on_failure: bool = Field(default=False, description="hive/pig: keep running later queries after one fails.")
    properties: Optional[Dict[str, str]] = Field(default=None, description="Job properties (e.g. spark.executor.memory); serverless: runtime_config.properties.")
    labels: Optional[Dict[str, str]] = Field(default=None, description="Labels on the job or batch.")

    ephemeral_cluster: bool = Field(default=False, description="mode cluster: create the cluster before the job and always delete it afterwards (a cluster that already existed is left in place unless keep_preexisting_cluster is false).")
    cluster_config: Optional[Dict[str, Any]] = Field(default=None, description="ephemeral_cluster: the resource's convenience cluster settings (master_machine_type, worker_machine_type, num_workers, image_version, zone, service_account, idle_delete_ttl_seconds, ...).")
    cluster_config_overrides: Optional[Dict[str, Any]] = Field(default=None, description="ephemeral_cluster: real Dataproc ClusterConfig fields deep-merged over cluster_config (autoscaling_config, initialization_actions, ...).")
    keep_preexisting_cluster: bool = Field(default=True, description="ephemeral_cluster: leave a cluster that already existed before the run in place (never delete someone else's cluster).")

    batch_id: Optional[str] = Field(default=None, description="mode serverless: batch id prefix; the run id is appended so every run is unique (default: the asset name).")
    runtime_version: Optional[str] = Field(default=None, description="mode serverless: Dataproc Serverless runtime version, e.g. '2.2'.")
    batch_overrides: Optional[Dict[str, Any]] = Field(default=None, description="mode serverless: real Batch fields deep-merged over the generated batch (environment_config.execution_config.subnetwork_uri / service_account, ...).")

    poll_interval_seconds: float = Field(default=10.0, description="mode cluster: seconds between job status polls.")
    timeout_seconds: int = Field(default=3600, description="Fail the asset if the job or batch hasn't finished after this many seconds.")
    dry_run: bool = Field(default=False, description="Record the job request (job_config or batch) as metadata without calling Dataproc.")

    group_name: str = Field(default="dataproc", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys this job waits for.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default ['dataproc', 'spark'] or ['dataproc', 'hive']).")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(
            data,
            lists=("deps", "owners", "kinds", "python_file_uris", "jar_file_uris", "file_uris", "archive_uris"),
            tags=("asset_tags", "labels"),
            strs=("properties", "script_variables"),
        )
        if isinstance(data, dict):
            if isinstance(data.get("args"), (list, tuple)):  # YAML numbers in args become strings
                data["args"] = [str(x).lower() if isinstance(x, bool) else str(x) for x in data["args"]]
            for k in ("mode", "job_type"):
                if isinstance(data.get(k), str):
                    data[k] = data[k].strip().lower().replace("sparksql", "spark_sql").replace("spark-sql", "spark_sql")
        return data

    @model_validator(mode="after")
    def _validate(self):
        name = "DataprocJobAssetComponent"
        if self.mode not in ("cluster", "serverless"):
            raise ValueError(f"{name}: mode must be 'cluster' or 'serverless'; got {self.mode!r}.")
        allowed = _CLUSTER_JOB_TYPES if self.mode == "cluster" else _SERVERLESS_JOB_TYPES
        if self.job_type not in allowed:
            raise ValueError(f"{name}: job_type for mode {self.mode!r} must be one of {', '.join(allowed)}; got {self.job_type!r}.")
        if self.mode == "cluster" and not self.cluster_name and not self.ephemeral_cluster:
            raise ValueError(f"{name}: mode 'cluster' needs cluster_name (or ephemeral_cluster: true).")
        if self.mode == "serverless" and self.ephemeral_cluster:
            raise ValueError(f"{name}: ephemeral_cluster only applies to mode 'cluster'.")
        if self.job_type == "pyspark" and not self.main_python_file_uri:
            raise ValueError(f"{name}: job_type 'pyspark' needs main_python_file_uri.")
        if self.job_type == "spark" and not (self.main_jar_file_uri or self.main_class):
            raise ValueError(f"{name}: job_type 'spark' needs main_jar_file_uri or main_class.")
        if self.job_type in ("spark_sql", "hive", "pig"):
            if self.mode == "serverless" and not self.query_file_uri:
                raise ValueError(f"{name}: serverless spark_sql needs query_file_uri.")
            if not (self.query_file_uri or self.query_list):
                raise ValueError(f"{name}: job_type {self.job_type!r} needs query_file_uri or query_list.")
            if self.query_file_uri and self.query_list:
                raise ValueError(f"{name}: set query_file_uri or query_list, not both.")
        if self.timeout_seconds <= 0 or self.poll_interval_seconds <= 0:
            raise ValueError(f"{name}: timeout_seconds and poll_interval_seconds must be positive.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Dataproc Job", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()],
            )
        default_kinds = {"dataproc", "hive" if component.job_type == "hive" else "pig" if component.job_type == "pig" else "spark"}

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"Dataproc {component.job_type} job ({component.mode})",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else default_kinds,
            retry_policy=_retry_policy,
            pool=component.pool,
            required_resource_keys={component.resource_key},
        )
        def _dataproc_job(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            run_id = context.run.run_id if context.run else "00000000"
            metadata: Dict[str, Any] = {
                "mode": dg.MetadataValue.text(component.mode),
                "job_type": dg.MetadataValue.text(component.job_type),
                "project_id": dg.MetadataValue.text(component.project_id),
                "region": dg.MetadataValue.text(component.region),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            dataproc = getattr(context.resources, component.resource_key)

            if component.mode == "serverless":
                batch_id = _resource_id(component.batch_id or component.asset_name, run_id)
                batch = build_batch_config(component)
                metadata["batch_id"] = dg.MetadataValue.text(batch_id)
                if component.dry_run:
                    metadata["batch"] = dg.MetadataValue.json(batch)
                    context.log.info(f"[dry_run] would create batch {batch_id}: {batch}")
                    return dg.MaterializeResult(metadata=metadata)
                try:
                    result = dataproc.create_batch_and_wait(
                        component.project_id, component.region, batch_id, batch,
                        timeout_seconds=component.timeout_seconds, log=context.log,
                    )
                except (RuntimeError, TimeoutError) as exc:
                    raise dg.Failure(description=str(exc), metadata=metadata) from exc
                metadata["state"] = dg.MetadataValue.text(str(result.get("state")))
                metadata["console_url"] = dg.MetadataValue.url(
                    f"https://console.cloud.google.com/dataproc/batches/{component.region}/{batch_id}?project={component.project_id}"
                )
                return dg.MaterializeResult(metadata=metadata)

            cluster_name = component.cluster_name or _resource_id(component.asset_name, run_id)
            job_config = build_job_config(component)
            metadata["cluster_name"] = dg.MetadataValue.text(cluster_name)
            if component.dry_run:
                metadata["job_config"] = dg.MetadataValue.json(job_config)
                if component.ephemeral_cluster:
                    metadata["cluster_config"] = dg.MetadataValue.json(component.cluster_config or {})
                context.log.info(f"[dry_run] would submit {component.job_type} job to {cluster_name}: {job_config}")
                return dg.MaterializeResult(metadata=metadata)
            try:
                if component.ephemeral_cluster:
                    result = dataproc.run_on_ephemeral_cluster(
                        component.project_id, component.region, cluster_name, component.job_type, job_config,
                        cluster_config=component.cluster_config,
                        cluster_config_overrides=component.cluster_config_overrides,
                        poll_interval_seconds=component.poll_interval_seconds,
                        timeout_seconds=component.timeout_seconds,
                        keep_preexisting=component.keep_preexisting_cluster,
                        log=context.log,
                    )
                else:
                    result = dataproc.submit_job_and_wait(
                        component.project_id, component.region, cluster_name, component.job_type, job_config,
                        poll_interval_seconds=component.poll_interval_seconds,
                        timeout_seconds=component.timeout_seconds,
                        log=context.log,
                    )
            except (RuntimeError, TimeoutError) as exc:
                raise dg.Failure(description=str(exc), metadata=metadata) from exc
            job_id = str(result.get("job_id"))
            metadata["job_id"] = dg.MetadataValue.text(job_id)
            metadata["job_status"] = dg.MetadataValue.text(str(result.get("job_status")))
            if result.get("driver_output_uri"):
                metadata["driver_output_uri"] = dg.MetadataValue.text(str(result["driver_output_uri"]))
            if result.get("cluster_action"):
                metadata["cluster_action"] = dg.MetadataValue.text(str(result["cluster_action"]))
            metadata["console_url"] = dg.MetadataValue.url(
                f"https://console.cloud.google.com/dataproc/jobs/{job_id}?project={component.project_id}&region={component.region}"
            )
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_dataproc_job])
