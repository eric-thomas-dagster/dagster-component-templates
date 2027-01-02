"""Spark on Kubernetes Operator Asset Component.

Submit a SparkApplication CRD to the Kubernetes Spark Operator
(spark-on-k8s-operator by kubeflow) and poll to terminal state
(COMPLETED / FAILED). Right for organizations that wrap PySpark ETLs
behind a config-driven framework and submit them as SparkApplication
resources — Dagster wraps each submission as an asset with lineage,
retry policy, and materialization history.

Distinct from `pyspark_pipeline` which runs Spark in-process. This
component talks to k8s, applies the CRD, and monitors the status.

Requires: kubectl on PATH OR kubernetes Python client (auto-uses
in-cluster config if running inside the cluster, otherwise ~/.kube/config).
"""
from typing import Any, Dict, List, Optional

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


class SparkK8sOperatorAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Submit a SparkApplication to the Spark Operator and materialize on completion.

    Common pattern — a config-driven Spark ETL framework generates
    SparkApplication YAML per job; Dagster wraps each submission as one
    asset with retry + lineage. Set `spark_application_body` to your
    templated CRD spec (below `spec:`); the component prepends the
    metadata/apiVersion/kind wrapper.

    Example:

        ```yaml
        type: dagster_community_components.SparkK8sOperatorAssetComponent
        attributes:
          asset_name: nightly_orders_etl
          group_name: data_ingest
          namespace: spark-jobs
          spark_application_name: orders-etl
          spark_application_body:
            type: Python
            pythonVersion: "3"
            mode: cluster
            image: harbor.acme.internal/data-ingest/orders-etl:v1.2.3
            imagePullPolicy: Always
            mainApplicationFile: local:///opt/spark/work-dir/orders_etl.py
            sparkVersion: "3.5.0"
            driver:
              cores: 2
              memory: 4g
              serviceAccount: spark-driver
            executor:
              cores: 2
              instances: 6
              memory: 8g
          poll_interval_seconds: 15
          timeout_seconds: 7200
        ```
    """

    asset_name: str = Field(description="Dagster asset name.")
    group_name: str = Field(description="Dagster asset group.")

    namespace: str = Field(description="k8s namespace where the SparkApplication is submitted.")
    spark_application_name: str = Field(description="metadata.name for the SparkApplication CRD.")
    spark_application_body: Dict[str, Any] = Field(
        description="The `spec:` block of the SparkApplication CRD. Component prepends apiVersion/kind/metadata.",
    )
    api_version: str = Field(default="sparkoperator.k8s.io/v1beta2", description="CRD apiVersion.")

    poll_interval_seconds: int = Field(default=15, description="Seconds between status polls.")
    timeout_seconds: int = Field(default=7200, description="Deadline for the SparkApplication to reach terminal state.")

    labels: Optional[Dict[str, str]] = Field(default=None, description="Optional metadata.labels for tagging + team lookup.")
    annotations: Optional[Dict[str, str]] = Field(default=None, description="Optional metadata.annotations.")

    kube_context: Optional[str] = Field(default=None, description="Optional kubectl context name (uses current-context if unset).")
    delete_on_success: bool = Field(
        default=True,
        description="Delete the SparkApplication CRD after successful completion (keeps CRD count from ballooning).",
    )
    deps: Optional[List[str]] = Field(default=None, description="Optional upstream asset dependencies.")

    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in spark_application_name, spark_application_body, labels and annotations; put the date in the name when partitions can run at the same time.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps',), csv=('partition_values',), tags=())

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Spark K8s Operator Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        upstream_deps = [dg.AssetDep(dg.AssetKey(k)) for k in (self.deps or [])]

        @dg.asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            name=_self.asset_name,
            group_name=_self.group_name,
            compute_kind="spark_on_k8s",
            deps=upstream_deps,
        )
        def _the_asset(context: dg.AssetExecutionContext):
            # This run's own settings: partition tokens filled in, unchanged for an unpartitioned run.
            run_config = _self.model_copy(update=_substitute_partition(
                {f: getattr(_self, f) for f in ('spark_application_name', 'spark_application_body', 'labels', 'annotations')}, _partition_vars(context)))
            import json
            import subprocess
            import time
            import tempfile

            # Build the full SparkApplication CRD.
            spark_app = {
                "apiVersion": run_config.api_version,
                "kind": "SparkApplication",
                "metadata": {
                    "name": run_config.spark_application_name,
                    "namespace": run_config.namespace,
                    "labels": run_config.labels or {},
                    "annotations": run_config.annotations or {},
                },
                "spec": run_config.spark_application_body,
            }

            # Write to a tempfile so kubectl apply -f can read it.
            with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False, encoding="utf-8") as f:
                # PyYAML is optional — fall back to JSON, which kubectl also accepts.
                try:
                    import yaml
                    yaml.safe_dump(spark_app, f, sort_keys=False)
                except ImportError:
                    json.dump(spark_app, f)
                spec_path = f.name

            kubectl_ctx = ["--context", run_config.kube_context] if run_config.kube_context else []

            # Delete any leftover SparkApp with the same name (idempotent).
            subprocess.run(
                ["kubectl", *kubectl_ctx, "-n", run_config.namespace, "delete", "sparkapplication",
                 run_config.spark_application_name, "--ignore-not-found=true", "--wait=true"],
                capture_output=True, timeout=60,
            )

            # Apply the fresh spec.
            apply = subprocess.run(
                ["kubectl", *kubectl_ctx, "apply", "-f", spec_path],
                capture_output=True, text=True, timeout=60, encoding="utf-8",
            )
            if apply.returncode != 0:
                raise Exception(f"kubectl apply failed: {apply.stderr[:400]}")
            context.log.info(f"Submitted SparkApplication {run_config.namespace}/{run_config.spark_application_name}")

            # Poll status.
            deadline = time.time() + run_config.timeout_seconds
            terminal = {"COMPLETED", "FAILED", "SUBMISSION_FAILED", "UNKNOWN"}
            last_state = None
            while time.time() < deadline:
                time.sleep(run_config.poll_interval_seconds)
                q = subprocess.run(
                    ["kubectl", *kubectl_ctx, "-n", run_config.namespace, "get", "sparkapplication",
                     run_config.spark_application_name, "-o", "json"],
                    capture_output=True, text=True, timeout=30, encoding="utf-8",
                )
                if q.returncode != 0:
                    continue
                try:
                    body = json.loads(q.stdout)
                except Exception:  # noqa: BLE001
                    continue
                state = ((body.get("status") or {}).get("applicationState") or {}).get("state", "")
                if state and state != last_state:
                    context.log.info(f"SparkApplication state: {state}")
                    last_state = state
                if state in terminal:
                    if state == "COMPLETED":
                        # Capture executor + driver pod info as metadata.
                        driver_info = (body.get("status") or {}).get("driverInfo") or {}
                        executor_state = (body.get("status") or {}).get("executorState") or {}
                        context.add_output_metadata({
                            "final_state": state,
                            "driver_pod": dg.MetadataValue.text(str(driver_info.get("podName", ""))),
                            "executor_count": dg.MetadataValue.int(len(executor_state)),
                            "start_time": dg.MetadataValue.text(str((body.get("status") or {}).get("submissionTime", ""))),
                            "completion_time": dg.MetadataValue.text(str((body.get("status") or {}).get("terminationTime", ""))),
                            "web_ui_ingress": dg.MetadataValue.text(str(driver_info.get("webUIIngressAddress", ""))),
                        })
                        if run_config.delete_on_success:
                            subprocess.run(
                                ["kubectl", *kubectl_ctx, "-n", run_config.namespace, "delete",
                                 "sparkapplication", run_config.spark_application_name, "--wait=false"],
                                capture_output=True, timeout=30,
                            )
                        return
                    else:
                        err_msg = ((body.get("status") or {}).get("applicationState") or {}).get("errorMessage") or state
                        raise Exception(f"SparkApplication ended in {state}: {err_msg[:400]}")

            raise Exception(
                f"SparkApplication did not reach terminal state within {run_config.timeout_seconds}s "
                f"(last state={last_state}, namespace={run_config.namespace}, name={run_config.spark_application_name})"
            )

        return dg.Definitions(assets=[_the_asset])
