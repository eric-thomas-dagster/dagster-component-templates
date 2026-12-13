"""SparkSubmitAssetComponent.

Run `spark-submit` as a Dagster asset -- the Airflow `SparkSubmitOperator` equivalent for a Spark cluster reached
through a local Spark install (standalone `spark://` master, YARN, a `k8s://` master URL or `local[*]`).
`spark_submit_resource` offers the same command as an injectable resource method for your own assets; this
component is the no-code asset.

Builds the documented `spark-submit` command line (`--master`, `--deploy-mode`, `--class`, `--name`, one
`--conf key=value` per entry, comma-joined `--packages` / `--jars` / `--py-files` / `--files` / `--archives`,
memory/core/executor sizing, `--queue`, Kerberos `--principal` / `--keytab` or `--proxy-user`), then the
application and its arguments. Output is streamed into the Dagster log; a non-zero exit code (outside
`success_exit_codes`) or a timeout fails the asset, with the output tail attached.
"""
import os
import shlex
import time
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


def _build_spark_submit_command(component, master: Optional[str]) -> List[str]:
    binary = component.spark_submit_binary
    if component.spark_home and binary == "spark-submit":
        binary = os.path.join(component.spark_home, "bin", "spark-submit")
    cmd: List[str] = [binary]
    if master:
        cmd += ["--master", master]
    if component.deploy_mode:
        cmd += ["--deploy-mode", component.deploy_mode]
    if component.class_name:
        cmd += ["--class", component.class_name]
    if component.name:
        cmd += ["--name", component.name]
    for flag, value in (
        ("--driver-memory", component.driver_memory),
        ("--executor-memory", component.executor_memory),
        ("--driver-cores", component.driver_cores),
        ("--executor-cores", component.executor_cores),
        ("--num-executors", component.num_executors),
        ("--total-executor-cores", component.total_executor_cores),
        ("--queue", component.queue),
    ):
        if value is not None:
            cmd += [flag, str(value)]
    for flag, values in (
        ("--packages", component.packages),
        ("--exclude-packages", component.exclude_packages),
        ("--repositories", component.repositories),
        ("--jars", component.jars),
        ("--py-files", component.py_files),
        ("--files", component.files),
        ("--archives", component.archives),
    ):
        if values:
            cmd += [flag, ",".join(values)]
    if component.driver_class_path:
        cmd += ["--driver-class-path", component.driver_class_path]
    if component.properties_file:
        cmd += ["--properties-file", component.properties_file]
    if component.principal:
        cmd += ["--principal", component.principal]
    if component.keytab:
        cmd += ["--keytab", component.keytab]
    if component.proxy_user:
        cmd += ["--proxy-user", component.proxy_user]
    for k, v in (component.conf or {}).items():
        cmd += ["--conf", f"{k}={v}"]
    if component.verbose:
        cmd.append("--verbose")
    cmd += list(component.extra_args or [])
    cmd.append(component.application)
    cmd += [str(a) for a in (component.application_args or [])]
    return cmd


def _run_subprocess(cmd: List[str], cwd: Optional[str], env: Dict[str, str], timeout_seconds: Optional[float], log) -> Dict[str, Any]:
    """Run cmd, streaming each output line into the Dagster log; kill it after timeout_seconds."""
    import subprocess
    import threading

    proc = subprocess.Popen(
        cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
    )
    timed_out = {"flag": False}
    timer = None
    if timeout_seconds:
        def _kill():
            timed_out["flag"] = True
            proc.kill()
        timer = threading.Timer(timeout_seconds, _kill)
        timer.start()
    lines: List[str] = []
    try:
        for line in proc.stdout or []:
            line = line.rstrip("\n")
            lines.append(line)
            log.info(line)
        proc.wait()
    finally:
        if timer:
            timer.cancel()
    return {"exit_code": proc.returncode, "lines": lines, "timed_out": timed_out["flag"]}


def _redact(cmd: List[str]) -> str:
    """The command for logs and metadata, with --conf values whose key looks secret masked."""
    out: List[str] = []
    for i, part in enumerate(cmd):
        if i > 0 and cmd[i - 1] == "--conf" and "=" in part:
            key = part.split("=", 1)[0]
            if any(w in key.lower() for w in ("password", "secret", "token", "credential")):
                part = f"{key}=***"
        out.append(shlex.quote(part))
    return " ".join(out)


class SparkSubmitAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run `spark-submit` (application, class, master, deploy mode, conf, packages, jars, py files, args) as a
    Dagster asset; a non-zero exit fails it.

    ```yaml
    type: dagster_community_components.SparkSubmitAssetComponent
    attributes:
      asset_name: daily_sessions_spark
      application: /opt/jobs/sessions.py
      master: yarn
      deploy_mode: cluster
      conf:
        spark.executor.memory: 4g
      packages: [org.apache.spark:spark-avro_2.12:3.5.1]
      application_args: ["--date", "2026-12-12"]
    ```
    """

    asset_name: str = Field(description="Dagster asset key for the Spark application run.")
    application: str = Field(description="Application to submit: a .py file, a .jar, or an hdfs:// / s3a:// / gs:// URL to one.")
    class_name: Optional[str] = Field(default=None, description="--class: main class of a Java/Scala application.")
    master: Optional[str] = Field(default=None, description="--master URL: yarn, spark://host:7077, k8s://https://host:443, local[*].")
    master_env_var: Optional[str] = Field(default=None, description="Env var holding the master URL (used when master is unset).", json_schema_extra={"ui:widget": "env_var"})
    deploy_mode: Optional[str] = Field(default=None, description="--deploy-mode: 'client' or 'cluster'.")
    name: Optional[str] = Field(default=None, description="--name: Spark application name (default: Spark's own).")
    conf: Optional[Dict[str, str]] = Field(default=None, description="Spark configuration; each entry becomes --conf key=value.")
    packages: Optional[List[str]] = Field(default=None, description="--packages: Maven coordinates (groupId:artifactId:version).")
    exclude_packages: Optional[List[str]] = Field(default=None, description="--exclude-packages: groupId:artifactId entries to exclude while resolving packages.")
    repositories: Optional[List[str]] = Field(default=None, description="--repositories: extra Maven repository URLs.")
    jars: Optional[List[str]] = Field(default=None, description="--jars: jars for the driver and executor classpaths.")
    py_files: Optional[List[str]] = Field(default=None, description="--py-files: .py/.zip/.egg files for the PYTHONPATH.")
    files: Optional[List[str]] = Field(default=None, description="--files: files placed in each executor's working directory.")
    archives: Optional[List[str]] = Field(default=None, description="--archives: archives extracted into each executor's working directory.")
    driver_memory: Optional[str] = Field(default=None, description="--driver-memory, e.g. '2g'.")
    executor_memory: Optional[str] = Field(default=None, description="--executor-memory, e.g. '4g'.")
    driver_cores: Optional[int] = Field(default=None, description="--driver-cores (cluster deploy mode).")
    executor_cores: Optional[int] = Field(default=None, description="--executor-cores.")
    num_executors: Optional[int] = Field(default=None, description="--num-executors (YARN, Kubernetes).")
    total_executor_cores: Optional[int] = Field(default=None, description="--total-executor-cores (standalone, Mesos).")
    queue: Optional[str] = Field(default=None, description="--queue: YARN queue.")
    driver_class_path: Optional[str] = Field(default=None, description="--driver-class-path.")
    properties_file: Optional[str] = Field(default=None, description="--properties-file: a Spark properties file (default conf/spark-defaults.conf).")
    principal: Optional[str] = Field(default=None, description="--principal: Kerberos principal (with keytab).")
    keytab: Optional[str] = Field(default=None, description="--keytab: path to the Kerberos keytab for principal.")
    proxy_user: Optional[str] = Field(default=None, description="--proxy-user: user to impersonate (not combinable with principal/keytab).")
    verbose: bool = Field(default=False, description="Add --verbose.")
    application_args: Optional[List[str]] = Field(default=None, description="Arguments passed to the application after its path.")
    extra_args: Optional[List[str]] = Field(default=None, description="Extra spark-submit options placed before the application, as-is.")
    env: Optional[Dict[str, str]] = Field(default=None, description="Extra environment variables for spark-submit (e.g. HADOOP_CONF_DIR, PYSPARK_PYTHON, JAVA_HOME).")
    spark_home: Optional[str] = Field(default=None, description="SPARK_HOME; when set (and spark_submit_binary is the default), $SPARK_HOME/bin/spark-submit is run and SPARK_HOME is exported.")
    spark_submit_binary: str = Field(default="spark-submit", description="spark-submit executable (name on PATH or full path).")
    working_dir: Optional[str] = Field(default=None, description="Working directory for spark-submit (default: the code location's).")
    success_exit_codes: Optional[List[int]] = Field(default=None, description="Exit codes treated as success besides 0.")
    log_tail_lines: int = Field(default=200, description="How many trailing output lines to keep in the spark_log_tail metadata.")
    dry_run: bool = Field(default=False, description="Log and record the spark-submit command without running it.")

    group_name: str = Field(default="spark", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys this Spark job waits for.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default ['spark']).")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level).")
    timeout_seconds: Optional[float] = Field(default=None, description="Kill spark-submit and fail the asset after this many seconds.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        data = coerce_field_shapes(
            data,
            lists=("deps", "owners", "kinds", "packages", "exclude_packages", "repositories", "jars", "py_files", "files", "archives"),
            tags=("asset_tags",),
            strs=("conf", "env"),
        )
        if isinstance(data, dict):  # YAML numbers in argument lists ("--days", 7) become strings
            for k in ("application_args", "extra_args"):
                if isinstance(data.get(k), (list, tuple)):
                    data[k] = [str(x).lower() if isinstance(x, bool) else str(x) for x in data[k]]
        return data

    @model_validator(mode="after")
    def _validate(self):
        if self.deploy_mode is not None and self.deploy_mode not in ("client", "cluster"):
            raise ValueError(f"SparkSubmitAssetComponent: deploy_mode must be 'client' or 'cluster', got {self.deploy_mode!r}.")
        if self.proxy_user and (self.principal or self.keytab):
            raise ValueError("SparkSubmitAssetComponent: proxy_user cannot be combined with principal/keytab (spark-submit does not support it).")
        if bool(self.principal) != bool(self.keytab):
            raise ValueError("SparkSubmitAssetComponent: set principal and keytab together.")
        if self.log_tail_lines < 0:
            raise ValueError("SparkSubmitAssetComponent: log_tail_lines must be >= 0.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Spark Submit", editable=True)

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

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"spark-submit {component.application}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"spark"},
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _spark_submit(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            master = component.master
            if master is None and component.master_env_var:
                master = os.environ.get(component.master_env_var)
                if not master:
                    raise dg.Failure(description=f"Env var {component.master_env_var!r} (master_env_var) is not set.")
            cmd = _build_spark_submit_command(component, master)
            shown = _redact(cmd)
            metadata: Dict[str, Any] = {
                "spark_submit_command": dg.MetadataValue.text(shown),
                "dry_run": dg.MetadataValue.bool(component.dry_run),
            }
            if master:
                metadata["master"] = dg.MetadataValue.text(master)
            if component.dry_run:
                context.log.info(f"[dry_run] would run: {shown}")
                return dg.MaterializeResult(metadata=metadata)

            context.log.info(f"$ {shown}")
            env = {**os.environ, **{k: str(v) for k, v in (component.env or {}).items()}}
            if component.spark_home:
                env.setdefault("SPARK_HOME", component.spark_home)
            started = time.time()
            outcome = _run_subprocess(cmd, component.working_dir, env, component.timeout_seconds, context.log)
            metadata["exit_code"] = dg.MetadataValue.int(int(outcome["exit_code"] if outcome["exit_code"] is not None else -1))
            metadata["duration_seconds"] = dg.MetadataValue.float(round(time.time() - started, 3))
            tail = "\n".join(outcome["lines"][-component.log_tail_lines:]) if component.log_tail_lines else ""
            if tail:
                metadata["spark_log_tail"] = dg.MetadataValue.text(tail)
            if outcome["timed_out"]:
                raise dg.Failure(description=f"spark-submit timed out after {component.timeout_seconds}s and was killed.", metadata=metadata)
            if outcome["exit_code"] not in ({0} | set(component.success_exit_codes or [])):
                raise dg.Failure(description=f"spark-submit exited with code {outcome['exit_code']}.", metadata=metadata)
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_spark_submit])
