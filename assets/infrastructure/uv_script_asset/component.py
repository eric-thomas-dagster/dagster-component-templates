"""UvScriptAssetComponent.

Run a Python script in an environment uv builds at run time, through Dagster Pipes: the Airflow
`@task.virtualenv` (or `PythonVirtualenvOperator`) equivalent with no venv to manage. Each run is

    uv run --no-project --isolated --with dagster-pipes [--with <requirement> ...] [--python <version>]
           [--index-url <first> --extra-index-url <rest> ...] python <script_path> [<args> ...]

launched by `dagster.PipesSubprocessClient`. uv caches the packages, so after the first run the
environment is built from the local cache.

The script calls `dagster_pipes.open_dagster_pipes()`. `context.extras` holds this component's `extras`
plus `inputs`: one entry per `upstream_asset_keys` key with that asset's value (a DataFrame is passed as a
list of row dicts). `context.report_asset_materialization(metadata=...)` becomes this asset's metadata, and
the last `context.report_custom_message(value)` becomes the asset's value (stored by the IO manager); with no
custom message the value is None.
"""
import json
import os
import shutil
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field, model_validator


def build_uv_command(
    script_path: str,
    requirements: Optional[List[str]] = None,
    python_version: Optional[str] = None,
    index_urls: Optional[List[str]] = None,
    args: Optional[List[str]] = None,
    uv_executable: str = "uv",
) -> List[str]:
    """The `uv run --no-project --isolated ...` command line for a script (dagster-pipes always added)."""
    cmd = [uv_executable, "run", "--no-project", "--isolated", "--with", "dagster-pipes"]
    for req in requirements or []:
        cmd += ["--with", req]
    if python_version:
        cmd += ["--python", str(python_version)]
    for i, url in enumerate(index_urls or []):
        cmd += ["--index-url" if i == 0 else "--extra-index-url", url]
    cmd += ["python", script_path]
    cmd += [str(a) for a in (args or [])]
    return cmd


def _jsonable(value: Any) -> Any:
    """An upstream value as JSON for Pipes extras: a DataFrame becomes a list of row dicts."""
    if hasattr(value, "to_dict") and hasattr(value, "columns"):
        return json.loads(value.to_json(orient="records", date_format="iso"))
    return json.loads(json.dumps(value, default=str))


class UvScriptAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a Python script through Dagster Pipes in a uv environment built at run time from `requirements`."""

    asset_name: str = Field(description="Dagster asset key emitted by this component.")
    script_path: str = Field(
        description="The Python script to run (absolute, relative to the working directory, or relative to this "
        "component's folder). It calls dagster_pipes.open_dagster_pipes(); see the README."
    )
    requirements: Optional[List[str]] = Field(
        default=None,
        description="Package specs installed into the run-time environment with `uv run --with`, e.g. "
        "['pandas==2.2.2', 'requests>=2.31']. dagster-pipes is always added.",
    )
    python_version: Optional[str] = Field(
        default=None,
        description="Python for the environment (`uv run --python`), e.g. '3.11'. uv downloads it if missing. "
        "Default: uv's choice (the first Python on PATH).",
    )
    index_urls: Optional[List[str]] = Field(
        default=None,
        description="Package indexes: the first becomes --index-url, the rest --extra-index-url (pip's "
        "index_urls convention). Put credentials in UV_INDEX_* env vars, not in the URL.",
    )
    extras: Optional[Dict[str, Any]] = Field(
        default=None,
        description="JSON passed to the script as Pipes extras (context.extras / context.get_extra(name)).",
    )
    upstream_asset_keys: Optional[List[str]] = Field(
        default=None,
        description="Upstream assets whose values are passed to the script in context.extras['inputs'], keyed by "
        "asset key ('a/b' style). A DataFrame is passed as a list of row dicts; other values as JSON.",
    )
    args: Optional[List[str]] = Field(default=None, description="Command-line arguments after the script path.")
    env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="Extra environment variables for the script (merged over the process environment). Not for "
        "secrets in YAML: use Dagster env templating.",
    )
    cwd: Optional[str] = Field(default=None, description="Working directory for the script.")
    uv_executable: str = Field(default="uv", description="The uv executable (a name on PATH or a path).")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage only (no value passed).")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Additional key-value tags applied to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (auto-includes 'python').")

    @model_validator(mode="before")
    @classmethod
    def _coerce_lists(cls, data):
        if isinstance(data, dict):
            for key in ("requirements", "index_urls", "upstream_asset_keys", "args", "deps", "owners", "kinds"):
                if isinstance(data.get(key), str):
                    data = {**data, key: [data[key]]}
        return data

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="uv Script Asset", editable=True)

    def _script(self, context) -> str:
        path = self.script_path
        if not os.path.isabs(path) and not os.path.exists(path) and getattr(context, "path", None) is not None:
            candidate = os.path.join(str(context.path), path)
            if os.path.exists(candidate):
                return candidate
        return path

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        script = self._script(context)
        command = build_uv_command(script, self.requirements, self.python_version, self.index_urls, self.args,
                                   self.uv_executable)
        upstream = list(self.upstream_asset_keys or [])
        ins = {f"in_{i}": dg.AssetIn(key=dg.AssetKey.from_user_string(k)) for i, k in enumerate(upstream)}
        kinds = set(self.kinds or []) | {"python"}

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            ins=ins or None,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            group_name=self.group_name,
            description=self.description or f"uv run {os.path.basename(script)} (Dagster Pipes)",
            owners=self.owners,
            tags=self.asset_tags,
            kinds=kinds,
        )
        def _uv_script_asset(context: dg.AssetExecutionContext, **inputs):
            if shutil.which(component.uv_executable) is None and not os.path.exists(component.uv_executable):
                raise dg.Failure(f"uv_script_asset: {component.uv_executable!r} not found. Install uv: "
                                 "https://docs.astral.sh/uv/getting-started/installation/")
            extras = dict(component.extras or {})
            if upstream:
                extras["inputs"] = {k: _jsonable(inputs[f"in_{i}"]) for i, k in enumerate(upstream)}
            context.log.info("uv_script_asset: " + " ".join(command))
            client = dg.PipesSubprocessClient(env=component.env_vars or None, cwd=component.cwd)
            invocation = client.run(context=context, command=command, extras=extras)
            metadata: Dict[str, Any] = {}
            for result in invocation.get_results():
                if isinstance(result, dg.MaterializeResult) and result.metadata:
                    metadata.update(result.metadata)
            metadata["uv_command"] = dg.MetadataValue.text(" ".join(command))
            messages = invocation.get_custom_messages()
            return dg.Output(messages[-1] if messages else None, metadata=metadata)

        return dg.Definitions(assets=[_uv_script_asset])
