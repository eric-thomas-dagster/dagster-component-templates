"""DbtArtifactsStoreComponent.

Keeps one "production state" of a dbt project in object storage, which dbt Cloud kept for you and Dagster
does not (runs are ephemeral, on Serverless especially):

- an upload asset, downstream of the dbt assets you name (`after_asset_keys`), that copies
  `<project_dir>/target/manifest.json` (and `run_results.json`, ...) to `store_url` after they materialize in
  the same run (if they fail, the upload is skipped, so the store only ever holds a successful run's state);
- `download_at_load: true` copies them back to `state_path` when definitions load, which is where
  dagster-dbt's `DbtProject(state_path=...)` (DbtProjectComponent `project.state_path`) looks for
  `--state` / `--defer` and `state:modified` selection.

`upload_dbt_artifacts()` and `download_dbt_artifacts()` are public functions (also static methods of the
component) for your own ops, a CI step or a sensor. `store_url` is any fsspec URL (s3://, gs://, abfs://,
a local folder, ...); credentials come from the filesystem's own chain or `storage_options_env_vars`.
"""
import json
import os
from typing import Any, Dict, List, Optional, Sequence

import dagster as dg
from pydantic import Field

DEFAULT_ARTIFACTS = ("manifest.json", "run_results.json")


def _storage_options(options: Optional[Dict[str, Any]], env_vars: Optional[Dict[str, str]]) -> Dict[str, Any]:
    """storage_options merged with values read from the env vars named in storage_options_env_vars (they win).
    A bare region_name goes into client_kwargs.region_name, where s3fs reads it."""
    out = dict(options or {})
    for key, env_name in (env_vars or {}).items():
        value = os.environ.get(env_name)
        if value is None:
            raise ValueError(f"storage_options_env_vars: environment variable {env_name!r} (for {key!r}) is not set.")
        out[key] = value
    region_name = out.pop("region_name", None)
    if region_name is not None:
        client_kwargs = dict(out.get("client_kwargs") or {})
        client_kwargs.setdefault("region_name", region_name)
        out["client_kwargs"] = client_kwargs
    return out


def _join(base: str, name: str) -> str:
    return base.rstrip("/") + "/" + name


def upload_dbt_artifacts(
    target_dir: str,
    store_url: str,
    artifacts: Sequence[str] = DEFAULT_ARTIFACTS,
    storage_options: Optional[Dict[str, Any]] = None,
    required: Sequence[str] = ("manifest.json",),
) -> List[Dict[str, Any]]:
    """Copy each artifact present in `target_dir` to `store_url/<name>` (overwriting). A name in `required`
    that is missing raises FileNotFoundError; other missing names are skipped. Returns
    [{name, url, bytes}] for the files copied."""
    import fsspec

    missing = [n for n in required if n in artifacts and not os.path.isfile(os.path.join(target_dir, n))]
    if missing:
        raise FileNotFoundError(f"dbt artifacts {missing} not found in {target_dir} (did dbt run in this process?)")
    fs, root = fsspec.core.url_to_fs(store_url, **(storage_options or {}))
    try:
        fs.makedirs(root, exist_ok=True)
    except Exception:  # noqa: BLE001 -- object stores have no real folders
        pass
    copied = []
    for name in artifacts:
        local = os.path.join(target_dir, name)
        if not os.path.isfile(local):
            continue
        with open(local, "rb") as src, fs.open(_join(root, name), "wb") as dst:
            dst.write(src.read())
        copied.append({"name": name, "url": _join(store_url, name), "bytes": os.path.getsize(local)})
    return copied


def download_dbt_artifacts(
    store_url: str,
    state_dir: str,
    artifacts: Sequence[str] = DEFAULT_ARTIFACTS,
    storage_options: Optional[Dict[str, Any]] = None,
) -> List[str]:
    """Copy each artifact present at `store_url/<name>` to `state_dir/<name>` (creating state_dir). Missing
    remote files are skipped (a first deployment has no state yet). Returns the local paths written."""
    import fsspec

    fs, root = fsspec.core.url_to_fs(store_url, **(storage_options or {}))
    os.makedirs(state_dir, exist_ok=True)
    written = []
    for name in artifacts:
        remote = _join(root, name)
        if not fs.exists(remote):
            continue
        local = os.path.join(state_dir, name)
        tmp = local + ".part"
        with fs.open(remote, "rb") as src, open(tmp, "wb") as dst:
            dst.write(src.read())
        os.replace(tmp, local)
        written.append(local)
    return written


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


class DbtArtifactsStoreComponent(dg.Component, dg.Model, dg.Resolvable):
    """Upload a dbt project's manifest.json / run_results.json to object storage after the dbt assets
    materialize, and (optionally) download them to the project's state path when definitions load."""

    upload_dbt_artifacts = staticmethod(upload_dbt_artifacts)
    download_dbt_artifacts = staticmethod(download_dbt_artifacts)

    asset_name: str = Field(description="Key of the upload asset.")
    store_url: str = Field(
        description="fsspec folder URL holding the production state, e.g. 's3://acme-dbt/state/prod' or "
        "'gs://acme-dbt/state/prod' (one per deployment). Files are written as <store_url>/<name>.",
    )
    project_dir: str = Field(description="The dbt project folder (where dbt_project.yml is).")
    target_path: Optional[str] = Field(
        default=None,
        description="Where dbt writes its artifacts: absolute, or relative to project_dir. Default 'target'.",
    )
    after_asset_keys: List[str] = Field(
        description="The dbt assets (or any assets) the upload runs after, e.g. the DbtProjectComponent's model "
        "keys. Put the upload asset in the same job: when one of these fails, the upload is skipped.",
    )
    artifacts: List[str] = Field(
        default=list(DEFAULT_ARTIFACTS),
        description="Files of the target folder to upload and download. manifest.json must exist at upload time; "
        "others are skipped when missing.",
    )
    state_path: Optional[str] = Field(
        default=None,
        description="Where download_at_load puts the files: absolute, or relative to project_dir. Default 'state', "
        "matching DbtProjectComponent `project: {project_dir: ..., state_path: state}`.",
    )
    download_at_load: bool = Field(
        default=False,
        description="Download the stored artifacts to state_path when definitions load (each run process loads "
        "them, so the run sees the latest production state). A missing store or file is skipped with a warning.",
    )
    storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="fsspec storage_options (endpoint_url, client_kwargs, ...). No secrets: use storage_options_env_vars.",
    )
    storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="storage_options key -> environment variable name, read when used (e.g. {key: AWS_ACCESS_KEY_ID, "
        "secret: AWS_SECRET_ACCESS_KEY}). Merged over storage_options.",
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Additional key-value tags applied to the asset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="dbt Artifacts Store", editable=True)

    def _under_project(self, path: Optional[str], default: str) -> str:
        p = path or default
        return p if os.path.isabs(p) else os.path.join(self.project_dir, p)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        target_dir = self._under_project(self.target_path, "target")
        state_dir = self._under_project(self.state_path, "state")
        if not self.after_asset_keys:
            raise ValueError("DbtArtifactsStoreComponent: after_asset_keys needs at least one asset key.")

        if self.download_at_load:
            try:
                got = download_dbt_artifacts(self.store_url, state_dir, self.artifacts,
                                             _storage_options(self.storage_options, self.storage_options_env_vars))
                dg.get_dagster_logger().info(f"dbt_artifacts_store: downloaded {len(got)} file(s) to {state_dir}")
            except Exception as e:  # noqa: BLE001 -- no production state yet must not break the code location
                dg.get_dagster_logger().warning(f"dbt_artifacts_store: no state downloaded from {self.store_url}: {e}")

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            deps=[dg.AssetKey.from_user_string(k) for k in self.after_asset_keys],
            group_name=self.group_name,
            description=self.description or f"Upload dbt artifacts from {target_dir} to {self.store_url}",
            owners=self.owners,
            tags=self.asset_tags,
            kinds={"dbt"},
        )
        def _dbt_artifacts_upload(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            opts = _storage_options(component.storage_options, component.storage_options_env_vars)
            copied = upload_dbt_artifacts(target_dir, component.store_url, component.artifacts, opts)
            metadata: Dict[str, Any] = {
                "store_url": dg.MetadataValue.text(component.store_url),
                "uploaded": dg.MetadataValue.json(copied),
            }
            try:
                with open(os.path.join(target_dir, "manifest.json"), encoding="utf-8") as f:
                    meta = (json.load(f).get("metadata") or {})
                if meta.get("generated_at"):
                    metadata["manifest_generated_at"] = dg.MetadataValue.text(str(meta["generated_at"]))
                if meta.get("invocation_id"):
                    metadata["dbt_invocation_id"] = dg.MetadataValue.text(str(meta["invocation_id"]))
            except (OSError, ValueError):
                pass
            context.log.info(f"dbt_artifacts_store: uploaded {[c['name'] for c in copied]} to {component.store_url}")
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_dbt_artifacts_upload])
