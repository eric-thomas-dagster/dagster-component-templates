"""DbtDocsSiteComponent.

Build a dbt project's docs site and publish it to object storage: the hosted dbt Cloud docs, as an asset.
Each materialization runs

    dbt docs generate --project-dir <project_dir> [--profiles-dir ...] [--profile ...] [--target ...]
                      [--target-path ...] [--static] <extra_args>

in a subprocess (dbt-core and the adapter must be installed where the step runs), then copies
`index.html`, `manifest.json` and `catalog.json` from the target folder to `site_url` (any fsspec URL: an
S3 / GCS / ADLS static-website bucket, or a local folder a web server serves). With `static: true`, dbt's
single-file `static_index.html` is uploaded as `index.html` instead. The docs URL is recorded as metadata
(`docs_url`), ready for `enriched_dbt_project.dbt_docs_url`.
"""
import os
import shlex
import subprocess
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field

SITE_FILES = ("index.html", "manifest.json", "catalog.json")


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


_CONTENT_TYPES = {".html": "text/html", ".json": "application/json"}


def publish_dbt_docs(target_dir: str, site_url: str, static: bool = False,
                     storage_options: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """Copy the docs files from `target_dir` to `site_url` (overwriting): index.html, manifest.json and
    catalog.json, or with static=True static_index.html (as index.html) alone. A missing file raises
    FileNotFoundError before anything is uploaded. Returns [{name, url, bytes}]."""
    import fsspec

    plan = [("static_index.html", "index.html")] if static else [(n, n) for n in SITE_FILES]
    missing = [src for src, _ in plan if not os.path.isfile(os.path.join(target_dir, src))]
    if missing:
        raise FileNotFoundError(f"dbt docs files {missing} not found in {target_dir}")
    fs, root = fsspec.core.url_to_fs(site_url, **(storage_options or {}))
    try:
        fs.makedirs(root, exist_ok=True)
    except Exception:  # noqa: BLE001 -- object stores have no real folders
        pass
    published = []
    for src, dest in plan:
        local = os.path.join(target_dir, src)
        kwargs = {}
        if site_url.startswith(("s3://", "s3a://")):  # served by an S3 website endpoint: set the type
            kwargs["ContentType"] = _CONTENT_TYPES.get(os.path.splitext(dest)[1], "application/octet-stream")
        with open(local, "rb") as fsrc, fs.open(_join(root, dest), "wb", **kwargs) as fdst:
            fdst.write(fsrc.read())
        published.append({"name": dest, "url": _join(site_url, dest), "bytes": os.path.getsize(local)})
    return published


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


class DbtDocsSiteComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run `dbt docs generate` and publish index.html, manifest.json and catalog.json to object storage."""

    publish_dbt_docs = staticmethod(publish_dbt_docs)

    asset_name: str = Field(description="Dagster asset key.")
    project_dir: str = Field(description="The dbt project folder (where dbt_project.yml is).")
    site_url: str = Field(
        description="fsspec folder URL the docs are published to, e.g. 's3://acme-dbt-docs/prod' (a static-website "
        "bucket), 'gs://...', 'abfs://$web/dbt' or a local folder. Files are written as <site_url>/<name>.",
    )
    public_url: Optional[str] = Field(
        default=None,
        description="The address people open (e.g. 'https://dbt-docs.acme.com'); recorded as docs_url. Default: "
        "<site_url>/index.html.",
    )
    profiles_dir: Optional[str] = Field(default=None, description="Folder holding profiles.yml (dbt's default: the project folder, then ~/.dbt).")
    profile: Optional[str] = Field(default=None, description="--profile: the profiles.yml profile to use instead of the one dbt_project.yml names.")
    target: Optional[str] = Field(default=None, description="dbt target (profiles.yml output) to use, e.g. 'prod'.")
    target_path: Optional[str] = Field(default=None, description="--target-path: where dbt writes the docs files (default 'target' inside project_dir).")
    static: bool = Field(
        default=False,
        description="Pass --static and publish dbt's single-file static_index.html as index.html (no separate JSON "
        "files to fetch; opens from any host). Default False: index.html + manifest.json + catalog.json.",
    )
    extra_args: Optional[List[str]] = Field(default=None, description="Extra `dbt docs generate` arguments, e.g. ['--no-compile'].")
    dbt_executable: str = Field(default="dbt", description="The dbt executable (a name on PATH or a path).")
    env: Optional[Dict[str, str]] = Field(
        default=None,
        description="Extra environment variables for dbt (e.g. the DBT_ENV_SECRET_* names profiles.yml reads). Use "
        "Dagster env templating for secret values.",
    )
    timeout_seconds: Optional[float] = Field(default=None, description="Kill dbt and fail the asset after this many seconds.")
    storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="fsspec storage_options (endpoint_url, client_kwargs, ...). No secrets: use storage_options_env_vars.",
    )
    storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="storage_options key -> environment variable name, read at run time. Merged over storage_options.",
    )
    deps: Optional[List[str]] = Field(default=None, description="Upstream assets to build the docs after (e.g. the dbt models, so catalog.json sees the new tables).")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Additional key-value tags applied to the asset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'deps'), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="dbt Docs Site", editable=True)

    def dbt_args(self) -> List[str]:
        """The command line: dbt docs generate --project-dir ... (secret-free: env values are not in it)."""
        args = [self.dbt_executable, "docs", "generate", "--project-dir", self.project_dir]
        if self.profiles_dir:
            args += ["--profiles-dir", self.profiles_dir]
        if self.profile:
            args += ["--profile", self.profile]
        if self.target:
            args += ["--target", self.target]
        if self.target_path:
            args += ["--target-path", self.target_path]
        if self.static:
            args.append("--static")
        args += [str(a) for a in (self.extra_args or [])]
        return args

    def _target_dir(self) -> str:
        p = self.target_path or "target"
        return p if os.path.isabs(p) else os.path.join(self.project_dir, p)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            group_name=self.group_name,
            description=self.description or f"dbt docs generate for {self.project_dir}, published to {self.site_url}",
            owners=self.owners,
            tags=self.asset_tags,
            kinds={"dbt"},
        )
        def _dbt_docs_site(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            args = component.dbt_args()
            shown = " ".join(shlex.quote(a) for a in args)
            context.log.info(f"dbt_docs_site: {shown}")
            env = {**os.environ, **(component.env or {})}
            try:
                proc = subprocess.run(args, cwd=component.project_dir, env=env, capture_output=True, text=True,
                                      timeout=component.timeout_seconds, encoding="utf-8", errors="replace")
            except FileNotFoundError as e:
                raise dg.Failure(f"dbt_docs_site: {component.dbt_executable!r} not found: install dbt-core and your "
                                 "adapter where this step runs (pip install dbt-core dbt-<adapter>).") from e
            except subprocess.TimeoutExpired as e:
                raise dg.Failure(f"dbt_docs_site: dbt docs generate exceeded timeout_seconds={component.timeout_seconds}.") from e
            tail = "\n".join((proc.stdout or "").splitlines()[-40:] + (proc.stderr or "").splitlines()[-20:])
            if proc.returncode != 0:
                raise dg.Failure(f"dbt_docs_site: dbt docs generate exited with code {proc.returncode}",
                                 metadata={"dbt_command": dg.MetadataValue.text(shown),
                                           "dbt_log_tail": dg.MetadataValue.text(tail)})
            opts = _storage_options(component.storage_options, component.storage_options_env_vars)
            published = publish_dbt_docs(component._target_dir(), component.site_url, component.static, opts)
            docs_url = component.public_url or _join(component.site_url, "index.html")
            return dg.MaterializeResult(metadata={
                "docs_url": dg.MetadataValue.url(docs_url),
                "published": dg.MetadataValue.json(published),
                "dbt_command": dg.MetadataValue.text(shown),
                "dbt_log_tail": dg.MetadataValue.text(tail),
            })

        return dg.Definitions(assets=[_dbt_docs_site])
