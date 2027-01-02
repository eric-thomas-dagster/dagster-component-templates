"""ApprovalAuditAssetComponent.

Materializes the full who/when/why history of an approval workflow as a
first-class Dagster DataFrame asset. Reads every JSON approval token in
the shared `approval_dir` (written by HumanApprovalGate, SlackApprovalGate,
TeamsApprovalGate — or any external system dropping tokens in that dir)
and emits one row per token with columns:

    partition_key       str    (or default_approval_key when unpartitioned)
    approved            bool
    approver            str    (email / Slack user id / Teams user id)
    reason              str    (approver-supplied rationale)
    feedback            str    (optional — rejection feedback for re-run loops)
    decided_at          str    ISO timestamp — file mtime if not in token
    token_file          str    absolute path
    upstream_asset      str    (optional — from `upstream_asset` field if present)
    source              str    inferred: slack | teams | filesystem | external

Governance-grade audit surface: point Insights at it, join to run history,
export to your GRC system on a schedule, or wire an asset check that fails
if any approval is older than N days without a downstream materialization.

Complements the approval-gate components — read-only, additive, no
coupling. Runs on a schedule (default daily) or on-demand.
"""
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


# BEGIN bucket login (inlined per component; keep copies identical, see tests/test_bucket_connections.py)
import contextvars  # noqa: E402

_BUCKET_LOGIN = contextvars.ContextVar("bucket_login", default=None)


def _bucket_login(connection) -> dict:
    """How to open the buckets of a connection: {"protocols": the URLs it is for, "options": what fsspec's driver takes}."""
    import json
    import os

    def get(name):
        """A setting of the connection, or the variable its `<name>_env_var` names."""
        value = getattr(connection, name, None)
        variable = None if value else getattr(connection, f"{name}_env_var", None)
        if variable:
            value = os.environ.get(variable)
            if not value:
                raise ValueError(f"The bucket connection reads {name} from {variable!r}, which is not set.")
        return value or None

    def filled(**options):
        return {k: v for k, v in options.items() if v not in (None, "", {})}

    has = lambda *names: any(hasattr(connection, n) for n in names)  # noqa: E731
    if has("storage_options"):  # a connection of one's own
        own = connection.storage_options
        return {"protocols": None, "options": dict((own() if callable(own) else own) or {})}
    # The address of a store goes into client_kwargs: s3fs before 2023.9 takes it nowhere else.
    if has("access_key") and has("endpoint"):  # MinIO
        address = connection.endpoint if "://" in connection.endpoint else f"{'https' if connection.secure else 'http'}://{connection.endpoint}"
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("access_key"), secret=get("secret_key"), client_kwargs={"endpoint_url": address}, config_kwargs={"s3": {"addressing_style": "path"}})}
    if has("aws_access_key_id", "aws_access_key_id_env_var"):
        style = getattr(connection, "addressing_style", None)
        client = filled(endpoint_url=get("endpoint_url"), region_name=get("region_name"), verify=getattr(connection, "verify", None))
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("aws_access_key_id"), secret=get("aws_secret_access_key"), token=get("aws_session_token"), profile=get("profile_name"),
            client_kwargs=client, anon=getattr(connection, "use_unsigned_session", None) or None,
            use_ssl=False if getattr(connection, "use_ssl", True) is False else None,
            config_kwargs={"s3": {"addressing_style": style}} if style and style != "auto" else None)}
    if has("storage_account_name", "storage_account"):  # Azure: the first way that is filled in, as the connection itself does
        account = get("storage_account_name") or getattr(connection, "storage_account", None)
        if get("connection_string"):
            options = {"connection_string": get("connection_string")}
        elif get("account_key"):
            options = {"account_name": account, "account_key": get("account_key")}
        elif get("sas_token"):
            options = {"account_name": account, "sas_token": get("sas_token")}
        elif get("tenant_id") and get("client_id") and get("client_secret"):
            options = {"account_name": account, "tenant_id": get("tenant_id"), "client_id": get("client_id"), "client_secret": get("client_secret")}
        else:
            options = {"account_name": account, "anon": False}  # this machine's own sign-in
        return {"protocols": ("abfs", "abfss", "az", "adl"), "options": options}
    if has("gcp_credentials", "credentials_env_var", "project"):  # a key's JSON, or the path of its file
        key = getattr(connection, "gcp_credentials", None) or get("credentials")
        return {"protocols": ("gs", "gcs"), "options": filled(
            project=get("project"), token=json.loads(key) if key and key.lstrip().startswith("{") else key)}
    raise TypeError(f"bucket_resource_key: {type(connection).__name__} is not a connection to a bucket. Choose one for S3, MinIO, Google Cloud "
                    "Storage or Azure, or give yours a storage_options() that returns what fsspec's driver takes.")


def _sign_in_to_buckets(context, resource_key) -> None:
    """Whatever opens a bucket starts with this, so it never keeps the sign-in of another component."""
    login = None
    if resource_key:
        # An op gets the client of some connections (dagster-aws, dagster-gcp) in their place: the connection itself is kept beside it.
        kept = getattr(context.resources, "original_resource_dict", None) or {}
        login = _bucket_login(kept.get(resource_key) or getattr(context.resources, resource_key))
    _BUCKET_LOGIN.set(login)


def _bucket_options(url: str) -> dict:
    login = _BUCKET_LOGIN.get()
    return login["options"] if login and (login["protocols"] is None or url.split("://", 1)[0] in login["protocols"]) else {}


def _open_bucket(url: str):
    """fsspec's (filesystem, path) of a bucket URL. Drivers remember listings, and other machines write here too."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(url, **_bucket_options(url))
    fs.invalidate_cache()
    return fs, path
# END bucket login


# ── Inline fs helper: local + cloud (s3://, gs://, abfs://) via fsspec ──
# Kept inline per DCC's self-contained convention — no cross-component imports.
class _ApprovalFS:
    """Uniform read/write/list over `approval_dir`. Plain paths use
    pathlib (no fsspec dependency); URIs (`s3://`, `gs://`, `abfs://`)
    route through fsspec + the appropriate driver (`s3fs` / `gcsfs` /
    `adlfs` — install what you need)."""
    def __init__(self, root: str):
        if "://" in root:
            fs, rt = _open_bucket(root)
            self.fs, self.root, self.is_uri = fs, rt.rstrip("/"), True
        else:
            self.fs, self.root, self.is_uri = None, str(Path(root).expanduser().resolve()), False
    def path(self, *parts: str) -> str:
        pieces = [self.root, *[p.strip("/") for p in parts if p]]
        return "/".join(pieces) if self.is_uri else str(Path(*pieces))
    def exists(self, p: str) -> bool:
        if self.is_uri:
            self.fs.invalidate_cache()
        return bool(self.fs.exists(p)) if self.is_uri else Path(p).exists()
    def read_text(self, p: str) -> str:
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f:
                return f.read()
        return Path(p).read_text(encoding="utf-8")
    def glob(self, pattern: str) -> List[str]:
        if self.is_uri:
            proto = self.fs.protocol if isinstance(self.fs.protocol, str) else self.fs.protocol[0]
            return [f"{proto}://{m}" for m in self.fs.glob(self.path(pattern))]
        return [str(p) for p in Path(self.root).glob(pattern)]
    def rglob(self, pattern: str) -> List[str]:
        if self.is_uri:
            import fnmatch
            proto = self.fs.protocol if isinstance(self.fs.protocol, str) else self.fs.protocol[0]
            return [f"{proto}://{m}" for m in self.fs.find(self.root)
                    if fnmatch.fnmatch(m.split("/")[-1], pattern)]
        return [str(p) for p in Path(self.root).rglob(pattern)]
    def mtime_iso(self, path: str) -> Optional[str]:
        try:
            if self.is_uri:
                info = self.fs.info(path)
                mt = info.get("LastModified") or info.get("mtime")
                if hasattr(mt, "isoformat"):
                    return mt.isoformat()
                if isinstance(mt, (int, float)):
                    return datetime.fromtimestamp(mt, tz=timezone.utc).isoformat()
                return None
            return datetime.fromtimestamp(Path(path).stat().st_mtime, tz=timezone.utc).isoformat()
        except Exception:  # noqa: BLE001
            return None
    def stem(self, path: str) -> str:
        base = path.rstrip("/").split("/")[-1]
        return base.rsplit(".", 1)[0] if "." in base else base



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


class ApprovalAuditAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Materialize approval-token history from `approval_dir` as a Dagster DataFrame asset.

    Reads every `*.json` in the directory (recursively if `recursive: true`),
    parses each as an approval token, emits one row per token. Independent
    of which component WROTE the token — audits Human / Slack / Teams /
    external-webhook tokens uniformly.
    """

    asset_name: str = Field(
        description="Dagster asset name for the audit DataFrame (e.g. `approval_audit`).",
    )
    approval_dir: str = Field(
        description=(
            "Directory of JSON approval tokens (same dir the approval-gate "
            "components write into). Absolute path recommended."
        ),
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when approval_dir is a bucket of that kind. Default: the machine's own sign-in.")
    recursive: bool = Field(
        default=False,
        description="If true, walk subdirectories under `approval_dir`.",
    )
    token_glob: str = Field(
        default="*.json",
        description="Glob pattern for token files. Default `*.json`.",
    )

    # Catalog / governance
    group_name: Optional[str] = Field(
        default="governance",
        description="Asset group. Default: 'governance'.",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Default: ['audit', 'approval', 'governance'].",
    )
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    description: Optional[str] = Field(default=None)

    # Optional freshness policy
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Freshness policy: warn if audit is older than N minutes.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron for the freshness policy (paired with max_lag_minutes).",
    )

    # Optional schedule
    schedule_cron: Optional[str] = Field(
        default=None,
        description=(
            "Cron expression for auto-materialization (e.g. '0 * * * *' hourly). "
            "Omit for on-demand materialization only."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners'), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Approval Audit Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_name = self.asset_name
        approval_dir = self.approval_dir
        recursive = self.recursive
        token_glob = self.token_glob

        kinds = self.kinds or ["audit", "approval", "governance"]
        tag_map = dict(self.tags or {})
        for k in kinds:
            tag_map[f"dagster/kind/{k}"] = ""

        freshness = None
        if self.freshness_max_lag_minutes is not None:
            from datetime import timedelta
            if self.freshness_cron:
                freshness = dg.FreshnessPolicy.cron(
                    deadline_cron=self.freshness_cron,
                    lower_bound_delta=timedelta(minutes=self.freshness_max_lag_minutes),
                )
            else:
                freshness = dg.FreshnessPolicy.time_window(
                    fail_window=timedelta(minutes=self.freshness_max_lag_minutes),
                )

        @dg.asset(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or f"Approval audit — every token in {approval_dir}",
            group_name=self.group_name,
            tags=tag_map,
            owners=self.owners or [],
            freshness_policy=freshness,
        )
        def _audit(context: dg.AssetExecutionContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            import pandas as pd
            fs = _ApprovalFS(approval_dir)
            root_display = fs.root
            # Only local paths have `exists()` on the root — cloud stores are
            # prefix-based; skipping the check on cloud is safe (an empty
            # bucket returns [] from glob).
            if not fs.is_uri and not Path(fs.root).exists():
                context.log.warning(f"approval_dir does not exist yet: {root_display}")
                return dg.MaterializeResult(
                    metadata={
                        "n_tokens": 0,
                        "approval_dir": root_display,
                        "status": "no_dir_yet",
                    },
                )

            paths = fs.rglob(token_glob) if recursive else fs.glob(token_glob)
            rows: List[Dict[str, Any]] = []
            for p in paths:
                try:
                    token = json.loads(fs.read_text(p))
                except (json.JSONDecodeError, OSError, IsADirectoryError) as e:
                    context.log.warning(f"skip malformed token {p}: {e}")
                    continue
                partition_key = fs.stem(p)
                decided_at = token.get("decided_at") or fs.mtime_iso(p) or _now_iso()
                source = token.get("source") or _infer_source(token)
                rows.append({
                    "partition_key": partition_key,
                    "approved": bool(token.get("approved", False)),
                    "approver": str(token.get("approver") or ""),
                    "reason": str(token.get("reason") or ""),
                    "feedback": str(token.get("feedback") or ""),
                    "decided_at": decided_at,
                    "token_file": p,
                    "upstream_asset": str(token.get("upstream_asset") or ""),
                    "source": source,
                })
            df = pd.DataFrame(rows, columns=[
                "partition_key", "approved", "approver", "reason",
                "feedback", "decided_at", "token_file", "upstream_asset", "source",
            ])
            df = df.sort_values("decided_at", ascending=False).reset_index(drop=True)

            n_approved = int(df["approved"].sum()) if not df.empty else 0
            n_rejected = int((~df["approved"]).sum()) if not df.empty else 0
            n_with_feedback = int((df["feedback"].str.len() > 0).sum()) if not df.empty else 0
            preview = df.head(20).to_markdown(index=False) if not df.empty else "_(no tokens yet)_"

            context.log.info(
                f"audited {len(df)} token(s): {n_approved} approved, {n_rejected} rejected, "
                f"{n_with_feedback} with feedback"
            )

            return dg.MaterializeResult(
                value=df,
                metadata={
                    "n_tokens": len(df),
                    "n_approved": n_approved,
                    "n_rejected": n_rejected,
                    "n_with_feedback": n_with_feedback,
                    "approval_dir": root_display,
                    "recursive": recursive,
                    "polled_at": time.time(),
                    "preview_first_20": dg.MetadataValue.md(preview),
                },
            )

        defs_kwargs: Dict[str, Any] = {"assets": [_audit]}

        if self.schedule_cron:
            job = dg.define_asset_job(
                name=f"{asset_name}_job",
                selection=dg.AssetSelection.assets(dg.AssetKey.from_user_string(asset_name)),
            )
            schedule = dg.ScheduleDefinition(
                name=f"{asset_name}_schedule",
                cron_schedule=self.schedule_cron,
                job=job,
                default_status=dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["jobs"] = [job]
            defs_kwargs["schedules"] = [schedule]

        return dg.Definitions(**defs_kwargs)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _infer_source(token: Dict[str, Any]) -> str:
    """Heuristic: infer which component wrote the token from its fields.
    Preserves exact provenance when the writer sets `source:` explicitly."""
    approver = str(token.get("approver") or "")
    if approver.startswith("U") and len(approver) >= 9 and approver[1:].replace("-", "").isalnum():
        return "slack"
    if "@" in approver and "graph.microsoft.com" in str(token.get("via", "")):
        return "teams"
    if "@" in approver:
        return "filesystem"  # email-shaped, most likely a direct file drop
    return "external"
