"""AgentReviewQueueComponent -- the review queue for agentic pipelines.

`agentic_pipeline`'s `approve` op writes a pending record to `<approval_dir>/pending/<key>.json` whenever a human decision is
needed. This asset aggregates those records across one or more approval directories (local, or `s3://` / `gs://` / `abfs://` via
fsspec) into a DataFrame -- "what is waiting for a person, for how long, and what will happen if nobody answers" -- visible in the
Dagster UI, with an asset check that flags overdue reviews.

It is read-only: it never approves or rejects anything. Decisions are made by writing the token file named in each row's
`approve_path` -- copy the pending record's `approve_by_writing.json` (it carries the fingerprint that binds the approval to
what the reviewer was shown).
"""

import json
from datetime import datetime, timezone
from pathlib import Path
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


class _Store:
    """Local directory or any fsspec URI (s3://, gs://, abfs://, memory://). Install the driver you need (s3fs/gcsfs/adlfs)."""

    def __init__(self, root: str):
        self.is_uri = "://" in root
        if self.is_uri:
            self.fs, self.root = _open_bucket(root)
            self.root = self.root.rstrip("/")
        else:
            self.fs, self.root = None, str(Path(root).expanduser().resolve())
        self.display = root.rstrip("/")

    def pending_files(self) -> List[str]:
        d = f"{self.root}/pending"
        if self.is_uri:
            return sorted(self.fs.glob(f"{d}/*.json")) if self.fs.exists(d) else []
        p = Path(d)
        return sorted(str(x) for x in p.glob("*.json")) if p.exists() else []

    def read_text(self, path: str) -> str:
        if self.is_uri:
            with self.fs.open(path, "r", encoding="utf-8") as f:
                return f.read()
        return Path(path).read_text(encoding="utf-8")


def _parse_ts(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        t = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _checkpoint_facts(rec: Dict[str, Any], now: datetime) -> Dict[str, Any]:
    """For a request parked by `approve: {mode: park}`: how old its checkpoint is and how many resume attempts it has used
    (read from the checkpoint file the pending record points at; None when it cannot be read)."""
    out: Dict[str, Any] = {"parked": bool(rec.get("parked")), "checkpoint_age_minutes": None, "resume_count": None, "checkpoint_id": rec.get("checkpoint_id")}
    if not rec.get("parked") or not rec.get("checkpoint_dir") or not rec.get("checkpoint_id"):
        return out
    try:
        store = _Store(rec["checkpoint_dir"])
        p = f"{store.root}/{rec['checkpoint_id']}.json"
        ck = json.loads(store.read_text(p))
    except (OSError, ValueError):
        return out
    created = _parse_ts(ck.get("created_at"))
    out["checkpoint_age_minutes"] = round((now - created).total_seconds() / 60.0, 2) if created else None
    out["resume_count"] = ck.get("resume_count")
    return out


def _collect_pending(approval_dirs: List[str], overdue_after_minutes: float, now: Optional[datetime] = None) -> List[Dict[str, Any]]:
    now = now or datetime.now(timezone.utc)
    rows: List[Dict[str, Any]] = []
    for root in approval_dirs:
        store = _Store(root)
        for path in store.pending_files():
            try:
                rec = json.loads(store.read_text(path))
            except (OSError, json.JSONDecodeError):
                rows.append({"approval_dir": root, "key": Path(path).stem, "step": None, "summary": "(unreadable pending record)",
                             "requested_at": None, "expires_at": None, "age_minutes": None, "overdue": True,
                             "on_timeout": None, "approve_path": None, "state": "unreadable", "reason": None, "outcome": None,
                             "parked": False, "checkpoint_age_minutes": None, "resume_count": None, "checkpoint_id": None})
                continue
            requested = _parse_ts(rec.get("requested_at"))
            expires = _parse_ts(rec.get("expires_at"))
            age = round((now - requested).total_seconds() / 60.0, 2) if requested else None
            overdue = bool((expires and now > expires) or (age is not None and age > overdue_after_minutes))
            rows.append({
                "approval_dir": root, "key": rec.get("key") or Path(path).stem, "step": rec.get("step"),
                "summary": rec.get("summary"), "requested_at": rec.get("requested_at"), "expires_at": rec.get("expires_at"),
                "age_minutes": age, "overdue": overdue, "on_timeout": rec.get("on_timeout"),
                "approve_path": (rec.get("approve_by_writing") or {}).get("path"),
                # new = first request; stale = a token exists but the input changed / has no fingerprint; expired = token older
                # than max_age_hours; consumed = a reuse:once approval was already spent. `reason` is the exact explanation.
                "state": rec.get("state") or "new", "reason": rec.get("reason"), "outcome": rec.get("outcome"),
                # parked = the run ended at the gate (no worker held); a sensor resumes it when the approval is written
                **_checkpoint_facts(rec, now),
            })
    return rows


class AgentReviewQueueComponent(dg.Component, dg.Model, dg.Resolvable):
    """List the reviews waiting on a person (written by `agentic_pipeline`'s `approve` op) as a DataFrame asset, with an
    asset check that flags overdue reviews. Read-only.

    Columns include `state` (new | stale | expired | consumed: why approval is being requested again for a key that already had a
    token) and `reason` (the exact explanation, e.g. 'input changed since approval'); `outcome` is `timeout_default_reject` for a
    request nobody answered in time (it stays queued so it can still be approved as written). `parked` is true for a request whose run
    ENDED at an `approve: {mode: park}` gate (no worker is waiting; a sensor resumes the pipeline once the approval is written);
    `checkpoint_age_minutes` and `resume_count` (resume attempts already used) come from its checkpoint."""

    asset_name: str = Field(default="agent_review_queue", description="Dagster asset name")
    approval_dirs: List[str] = Field(
        description=(
            "Approval directories to scan -- the same `approval_dir:` values your `approve` steps use. Local paths or "
            "fsspec URIs (s3://, gs://, abfs://). Pending records live in `<dir>/pending/*.json`."
        ),
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when approval_dirs is a bucket of that kind. Default: the machine's own sign-in.")
    overdue_after_minutes: float = Field(
        default=60.0,
        description="A pending review older than this is overdue (it is also overdue once its own `expires_at` has passed).",
    )
    overdue_severity: str = Field(default="WARN", description="Asset check severity when reviews are overdue: 'WARN' or 'ERROR'.")
    cron_schedule: Optional[str] = Field(
        default=None,
        description="Optional cron expression; when set, a schedule re-materializes this asset so the queue stays current (e.g. '*/5 * * * *').",
    )
    group_name: Optional[str] = Field(default="agents", description="Asset group")
    description: Optional[str] = Field(default=None, description="Asset description")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners (team:name or emails)")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (default: ['agent', 'review'])")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Tags added to the asset")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Agent Review Queue', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.overdue_severity.upper() not in ("WARN", "ERROR"):
            raise ValueError("overdue_severity must be 'WARN' or 'ERROR'")
        if not self.approval_dirs:
            raise ValueError("approval_dirs needs at least one directory")
        severity = dg.AssetCheckSeverity.ERROR if self.overdue_severity.upper() == "ERROR" else dg.AssetCheckSeverity.WARN
        dirs, overdue_after = list(self.approval_dirs), float(self.overdue_after_minutes)
        asset_key = dg.AssetKey.from_user_string(self.asset_name)
        check_name = "no_overdue_reviews"
        tags = {**(self.asset_tags or {}), **{f"dagster/kind/{k}": "" for k in (self.kinds or ["agent", "review"])}}

        @dg.asset(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            key=asset_key, group_name=self.group_name, description=self.description or "Reviews waiting on a person.",
            owners=self.owners or None, tags=tags,
            check_specs=[dg.AssetCheckSpec(name=check_name, asset=asset_key, description="No pending review is overdue.")],
        )
        def _queue(context: dg.AssetExecutionContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            import pandas as pd
            rows = _collect_pending(dirs, overdue_after)
            df = pd.DataFrame(rows, columns=["approval_dir", "key", "step", "summary", "requested_at", "expires_at",
                                              "age_minutes", "overdue", "on_timeout", "approve_path", "state", "reason", "outcome",
                                              "parked", "checkpoint_age_minutes", "resume_count", "checkpoint_id"])
            overdue = df[df["overdue"]] if len(df) else df
            ages = df["age_minutes"].dropna() if len(df) else df.get("age_minutes", [])
            md: Dict[str, Any] = {
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "pending_count": dg.MetadataValue.int(len(df)),
                "overdue_count": dg.MetadataValue.int(len(overdue)),
                "oldest_age_minutes": dg.MetadataValue.float(float(max(ages)) if len(ages) else 0.0),
                "parked_count": dg.MetadataValue.int(int(df["parked"].sum()) if len(df) else 0),
                "re_requested_count": dg.MetadataValue.int(int(df["state"].isin(["stale", "expired", "consumed"]).sum()) if len(df) else 0),
            }
            if len(df):
                md["queue"] = dg.MetadataValue.md(df[["key", "step", "state", "parked", "resume_count", "reason", "age_minutes", "overdue", "summary"]].head(50).to_markdown(index=False))
            yield dg.Output(df, metadata=md)
            yield dg.AssetCheckResult(
                check_name=check_name, passed=len(overdue) == 0, severity=severity,
                metadata={"overdue_keys": dg.MetadataValue.json(overdue["key"].tolist() if len(overdue) else []),
                          "overdue_after_minutes": overdue_after},
                description=f"{len(overdue)} of {len(df)} pending review(s) overdue" if len(df) else "queue is empty",
            )

        schedules = []
        if self.cron_schedule:
            schedules.append(dg.ScheduleDefinition(
                name=f"{self.asset_name}_refresh", cron_schedule=self.cron_schedule,
                target=dg.AssetSelection.assets(asset_key) | dg.AssetSelection.checks_for_assets(asset_key),
            ))
        return dg.Definitions(assets=[_queue], schedules=schedules)
