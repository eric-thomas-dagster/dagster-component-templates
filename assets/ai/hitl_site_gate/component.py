"""HitlSiteGateComponent: answer human-in-the-loop requests on a web site.

The registry's HITL channels (Slack, Teams, dropping a file) all end the same way: a decision lands as a JSON token in
`approval_dir` that the waiting gate or pipeline reads. This component adds a review site as one more channel and ends
the same way, so a pipeline does not care which channel answered.

    pipeline ──> request row in Postgres ──> the site (static_site site_type: hitl) ──> reviewers approve / reject /
                 (hitl_requests)               signed in with vercel_signin              answer / edit; votes go in
                                                                                         hitl_events (the audit trail)
    gate / agentic_pipeline <── token in approval_dir <── this component's watcher sensor reads the decision

Why a database in the middle: the site runs as Vercel functions, which can't reach `approval_dir` (a local folder or a
bucket on the Dagster side), and Dagster+ Serverless can't take a webhook. Like the Slack and Teams watchers, which
poll their own channel, this watcher polls the site's store and writes the token itself.

Two `target` modes, the same as slack_approval_gate:

- `human_approval_gate` (default): emits `{asset_name}_posted`, which reads the upstream asset and files a request
  (question, the upstream content as context, choices, deadline, who may answer), and `{asset_name}_watcher`, which
  writes `{approval_dir}/{key}.json` once the site has a decision (the token HumanApprovalGateComponent reads).
  `rerun_asset_key` makes the watcher also re-run the gate for that partition, so the graph moves on by itself.
- `agentic_pipeline`: emits only the watcher. It files every `{approval_dir}/pending/*.json` record that
  agentic_pipeline (approve op) and durable_openai_agent write, and answers it the way their own `approve_pending()`
  does: the token carries the record's fingerprint, so a decision binds to exactly what the reviewer was shown.

Whatever answers first wins: when a token appears from another channel (Slack, Teams, a file), the watcher marks the
request "resolved elsewhere" on the site and records who decided.
"""

import json
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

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
# Kept inline per DCC's self-contained convention (same helper as slack_approval_gate / teams_approval_gate).
class _ApprovalFS:
    """Uniform read/write over `approval_dir`. Plain paths use pathlib (no fsspec dep); URIs (`s3://`, `gs://`,
    `abfs://`) route through fsspec + the appropriate driver (`s3fs` / `gcsfs` / `adlfs`)."""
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
    def read_json(self, p: str) -> Any:
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f: return json.loads(f.read())
        return json.loads(Path(p).read_text(encoding="utf-8"))
    def write_json(self, p: str, obj: Any) -> None:
        body = json.dumps(obj, indent=2, default=str)
        if self.is_uri:
            try: self.fs.makedirs("/".join(p.split("/")[:-1]), exist_ok=True)
            except Exception: pass
            with self.fs.open(p, "w", encoding="utf-8") as f: f.write(body)
        else:
            Path(p).parent.mkdir(parents=True, exist_ok=True)
            Path(p).write_text(body, encoding="utf-8")
    def glob(self, pattern: str) -> List[str]:
        if self.is_uri:
            proto = self.fs.protocol if isinstance(self.fs.protocol, str) else self.fs.protocol[0]
            return [f"{proto}://{m}" for m in self.fs.glob(self.path(pattern))]
        return [str(p) for p in Path(self.root).glob(pattern)]


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _safe_partition_key(raw: str) -> str:
    """Same sanitization as HumanApprovalGateComponent."""
    return raw.replace("/", "_").replace("\\", "_")


# BEGIN agentic-pipeline approval contract (inlined per this repo's self-contained-component convention rather than
# importing agentic_pipeline's component.py -- that file is not on the import path outside a built/installed wheel
# (`assets/` is nested under `dagster_community_components/` only by hatchling's force-include at build time, so
# `from dagster_community_components.assets...` fails against this repo's own source checkout, which is exactly how
# this repo's own tests run), and it would also pull agentic_pipeline's heavy deps (litellm, sqlalchemy, jsonschema)
# into a component that doesn't need them. Mirrors agentic_pipeline's own `approve_pending()` byte-for-byte -- same
# pending-record read + token-write shape -- checked against the real source in tests/test_drift.py.)
def _approve_pending_record(approval_dir: str, key: str, *, approved: bool, approver: str, reason: str) -> Dict[str, Any]:
    """Approve (or reject) the pending record AS WRITTEN by agentic_pipeline's `approve` op (mode: park): copies its
    `fingerprint` into the token, so the decision is bound to exactly what the reviewer was shown. Raises
    FileNotFoundError when nothing is pending for the key (e.g. it was already resolved by something else)."""
    fs = _ApprovalFS(approval_dir)
    pending_path = fs.path("pending", f"{key}.json")
    if not fs.exists(pending_path):
        raise FileNotFoundError(f"no pending approval for key {key!r} at {pending_path}")
    pend = fs.read_json(pending_path)
    tok = {
        **(pend.get("approve_by_writing") or {}).get("json", {}),
        "approved": bool(approved), "approver": approver, "reason": reason,
        "fingerprint": pend["fingerprint"], "approved_at": _now_iso(),
    }
    fs.write_json(fs.path(f"{key}.json"), tok)
    return tok
# END agentic-pipeline approval contract


# ── The store the site shares (static_site site_type: hitl reads and writes the same two tables) ──
_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
REQUEST_COLUMNS = (
    "id", "source", "approval_key", "kind", "title", "question", "context", "context_format", "choices", "answer_mode",
    "allow_edit", "required_approvers", "approvers", "fingerprint", "deadline", "on_timeout", "partition_key", "run_id",
    "run_url", "status", "decided_by", "decided_at", "reason", "answer", "edited_output", "applied_at", "created_at",
    "updated_at",
)
OPEN = "pending"
DECIDED = ("approved", "rejected")


def _check_table(name: str) -> str:
    if not _TABLE_RE.match(name or ""):
        raise ValueError(f"table name {name!r} must be `table` or `schema.table` (letters, digits, underscores)")
    return name


def _engine(url: str):
    """SQLAlchemy engine for the store. A Neon/Vercel `postgres://` URL is accepted as is."""
    from sqlalchemy import create_engine
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if url.startswith("postgresql://"):          # no driver named: psycopg2 if installed, else psycopg (v3)
        try:
            import psycopg2  # noqa: F401
        except ImportError:
            try:
                import psycopg  # noqa: F401
                url = "postgresql+psycopg://" + url[len("postgresql://"):]
            except ImportError:
                pass
    return create_engine(url, pool_pre_ping=True)


def ensure_tables(engine, requests_table: str, events_table: str) -> None:
    """Creates the two tables if missing. Plain TEXT / INTEGER columns and ISO-8601 timestamps, so the same SQL runs on
    Postgres (the site's store) and SQLite (tests, local dev). The site's api/hitl.js creates the same shape."""
    from sqlalchemy import text
    cols = ", ".join(f"{c} {'INTEGER' if c in ('allow_edit', 'required_approvers') else 'TEXT'}"
                     + (" PRIMARY KEY" if c == "id" else "") for c in REQUEST_COLUMNS)
    with engine.begin() as c:
        c.execute(text(f"CREATE TABLE IF NOT EXISTS {_check_table(requests_table)} ({cols})"))
        c.execute(text(f"CREATE TABLE IF NOT EXISTS {_check_table(events_table)} (id TEXT PRIMARY KEY, request_id TEXT NOT NULL, "
                       "at TEXT NOT NULL, actor TEXT, action TEXT NOT NULL, reason TEXT, answer TEXT, edited_output TEXT, channel TEXT)"))


def record_event(conn, events_table: str, request_id: str, actor: str, action: str, *, reason: str = "",
                 answer: Optional[str] = None, edited_output: Optional[str] = None, channel: str = "dagster") -> None:
    from sqlalchemy import text
    conn.execute(text(f"INSERT INTO {events_table} (id, request_id, at, actor, action, reason, answer, edited_output, channel) "
                      "VALUES (:id, :rid, :at, :actor, :action, :reason, :answer, :edited, :channel)"),
                 {"id": uuid.uuid4().hex, "rid": request_id, "at": _now_iso(), "actor": actor, "action": action,
                  "reason": reason or "", "answer": answer, "edited": edited_output, "channel": channel})


def get_request(conn, requests_table: str, request_id: str) -> Optional[Dict[str, Any]]:
    from sqlalchemy import text
    row = conn.execute(text(f"SELECT * FROM {requests_table} WHERE id = :id"), {"id": request_id}).mappings().first()
    return dict(row) if row else None


def file_request(engine, requests_table: str, events_table: str, req: Dict[str, Any]) -> str:
    """Files (or refreshes) a request. Returns created / updated / reopened / unchanged.

    - new id -> created (status pending).
    - still pending -> its content is refreshed (a re-materialized upstream shows the latest version).
    - decided and its token already applied, but the caller says it is waiting again (token deleted, or a pending
      record with a new fingerprint) -> reopened: back to pending, votes from before stay in the audit trail.
    - decided and not yet applied -> unchanged: the watcher writes that decision next.
    """
    from sqlalchemy import text
    now = _now_iso()
    with engine.begin() as c:
        cur = get_request(c, requests_table, req["id"])
        if cur is None:
            row = {k: None for k in REQUEST_COLUMNS}
            row.update(req, status=OPEN, created_at=now, updated_at=now)
            names = ", ".join(REQUEST_COLUMNS)
            c.execute(text(f"INSERT INTO {requests_table} ({names}) VALUES ({', '.join(':' + k for k in REQUEST_COLUMNS)})"), row)
            record_event(c, events_table, req["id"], "dagster", "requested", reason=req.get("title") or "")
            return "created"
        content = {k: v for k, v in req.items() if k not in ("id", "created_at")}
        if cur["status"] == OPEN:
            if all(cur.get(k) == v for k, v in content.items()):
                return "unchanged"
            sets = ", ".join(f"{k} = :{k}" for k in content)
            c.execute(text(f"UPDATE {requests_table} SET {sets}, updated_at = :now WHERE id = :id"), {**content, "now": now, "id": req["id"]})
            return "updated"
        if cur["status"] in DECIDED and not cur.get("applied_at"):
            return "unchanged"
        reset = {**content, "status": OPEN, "decided_by": None, "decided_at": None, "reason": None, "answer": None,
                 "edited_output": None, "applied_at": None}
        sets = ", ".join(f"{k} = :{k}" for k in reset)
        c.execute(text(f"UPDATE {requests_table} SET {sets}, updated_at = :now WHERE id = :id"), {**reset, "now": now, "id": req["id"]})
        record_event(c, events_table, req["id"], "dagster", "reopened", reason=f"was {cur['status']}")
        return "reopened"


def _set_status(c, requests_table: str, request_id: str, **fields) -> None:
    from sqlalchemy import text
    fields["updated_at"] = _now_iso()
    sets = ", ".join(f"{k} = :{k}" for k in fields)
    c.execute(text(f"UPDATE {requests_table} SET {sets} WHERE id = :id"), {**fields, "id": request_id})


def _votes(c, events_table: str, request_id: str) -> List[Dict[str, Any]]:
    from sqlalchemy import text
    rows = c.execute(text(f"SELECT actor, action, at, reason FROM {events_table} WHERE request_id = :id AND action IN ('approve', 'reject') "
                          "ORDER BY at"), {"id": request_id}).mappings().all()
    return [dict(r) for r in rows]


def _extract_upstream_text(upstream: Any, limit: int) -> tuple:
    """(text, format) of what the reviewer is shown: a string as is, a dict/list as JSON, a DataFrame as its first rows."""
    if isinstance(upstream, str):
        return upstream[:limit], "markdown"
    if isinstance(upstream, (dict, list)):
        return json.dumps(upstream, indent=2, default=str)[:limit], "json"
    try:
        import pandas as pd
        if isinstance(upstream, pd.DataFrame):
            return upstream.head(50).to_json(orient="records", indent=2, date_format="iso", default_handler=str)[:limit], "json"
    except ImportError:
        pass
    return str(upstream)[:limit], "text"


def _choices(raw: Optional[List[str]]) -> List[Dict[str, str]]:
    out = []
    for o in raw or []:
        v, _, lab = str(o).partition("|")
        out.append({"value": v.strip(), "label": (lab or v).strip()})
    return out


# ── Partition helper (matches HumanApprovalGateComponent shape, so the posted asset and the gate share partitions) ──
def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily": return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly": return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly": return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date).")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values or not partition_start:
            raise ValueError("partition_type='multi' requires partition_values + partition_start.")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization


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


class HitlSiteGateComponent(dg.Component, dg.Model, dg.Resolvable):
    """Human-in-the-loop requests answered on a review site (static_site site_type: hitl), written back as the same
    approval token the Slack, Teams and file channels write."""

    asset_name: str = Field(description="Base name. Emits `{asset_name}_posted` + `{asset_name}_watcher` (target: human_approval_gate), "
                                        "or only `{asset_name}_watcher` (target: agentic_pipeline).")
    target: Literal["human_approval_gate", "agentic_pipeline"] = Field(
        default="human_approval_gate",
        description="'human_approval_gate': post the upstream asset as a request; on a decision write the token "
                    "HumanApprovalGateComponent reads. 'agentic_pipeline': file each `<approval_dir>/pending/*.json` record that "
                    "agentic_pipeline / durable_openai_agent write, and answer it the way their approve_pending() does.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(default=None, description="target human_approval_gate: the asset reviewers look at "
                                                                        "(the same one the gate passes through).")
    approval_dir: str = Field(description="Where tokens go: the same approval_dir as the gate or pipeline (local path, s3://, gs://, abfs://).")
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when approval_dir is a bucket of that kind. Default: the machine's own sign-in.")
    db_url_env_var: str = Field(default="HITL_DATABASE_URL", description="Env var with the Postgres URL the site also uses "
                                                                         "(the site gets it through static_site_publish vercel_env).",
                                json_schema_extra={"ui:widget": "env_var"})
    requests_table: str = Field(default="hitl_requests", description="Table of requests (created on first use). Same name on the site.")
    events_table: str = Field(default="hitl_events", description="Table of votes and status changes: the audit trail. Same name on the site.")
    title: Optional[str] = Field(default=None, description="Request title on the site. `{partition_key}` and `{asset}` are filled in. "
                                                           "Default: 'Approve {asset} ({partition_key})'.")
    question: Optional[str] = Field(default=None, description="What the reviewer is asked (markdown). `{partition_key}` and `{asset}` are filled in.")
    choices: Optional[List[str]] = Field(default=None, description="Answer options shown as buttons, 'value' or 'value|Label', e.g. "
                                                                   "['ship|Ship it', 'hold|Hold for a week']. The chosen value lands in the token as `answer`.")
    answer_mode: Literal["none", "optional", "required"] = Field(default="none", description="A free-text answer box: none, optional, "
                                                                                              "or required to approve. Lands in the token as `answer`.")
    allow_edit: bool = Field(default=False, description="Reviewers may edit the content before approving. The edited text lands in the "
                                                        "token as `edited_output`, which HumanApprovalGateComponent passes downstream "
                                                        "in place of the upstream value.")
    required_approvers: int = Field(default=1, description="Approve votes needed. The same number of reject votes rejects.")
    approvers: Optional[List[str]] = Field(default=None, description="Who may vote: emails, or '@company.com' for a domain. Empty: "
                                                                     "anyone who can sign in to the site.")
    timeout_hours: Optional[float] = Field(default=None, description="target human_approval_gate: deadline shown on the site; after it, on_timeout applies.")
    on_timeout: Literal["reject", "approve", "pending"] = Field(default="reject", description="After the deadline: write a reject token, "
                                                                                               "an approve token, or keep waiting.")
    rerun_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None, description="target human_approval_gate: the gate asset to re-run (same partition) once a token is written, "
                                  "so downstream moves on without a click. A list re-runs the gate and assets after it in one run, "
                                  "e.g. [report_gate, email_report].")
    deliver: Literal["sensor", "run"] = Field(
        default="sensor",
        description="Where the token is written. 'sensor' (default): the watcher writes it to approval_dir. 'run': the watcher "
                    "launches a run of `{asset_name}_decision` + rerun_asset_key, and `{asset_name}_decision` writes the token "
                    "inside that run, just before the gate reads it. Use 'run' when sensors and runs don't share a disk and "
                    "approval_dir is a local folder (Dagster+ Serverless without a bucket). Needs rerun_asset_key, and the gate "
                    "needs `deps: [{asset_name}_decision]` so it runs second.")
    run_url_base: Optional[str] = Field(default=None, description="Dagster UI base URL, e.g. https://<org>.dagster.cloud/<deployment>: "
                                                                  "each request links the run that filed it.")
    site_url: Optional[str] = Field(default=None, description="The review site's URL, put in the posted asset's metadata and logs.")
    context_max_chars: int = Field(default=20000, description="Most characters of the upstream content stored with a request.")
    poll_interval_seconds: int = Field(default=30, description="How often the watcher checks the site's store.")

    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds. Default ['hitl'].")
    tags: Optional[Dict[str, str]] = Field(default=None, description="Extra asset tags.")

    partition_type: Optional[str] = Field(default=None, description="Same partitions as the gate: daily, weekly, monthly, hourly, cron, static, dynamic, multi.")
    partition_start: Optional[str] = Field(default=None, description="ISO date for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="static / multi: comma-separated or a list.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="partition_type cron: the schedule.")
    partition_cron_fmt: Optional[str] = Field(default=None, description="partition_type cron: key format (default %Y-%m-%d).")
    partition_end_offset: int = Field(default=0, description="Extra partitions past the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone for time-based partitions.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="partition_type dynamic: the partitions definition name.")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-dimension partitions (same shape as the gate's).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners'), tags=('tags',))

    def _validate(self) -> None:
        _check_table(self.requests_table)
        _check_table(self.events_table)
        if self.target == "human_approval_gate" and not self.upstream_asset_key:
            raise ValueError("target human_approval_gate needs upstream_asset_key (the asset reviewers look at)")
        if self.deliver == "run" and (self.target != "human_approval_gate" or not self.rerun_asset_key):
            raise ValueError("deliver: run works with target human_approval_gate and needs rerun_asset_key (the gate)")
        if self.required_approvers < 1:
            raise ValueError("required_approvers must be at least 1")
        if self.approvers and not any(a.startswith("@") for a in self.approvers) and self.required_approvers > len(self.approvers):
            raise ValueError(f"required_approvers={self.required_approvers} > number of approvers: impossible quorum")
        if self.db_url_env_var.startswith(("postgres://", "postgresql://", "sqlite:")):
            raise ValueError("db_url_env_var is the NAME of an env var (e.g. HITL_DATABASE_URL), not the URL")

    def _db(self):
        url = os.environ.get(self.db_url_env_var)
        if not url:
            raise RuntimeError(f"{self.db_url_env_var} is not set (the Postgres URL the review site uses)")
        eng = _engine(url)
        ensure_tables(eng, self.requests_table, self.events_table)
        return eng

    def _fill(self, template: Optional[str], default: str, key: str) -> str:
        return (template or default).replace("{partition_key}", key).replace("{asset}", self.upstream_asset_key or self.asset_name)

    def gate_request(self, key: str, upstream: Any, run_id: Optional[str] = None, partition_key: Optional[str] = None) -> Dict[str, Any]:
        """The request row for target human_approval_gate (key = sanitized partition key, or 'default')."""
        text_, fmt = _extract_upstream_text(upstream, self.context_max_chars)
        deadline = (datetime.now(timezone.utc) + timedelta(hours=self.timeout_hours)).isoformat() if self.timeout_hours else None
        return {
            "id": f"{self.asset_name}:{key}", "source": self.asset_name, "approval_key": key, "kind": "gate",
            "title": self._fill(self.title, "Approve {asset} ({partition_key})" if key != "default" else "Approve {asset}", key),
            "question": self._fill(self.question, "", key), "context": text_, "context_format": fmt,
            "choices": json.dumps(_choices(self.choices)), "answer_mode": self.answer_mode, "allow_edit": int(self.allow_edit),
            "required_approvers": self.required_approvers, "approvers": json.dumps([a.lower() for a in self.approvers or []]),
            "fingerprint": None, "deadline": deadline, "on_timeout": self.on_timeout, "partition_key": partition_key, "run_id": run_id,
            "run_url": f"{self.run_url_base.rstrip('/')}/runs/{run_id}" if self.run_url_base and run_id else None,
        }

    def agentic_request(self, key: str, pend: Dict[str, Any]) -> Dict[str, Any]:
        """The request row for one agentic_pipeline / durable_openai_agent pending record."""
        summary = str(pend.get("summary") or "")
        preview = str(pend.get("preview") or "")
        title = self._fill(self.title, f"Approve step {pend.get('step') or ''} ({key})".replace("step  ", ""), key)
        question = self._fill(self.question, summary, key) if self.question else summary
        return {
            "id": f"{self.asset_name}:{key}", "source": self.asset_name, "approval_key": key, "kind": "agentic",
            "title": title, "question": question, "context": preview[: self.context_max_chars], "context_format": "text",
            "choices": json.dumps(_choices(self.choices)), "answer_mode": self.answer_mode, "allow_edit": 0,
            "required_approvers": self.required_approvers, "approvers": json.dumps([a.lower() for a in self.approvers or []]),
            "fingerprint": pend.get("fingerprint"), "deadline": pend.get("expires_at"), "on_timeout": pend.get("on_timeout"),
            "partition_key": None, "run_id": None, "run_url": None,
        }

    def write_token(self, engine, r: Dict[str, Any], fs: "_ApprovalFS") -> tuple:
        """Writes the token for a decided request row and marks it applied. Returns (written, message)."""
        key, rid = r["approval_key"], r["id"]
        tok_path = fs.path(f"{key}.json")
        approved = r["status"] == "approved"
        with engine.begin() as c:
            votes = _votes(c, self.events_table, rid)
        try:
            if r["kind"] == "agentic":
                pend_path = fs.path("pending", f"{key}.json")
                pend = fs.read_json(pend_path) if fs.exists(pend_path) else None
                if pend is None or pend.get("fingerprint") != r.get("fingerprint"):
                    with engine.begin() as c:
                        _set_status(c, self.requests_table, rid, status="stale", applied_at=_now_iso())
                        record_event(c, self.events_table, rid, "dagster", "stale",
                                     reason="what was reviewed changed before the decision was written; it will be asked again")
                    return False, f"{key}: stale (not written)"
                tok = _approve_pending_record(self.approval_dir, key, approved=approved, approver=r["decided_by"] or "unknown",
                                              reason=r["reason"] or "")
                extra = {k: r[k] for k in ("answer", "edited_output") if r.get(k)}
                if extra:
                    fs.write_json(fs.path(f"{key}.json"), {**tok, **extra})
            else:
                tok = {"approved": approved, "approver": r["decided_by"] or "unknown", "reason": r["reason"] or "",
                       "timestamp": r["decided_at"] or _now_iso(), "source": "hitl_site_gate", "request_id": rid,
                       "votes": [{"by": v["actor"], "vote": v["action"], "at": v["at"]} for v in votes]}
                for k in ("answer", "edited_output"):
                    if r.get(k):
                        tok[k] = r[k]
                fs.write_json(tok_path, tok)
        except Exception as e:  # noqa: BLE001
            return False, f"{key}: token not written ({e}); retrying next tick"
        if not r.get("applied_at"):
            with engine.begin() as c:
                _set_status(c, self.requests_table, rid, applied_at=_now_iso())
                record_event(c, self.events_table, rid, "dagster", "applied", reason=f"token written to {tok_path}")
        return True, f"{key}: {'approved' if approved else 'rejected'} by {r['decided_by']} -> token written"

    # ── the watcher's work, one tick (a plain method so tests can call it) ──
    def tick(self, engine) -> Dict[str, Any]:
        """Files new agentic records, writes tokens for decided requests, applies timeouts and notices answers from
        other channels. Returns {"actions": [...], "rerun": [partition keys whose token was written],
        "runs": [{partition_key, run_key}] (deliver: run -- decisions to write inside a run)}."""
        fs = _ApprovalFS(self.approval_dir)
        actions: List[str] = []
        rerun: List[str] = []
        runs: List[Dict[str, str]] = []                 # deliver: run -- {partition_key, run_key} to launch
        if self.target == "agentic_pipeline":
            for p in sorted(fs.glob("pending/*.json")):
                key = (p.replace("\\", "/").rsplit("/", 1)[-1])[: -len(".json")]
                try:
                    pend = fs.read_json(p)
                except Exception as e:  # noqa: BLE001
                    actions.append(f"{key}: pending record unreadable ({e})")
                    continue
                if pend.get("outcome") or not pend.get("fingerprint"):
                    continue                                    # already timed out / not an approval record
                tok_path = fs.path(f"{key}.json")
                if fs.exists(tok_path):
                    try:
                        tok = fs.read_json(tok_path)
                    except Exception:  # noqa: BLE001
                        tok = {}
                    if tok.get("fingerprint") == pend.get("fingerprint"):
                        continue                                # answered for this version; the pipeline picks it up
                res = file_request(engine, self.requests_table, self.events_table, self.agentic_request(key, pend))
                if res != "unchanged":
                    actions.append(f"{key}: {res}")

        from sqlalchemy import text
        with engine.begin() as c:
            rows = [dict(r) for r in c.execute(text(f"SELECT * FROM {self.requests_table} WHERE source = :s AND "
                                                    "(status = 'pending' OR (status IN ('approved', 'rejected') AND applied_at IS NULL))"),
                                               {"s": self.asset_name}).mappings().all()]
        now = datetime.now(timezone.utc)
        for r in rows:
            key, rid = r["approval_key"], r["id"]
            tok_path = fs.path(f"{key}.json")
            if r["status"] == OPEN:
                if r["kind"] == "gate" and fs.exists(tok_path):
                    try:
                        tok = fs.read_json(tok_path)
                    except Exception:  # noqa: BLE001
                        tok = {}
                    if tok.get("source") != "hitl_site_gate":
                        with engine.begin() as c:
                            _set_status(c, self.requests_table, rid, status="resolved_elsewhere", decided_by=str(tok.get("approver") or "unknown"),
                                        decided_at=str(tok.get("timestamp") or _now_iso()), reason=str(tok.get("reason") or ""), applied_at=_now_iso())
                            record_event(c, self.events_table, rid, str(tok.get("approver") or "unknown"), "resolved_elsewhere",
                                         reason=f"{'approved' if tok.get('approved') else 'rejected'} via {tok.get('source') or 'a token file'}")
                        actions.append(f"{key}: resolved elsewhere")
                        continue
                if r["kind"] == "agentic" and not fs.exists(fs.path("pending", f"{key}.json")):
                    with engine.begin() as c:
                        _set_status(c, self.requests_table, rid, status="withdrawn", applied_at=_now_iso())
                        record_event(c, self.events_table, rid, "dagster", "withdrawn", reason="the pending record is gone (resolved or expired)")
                    actions.append(f"{key}: withdrawn")
                    continue
                if r["kind"] == "gate" and r.get("deadline") and r.get("on_timeout") in ("reject", "approve"):
                    if now > datetime.fromisoformat(r["deadline"]):
                        approved = r["on_timeout"] == "approve"
                        with engine.begin() as c:
                            _set_status(c, self.requests_table, rid, status="approved" if approved else "rejected", decided_by="timeout",
                                        decided_at=_now_iso(), reason=f"No decision by the deadline; on_timeout={r['on_timeout']}")
                            record_event(c, self.events_table, rid, "timeout", "timeout", reason=f"on_timeout={r['on_timeout']}")
                            r = get_request(c, self.requests_table, rid)
                    else:
                        continue
                else:
                    continue
            # decided, not applied yet
            if self.deliver == "run" and r["kind"] == "gate":
                runs.append({"partition_key": r.get("partition_key") or "", "run_key": f"{rid}:{r.get('decided_at') or ''}"})
                actions.append(f"{key}: {r['status']} by {r['decided_by']} -> delivering in a run")
                continue
            ok, msg = self.write_token(engine, r, fs)
            actions.append(msg)
            if ok:
                rerun.append(r.get("partition_key") or "")
        return {"actions": actions, "rerun": rerun, "runs": runs}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self._validate()
        comp = self
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name,
            self.partition_dimensions, cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        assets: List[Any] = []
        if self.target == "human_approval_gate":
            upstream_key = dg.AssetKey.from_user_string(self.upstream_asset_key)

            @dg.asset(
                required_resource_keys={comp.bucket_resource_key} if comp.bucket_resource_key else None,
                name=f"{self.asset_name}_posted", ins={"upstream": dg.AssetIn(key=upstream_key)}, partitions_def=partitions_def,
                group_name=self.group_name, owners=self.owners, kinds=set(self.kinds or ["hitl"]), tags=self.tags or None,
                description=self.description or f"Files a review request for {self.upstream_asset_key} on the HITL site; "
                                                 f"{self.asset_name}_watcher writes the decision to {self.approval_dir}.",
            )
            def _posted(context: dg.AssetExecutionContext, upstream):
                _sign_in_to_buckets(context, comp.bucket_resource_key)
                raw = context.partition_key if context.has_partition_key else "default"
                key = _safe_partition_key(raw)
                fs = _ApprovalFS(comp.approval_dir)
                if fs.exists(fs.path(f"{key}.json")):
                    context.log.info(f"A token already exists for {key!r}; nothing to ask.")
                    return dg.MaterializeResult(metadata={"status": "already_decided", "approval_key": key})
                eng = comp._db()
                res = file_request(eng, comp.requests_table, comp.events_table, comp.gate_request(key, upstream, context.run.run_id, raw if context.has_partition_key else None))
                where = f" at {comp.site_url}" if comp.site_url else " on the review site"
                context.log.info(f"Request {comp.asset_name}:{key} {res}; waiting for an answer{where}.")
                md = {"status": f"request_{res}", "approval_key": key, "request_id": f"{comp.asset_name}:{key}",
                      "required_approvers": comp.required_approvers}
                if comp.site_url:
                    md["review_site"] = dg.MetadataValue.url(comp.site_url)
                return dg.MaterializeResult(metadata=md)
            assets.append(_posted)

        if self.deliver == "run":
            @dg.asset(
                required_resource_keys={comp.bucket_resource_key} if comp.bucket_resource_key else None,
                name=f"{self.asset_name}_decision", partitions_def=partitions_def, group_name=self.group_name, owners=self.owners,
                kinds=set(self.kinds or ["hitl"]), tags=self.tags or None,
                description=f"Writes the review site's decision for {self.upstream_asset_key} to {self.approval_dir} inside the "
                            f"run, so the gate that runs next in the same run reads it (deliver: run).",
            )
            def _decision(context: dg.AssetExecutionContext):
                _sign_in_to_buckets(context, comp.bucket_resource_key)
                raw = context.partition_key if context.has_partition_key else "default"
                key = _safe_partition_key(raw)
                eng = comp._db()
                with eng.begin() as c:
                    r = get_request(c, comp.requests_table, f"{comp.asset_name}:{key}")
                if r is None or r["status"] not in DECIDED:
                    context.log.info(f"No decision yet for {key!r} ({r['status'] if r else 'no request'}); no token written.")
                    return dg.MaterializeResult(metadata={"status": r["status"] if r else "no_request", "approval_key": key})
                ok, msg = comp.write_token(eng, r, _ApprovalFS(comp.approval_dir))
                context.log.info(msg)
                if not ok:
                    raise dg.Failure(msg)
                return dg.MaterializeResult(metadata={"status": r["status"], "approval_key": key, "decided_by": r["decided_by"] or "",
                                                      "reason": r["reason"] or "", "answer": r["answer"] or "",
                                                      "edited": bool(r.get("edited_output"))})
            assets.append(_decision)

        rerun_list = [self.rerun_asset_key] if isinstance(self.rerun_asset_key, str) else list(self.rerun_asset_key or [])
        rerun_keys = [dg.AssetKey.from_user_string(k) for k in rerun_list]
        rerun_key = rerun_keys[0] if rerun_keys else None

        @dg.sensor(required_resource_keys={comp.bucket_resource_key} if comp.bucket_resource_key else None,
                   name=f"{self.asset_name}_watcher", minimum_interval_seconds=self.poll_interval_seconds,
                   default_status=dg.DefaultSensorStatus.RUNNING,
                   asset_selection=([dg.AssetKey(f"{self.asset_name}_decision")] if self.deliver == "run" else []) + rerun_keys
                   if rerun_keys else None,
                   description=f"Polls the HITL site's store and writes decisions to {self.approval_dir}.")
        def _watcher(context: dg.SensorEvaluationContext):
            _sign_in_to_buckets(context, comp.bucket_resource_key)
            out = comp.tick(comp._db())
            for a in out["actions"]:
                context.log.info(a)
            if out["runs"]:
                for d in out["runs"]:
                    pk = d["partition_key"]
                    yield dg.RunRequest(run_key=d["run_key"], asset_selection=[dg.AssetKey(f"{comp.asset_name}_decision"), *rerun_keys],
                                        partition_key=pk or None, tags={"hitl_site_gate/request": f"{comp.asset_name}:{pk or 'default'}"})
                return
            if rerun_key and out["rerun"]:
                for pk in out["rerun"]:
                    yield dg.RunRequest(run_key=f"{comp.asset_name}:{pk or 'default'}:{_now_iso()}", asset_selection=rerun_keys,
                                        partition_key=pk or None, tags={"hitl_site_gate/request": f"{comp.asset_name}:{pk or 'default'}"})
                return
            yield dg.SkipReason("; ".join(out["actions"]) or "no decisions yet")

        return dg.Definitions(assets=assets, sensors=[_watcher])
