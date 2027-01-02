"""EmailApprovalGateComponent.

Human-in-the-loop approval via email reply. Composes with
`HumanApprovalGateComponent` — this component posts an approval-request
email via SMTP and polls a shared mailbox via IMAP for replies from
allowlisted approvers. When quorum is reached, writes the same JSON
token file `HumanApprovalGateComponent` reads. Everything downstream of
the gate is unchanged.

## Why IMAP polling (not SES-inbound / webhook)

Interactive email delivery notifications (SES inbound → S3 → Lambda,
Postmark webhooks, SendGrid inbound parse) require public HTTPS endpoints
and provider-specific setup. IMAP polling works against any mailbox —
Gmail, Office 365, Zoho, self-hosted Postfix — with just credentials,
and is completely Dagster+ Serverless-safe (pure outbound + inbound
polling; no incoming webhooks).

Trade-off: 30-60s approval-detection latency vs. instant push. Fine for
humans.

## Emits (per YAML instance)

1. **`{asset_name}_posted` asset** (partitioned). Materialization sends
   the outbound approval-request email(s) to `to_emails`. Stores
   `message_id + subject + sent_at + partition_key` in a sidecar file
   under `approval_dir` for the sensor to correlate replies against.
2. **`{asset_name}_watcher` sensor** (default_status: RUNNING). Polls
   `imap_server` every `poll_interval_seconds`. For each posted-but-not-
   tokened partition, scans unread messages in `imap_mailbox`:
   - `In-Reply-To` header matches the outbound message_id → thread reply.
   - `Subject` starts with `[APPROVE ...]` or `[REJECT ...]` → subject-tagged.
   - Body first non-blank line is `APPROVE` / `REJECT` → body-tagged.
   Filters replies to `approver_allowlist`; on quorum, writes the
   standard JSON token `HumanApprovalGateComponent` reads.

Pair with a `HumanApprovalGateComponent` (`upstream_asset_key:
{same_report_asset_key}` + `approval_dir: {same_dir}`) to complete the
gate — email handles the human side, the existing gate handles the
downstream asset-check + blocking.

## Storage backend

Same fsspec-based abstraction as `SlackApprovalGate` / `TeamsApprovalGate`
/ `HumanApprovalGate`: `approval_dir` accepts local paths OR cloud URIs
(`s3://`, `gs://`, `abfs://`).

## Common auth patterns

- **Gmail**: enable IMAP (Settings → Forwarding and POP/IMAP), create an
  App Password (Account → Security → App passwords — 2FA required),
  use `imap_server: imap.gmail.com`, port 993, SMTP `smtp.gmail.com`
  port 587 TLS.
- **Office 365 / Outlook**: `imap-mail.outlook.com` / `smtp-mail.outlook.com`.
  Personal accounts: App Passwords (`auth_mode: basic`, unchanged). Enterprise
  tenants with Basic Auth disabled: `auth_mode: oauth2` -- SASL XOAUTH2 over the
  SAME IMAP/SMTP connection via a delegated Azure AD token (see README,
  "Office 365 / Exchange Online with Basic Auth disabled").
- **Zoho**: `imap.zoho.com` / `smtp.zoho.com` (both port 465 SSL).
- **Self-hosted Postfix + Dovecot**: standard IMAPS 993 / SMTP 587.
"""

import email
import imaplib
import json
import os
import re
import smtplib
from datetime import datetime, timezone, timedelta
from email.message import EmailMessage
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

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


# ── Inline fs helper (same shape as SlackApprovalGate / HumanApprovalGate) ──
class _ApprovalFS:
    """Uniform read/write over `approval_dir`. Plain paths use pathlib
    (no fsspec dep); URIs (`s3://`, `gs://`, `abfs://`) route through
    fsspec + the appropriate driver (`s3fs` / `gcsfs` / `adlfs`)."""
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

    def mkdir(self, subdir: str = "") -> None:
        target = self.path(subdir) if subdir else self.root
        if self.is_uri:
            try: self.fs.makedirs(target, exist_ok=True)
            except Exception: pass
        else:
            Path(target).mkdir(parents=True, exist_ok=True)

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


# ── Partition helper (matches sibling approval-gate shape) ──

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
                raise ValueError("static partition requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("dynamic partition requires a name")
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
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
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
        if not _values: raise ValueError("static requires values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("dynamic requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _safe_partition_key(raw: str) -> str:
    return raw.replace("/", "_").replace("\\", "_")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _extract_upstream_text(upstream: Any) -> str:
    """Prefer `text` / `content` / str-coerce."""
    if isinstance(upstream, dict):
        for k in ("text", "content", "value"):
            v = upstream.get(k)
            if isinstance(v, str):
                return v
        return json.dumps(upstream, default=str)[:4000]
    if isinstance(upstream, str):
        return upstream
    return str(upstream)


# ── Email helpers ─────────────────────────────────────────────────────

_EMAIL_STATE_SUFFIX = ".email_state.json"


def _xoauth2_string(username: str, access_token: str) -> bytes:
    """SASL XOAUTH2 initial-response string, per Microsoft's own IMAP/POP/SMTP-via-OAuth
    doc (learn.microsoft.com/.../how-to-authenticate-an-imap-pop-smtp-application-by-using-oauth):
    `user=<email>\\x01auth=Bearer <token>\\x01\\x01`, raw (NOT base64-encoded -- imaplib's own
    `authenticate()` base64-encodes whatever the callback returns; smtplib has no built-in
    XOAUTH2 support, so the SMTP caller base64-encodes this itself before the raw AUTH command)."""
    return f"user={username}\x01auth=Bearer {access_token}\x01\x01".encode("ascii")


# BEGIN kept sign-in (inlined per component; keep copies identical, see tests/test_kept_sign_in.py)
import threading as _threading

_SIGN_INS: dict = {}  # what was renewed in this process, for when there is nowhere else to keep it
_SIGN_IN_LOCK = _threading.RLock()
_SIGN_IN_PAUSE = 2.0  # seconds between looks at the storage; has to be longer than a write to it takes


def _stay_signed_in(ask, first_token, state_key=None, how=None, log=None, force=False):
    """Get an access token with the newest refresh token there is, for services that replace it at each renewal.

    `ask(refresh_token)` calls the service and returns its answer. `first_token`, from the environment variable, is the
    starting point. With a `state_key` the newest one is kept in Dagster's defs state storage, and
    an access token with more than half its life left is shared instead of renewed. `how` says how to renew without a
    secret in it, for mcp_token_refresher. `force` renews even when the access token is still good.

    One run at a time renews: it leaves a note in the storage first, and the others wait for its result. The storage has no
    real lock, so a run that is refused looks once more for a newer token before it gives up."""
    import hashlib
    import json
    import tempfile
    import time
    import uuid
    from pathlib import Path

    from dagster import DagsterInstance, get_dagster_logger

    log = log or get_dagster_logger()
    given = hashlib.sha256(first_token.encode("utf-8")).hexdigest()[:16] if first_token else None
    key, claim_key, me, began = state_key or given, f"{state_key}--renewing", uuid.uuid4().hex, time.time()
    storage = instance = None  # the storage needs its instance to stay alive
    if state_key:
        try:
            from dagster._core.storage.defs_state.base import DefsStateStorage
            storage = DefsStateStorage.get()
            if storage is None:  # another thread than the run's own
                instance = DagsterInstance.get()
                storage = instance.defs_state_storage
        except Exception:  # noqa: BLE001 -- an older Dagster, or no instance here
            storage = None
        if storage is None:
            log.warning(
                f"state_key={state_key!r}: this Dagster instance has no defs_state_storage, so a replaced refresh token is kept only "
                "until this process ends and the next run may have to sign in again. Dagster+ has one, and so does a local "
                "instance with DAGSTER_HOME set; runs on several machines need defs_state_storage in dagster.yaml."
            )

    def load(name):
        if storage is None:
            return _SIGN_INS.get(name) or {}
        version = storage.get_latest_version(name)
        if version is None:
            return {}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            storage.download_state_to_path(name, version, path)
            return json.loads(path.read_text(encoding="utf-8"))

    def save(name, value):
        if storage is None:
            _SIGN_INS[name] = value
            return
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            path.write_text(json.dumps(value), encoding="utf-8")
            storage.upload_state_from_path(name, uuid.uuid4().hex, path)

    def shared(kept):
        """The kept access token, when it is good for a while yet and comes from this sign-in."""
        left = kept.get("expires_at", 0) - time.time()
        if not state_key or (given and kept.get("started_from") != given) or not kept.get("access_token"):
            return None
        if force and kept.get("renewed_at", 0) < began:
            return None
        if left <= max(300, kept.get("lifetime", 0) / 2):
            return None
        return {"access_token": kept["access_token"], "refresh_token": kept["refresh_token"], "expires_in": int(left)}

    with _SIGN_IN_LOCK:
        kept = load(key)
        if shared(kept):
            return shared(kept)
        claimed = False
        try:
            # Also proves that the storage can be written to, before a token that works only once is used up.
            while storage is not None and time.time() < began + 60:
                claim = load(claim_key)
                if claim.get("by") == me:
                    claimed = True
                    break
                if claim.get("until", 0) <= time.time():
                    save(claim_key, {"by": me, "until": time.time() + 60})
                time.sleep(_SIGN_IN_PAUSE)
            kept = load(key)
            if shared(kept):
                return shared(kept)

            tokens = [kept.get("refresh_token"), first_token]
            if given and kept.get("started_from") not in (None, given):
                tokens.reverse()  # somebody signed in again and changed the variable
            tokens = [t for t in dict.fromkeys(tokens) if t]
            answer = refused = None
            while tokens and answer is None:
                token = tokens.pop(0)
                try:
                    answer = ask(token)
                    break
                except Exception as e:  # noqa: BLE001 -- sorted out below
                    status = getattr(e, "status", None) or getattr(getattr(e, "response", None), "status_code", None)
                    if not state_key or status not in (400, 401):
                        raise
                    refused = e
                for _ in range(5 if storage is not None else 0):  # did another run get there first?
                    newer = load(key)
                    if newer.get("refresh_token") != kept.get("refresh_token"):
                        if shared(newer):
                            return shared(newer)
                        kept = newer
                        tokens.insert(0, newer["refresh_token"])
                        break
                    time.sleep(_SIGN_IN_PAUSE)
            if answer is None:
                detail = getattr(getattr(refused, "response", None), "text", "") or str(refused or "there is no refresh token")
                raise RuntimeError(
                    f"The sign-in kept under state_key={state_key!r} no longer works ({detail[:200]}). Sign in to the service "
                    "again and put the new refresh token in this connection's environment variable: it is then used by itself."
                ) from refused

            lifetime = float(answer.get("expires_in") or 0)
            new = {
                "refresh_token": answer.get("refresh_token") or token,
                "access_token": answer.get("access_token"),
                "expires_at": time.time() + lifetime,
                "lifetime": lifetime,
                "renewed_at": time.time(),
                "started_from": given or kept.get("started_from"),
                "how": how or kept.get("how"),
            }
            for attempt in range(4):  # writers of other keys can undo this one, so look whether it is there
                try:
                    save(key, new)
                    if storage is not None:
                        time.sleep(_SIGN_IN_PAUSE / 4)
                    if load(key).get("renewed_at", 0) >= new["renewed_at"]:
                        break
                except Exception as e:  # noqa: BLE001 -- the access token still works, so this run can go on
                    log.warning(f"Keeping the new refresh token under state_key={state_key!r} failed, attempt {attempt + 1}: {e}")
                    time.sleep(_SIGN_IN_PAUSE)
            else:
                log.error(f"The new refresh token for state_key={state_key!r} could not be kept. The next run may need a new sign-in.")
            return answer
        finally:
            if claimed:
                try:
                    save(claim_key, {"by": None, "until": 0})
                except Exception:  # noqa: BLE001 -- it runs out by itself
                    pass
# END kept sign-in


def _get_email_oauth2_bearer(
    fs: "_ApprovalFS", tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str,
    state_key: Optional[str] = None,
) -> str:
    """OAuth2 refresh-token grant against Azure AD for Exchange Online PROTOCOL access
    (IMAP4/SMTP AUTH via XOAUTH2) -- NOT Microsoft Graph. Confirmed against Microsoft's own
    "Authenticate an IMAP, POP or SMTP connection using OAuth" doc: Exchange Online's IMAP/SMTP
    XOAUTH2 path is still supported (no deprecation/retirement stated) and needs its OWN
    resource-scoped permissions (`https://outlook.office.com/IMAP.AccessAsUser.All`,
    `https://outlook.office.com/SMTP.Send`) -- Graph's `Mail.Read`/`Mail.Send` scopes authorize
    Graph REST calls only and do NOT work for a direct IMAP/SMTP protocol connection. Keeping
    IMAP/SMTP (rather than rewriting this component around the Graph mail API) preserves this
    component's existing, proven reply-correlation logic (In-Reply-To/References header
    search) unchanged -- Graph's message list/$filter semantics for matching an arbitrary reply
    to its parent are not equivalent, and re-deriving them would be a far larger, riskier
    rewrite for uncertain benefit.

    Mirrors `teams_run_request_sensor`'s own `_get_teams_bearer`: a delegated token, re-fetched
    fresh on every use (no access-token caching); Azure AD can rotate the refresh token on any
    call, so the rotated value is persisted to `<approval_dir>/.email_oauth_state.json` and
    preferred over the env var's seed value on every later call. With a `state_key` the newest
    one is kept in Dagster's defs state storage instead, and a good access token is shared."""
    import requests
    tenant_id = os.environ.get(tenant_id_env)
    client_id = os.environ.get(client_id_env)
    client_secret = os.environ.get(client_secret_env)
    seed_refresh_token = os.environ.get(refresh_token_env)
    if not (tenant_id and client_id and client_secret and seed_refresh_token):
        raise RuntimeError(
            f"Email OAuth2 env vars not all set: "
            f"{tenant_id_env}={'SET' if tenant_id else 'MISSING'}, "
            f"{client_id_env}={'SET' if client_id else 'MISSING'}, "
            f"{client_secret_env}={'SET' if client_secret else 'MISSING'}, "
            f"{refresh_token_env}={'SET' if seed_refresh_token else 'MISSING'}. "
            f"Register an app at https://portal.azure.com -> Entra ID -> App registrations -> "
            f"New, grant it the Exchange-Online-resource delegated permissions "
            f"IMAP.AccessAsUser.All + SMTP.Send (+ offline_access), and run a one-time "
            f"interactive consent (e.g. MSAL device-code flow) to capture the first refresh "
            f"token (see this component's README, 'OAuth2 auth')."
        )
    refresh_token = seed_refresh_token
    state_path = fs.path(".email_oauth_state.json")
    if fs.exists(state_path):
        try:
            saved = fs.read_json(state_path)
            if saved.get("refresh_token"):
                refresh_token = saved["refresh_token"]
        except Exception:  # noqa: BLE001 -- a corrupt state file falls back to the seed token, not a crash
            pass

    endpoint = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    scope = "https://outlook.office.com/IMAP.AccessAsUser.All https://outlook.office.com/SMTP.Send offline_access"

    def ask(token: str) -> Dict[str, Any]:
        r = requests.post(
            endpoint,
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "scope": scope,
                "grant_type": "refresh_token",
                "refresh_token": token,
            },
            timeout=30,
        )
        r.raise_for_status()
        return r.json()

    if state_key:
        def ask_or_folder(newest: str) -> Dict[str, Any]:
            try:
                return ask(newest)
            except requests.HTTPError:
                if newest != seed_refresh_token or refresh_token == seed_refresh_token:
                    raise
                return ask(refresh_token)  # the approval_dir's, from before there was a state_key

        return _stay_signed_in(ask_or_folder, seed_refresh_token, state_key, how={
            "token_endpoint": endpoint, "auth": "form", "client_id": client_id,
            "client_secret_env_var": client_secret_env, "needs_secret": True, "extra": {"scope": scope},
        })["access_token"]

    body = ask(refresh_token)
    new_refresh_token = body.get("refresh_token")
    if new_refresh_token and new_refresh_token != refresh_token:
        fs.write_json(state_path, {"refresh_token": new_refresh_token, "rotated_at": _now_iso()})
    return body["access_token"]


def _make_message_id(from_email: str, safe_key: str) -> str:
    """Generate a deterministic-ish RFC 5322 message-id. Includes the
    safe_partition_key so replies can correlate even without In-Reply-To."""
    import hashlib
    import time as _time
    domain = from_email.split("@", 1)[1] if "@" in from_email else "dagster.local"
    stamp = str(int(_time.time() * 1000))
    seed = f"{safe_key}:{stamp}".encode()
    short = hashlib.sha256(seed).hexdigest()[:16]
    return f"<{safe_key}.{short}@{domain}>"


def _send_email(
    *,
    smtp_server: str,
    smtp_port: int,
    username: str,
    password: Optional[str],
    use_tls: bool,
    from_email: str,
    to_emails: List[str],
    cc_emails: List[str],
    subject: str,
    body: str,
    message_id: str,
    access_token: Optional[str] = None,
) -> None:
    """`access_token` set (OAuth2 mode) authenticates via SASL XOAUTH2 instead of
    `password` (Basic Auth, `smtp.login`) -- exactly one of the two must be given by the
    caller (enforced by the component's own auth_mode validation, not re-checked here)."""
    msg = EmailMessage()
    msg["From"] = from_email
    msg["To"] = ", ".join(to_emails)
    if cc_emails:
        msg["Cc"] = ", ".join(cc_emails)
    msg["Subject"] = subject
    msg["Message-ID"] = message_id
    msg.set_content(body)

    with smtplib.SMTP(smtp_server, smtp_port, timeout=30) as smtp:
        smtp.ehlo()
        if use_tls:
            smtp.starttls()
            smtp.ehlo()
        if access_token is not None:
            import base64
            auth_string = _xoauth2_string(username, access_token)
            code, resp = smtp.docmd("AUTH", "XOAUTH2 " + base64.b64encode(auth_string).decode("ascii"))
            if code != 235:
                raise RuntimeError(f"SMTP XOAUTH2 auth failed: {code} {resp!r}")
        else:
            smtp.login(username, password)
        recipients = list(to_emails) + list(cc_emails)
        smtp.send_message(msg, from_addr=from_email, to_addrs=recipients)


def _connect_imap(
    *,
    imap_server: str,
    imap_port: int,
    username: str,
    password: Optional[str],
    use_ssl: bool,
    mailbox: str,
    access_token: Optional[str] = None,
):
    """Return a logged-in IMAP4 (or IMAP4_SSL) client selected on mailbox. `access_token`
    set (OAuth2 mode) authenticates via SASL XOAUTH2 (`conn.authenticate` -- imaplib
    base64-encodes the callback's raw return value itself) instead of `password` (Basic
    Auth, `conn.login`)."""
    if use_ssl:
        conn = imaplib.IMAP4_SSL(imap_server, imap_port, timeout=30)
    else:
        conn = imaplib.IMAP4(imap_server, imap_port, timeout=30)
    if access_token is not None:
        auth_string = _xoauth2_string(username, access_token)
        conn.authenticate("XOAUTH2", lambda _challenge: auth_string)
    else:
        conn.login(username, password)
    typ, _ = conn.select(mailbox, readonly=True)
    if typ != "OK":
        conn.logout()
        raise RuntimeError(f"IMAP select({mailbox!r}) failed: {typ}")
    return conn


def _extract_body_text(msg: email.message.EmailMessage) -> str:
    """Return the plain-text body of an email message. Prefers text/plain
    parts; falls back to text/html stripped of tags."""
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            if ctype == "text/plain":
                try:
                    return part.get_content()
                except Exception:  # noqa: BLE001
                    try:
                        return part.get_payload(decode=True).decode("utf-8", errors="replace")
                    except Exception:  # noqa: BLE001
                        continue
        # No text/plain — fall through to HTML strip
        for part in msg.walk():
            ctype = part.get_content_type()
            if ctype == "text/html":
                try:
                    html = part.get_content()
                except Exception:  # noqa: BLE001
                    html = part.get_payload(decode=True).decode("utf-8", errors="replace")
                return re.sub(r"<[^>]+>", "", html or "").strip()
    else:
        try:
            return msg.get_content()
        except Exception:  # noqa: BLE001
            payload = msg.get_payload(decode=True)
            if isinstance(payload, bytes):
                return payload.decode("utf-8", errors="replace")
            return str(payload or "")
    return ""


def _classify_reply(
    subject: str, body: str, safe_key: str,
    approve_keyword: str, reject_keyword: str,
) -> Optional[str]:
    """Return 'approve' | 'reject' | None. Match order:
    1. Subject contains `[APPROVE ...]` or `[REJECT ...]` (case-insensitive,
       allow trailing text like `[APPROVE gpt-4o]`, and any prefix like
       `Re: Fwd:` from replies/forwards — we search anywhere in the subject).
    2. Body first non-blank non-quoted line startswith approve_keyword /
       reject_keyword.
    Otherwise None.
    """
    # Search anywhere in subject — replies prepend `Re: ` (or i18n variants
    # like `AW:`, `SV:`), forwards prepend `Fwd:`. `re.search` handles them
    # all without needing an anchor.
    subj_pat_approve = rf"\[?\b{re.escape(approve_keyword)}\b"
    subj_pat_reject = rf"\[?\b{re.escape(reject_keyword)}\b"
    if re.search(subj_pat_approve, subject or "", re.IGNORECASE):
        return "approve"
    if re.search(subj_pat_reject, subject or "", re.IGNORECASE):
        return "reject"
    for line in (body or "").splitlines():
        line = line.strip()
        if not line or line.startswith(">"):
            continue
        upper = line.upper()
        if upper.startswith(approve_keyword.upper()):
            return "approve"
        if upper.startswith(reject_keyword.upper()):
            return "reject"
        # Only inspect first meaningful line.
        break
    return None


def _classify_reply_option(subject: str, body: str, options: List[str]) -> Optional[str]:
    """Generalizes `_classify_reply` from a fixed approve/reject binary to N named
    `response_options` -- same match order and same `[OPTION ...]` subject-tagging
    convention, just scanned against every configured option instead of two fixed
    keywords. Returns the exact option string from `options` (not a transformed
    version of it) so a caller can match it back by equality.

    Match order (identical to `_classify_reply`): subject first (anywhere in the
    subject, so `Re: [SELL]`/`Fwd: [HOLD]` both match), then the body's first
    non-blank, non-quoted line (startswith, case-insensitive). If MORE THAN ONE
    option matches in the same pass, the reply is ambiguous -- returns None rather
    than silently picking one, same spirit as not guessing between approve/reject
    when a message matches neither cleanly.
    """
    subject = subject or ""
    subj_hits = [
        opt for opt in options
        if re.search(rf"\[?\b{re.escape(opt)}\b", subject, re.IGNORECASE)
    ]
    if len(subj_hits) == 1:
        return subj_hits[0]
    if len(subj_hits) > 1:
        return None  # ambiguous subject -- more than one configured option matched

    first_line = ""
    for line in (body or "").splitlines():
        line = line.strip()
        if not line or line.startswith(">"):
            continue
        first_line = line
        break
    if not first_line:
        return None
    upper = first_line.upper()
    body_hits = [opt for opt in options if upper.startswith(opt.upper())]
    if len(body_hits) == 1:
        return body_hits[0]
    return None  # zero or ambiguous (>1) body match


def _extract_sender_email(from_header: str) -> str:
    """Pull email out of `Name <foo@bar.com>` or return the raw string."""
    m = re.search(r"[\w\.\-\+]+@[\w\.\-]+\.\w+", from_header or "")
    return (m.group(0) if m else (from_header or "")).lower().strip()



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


class EmailApprovalGateComponent(dg.Component, dg.Model, dg.Resolvable):
    """Email-native HITL approval gate. Sends approval-request emails via
    SMTP and polls IMAP for replies from allowlisted approvers. Composes
    with `HumanApprovalGateComponent` — email side handles posting +
    reply polling + quorum; the existing gate consumes the resulting
    token unchanged.

    Emits one asset (`{asset_name}_posted`) + one sensor
    (`{asset_name}_watcher`). Every partition that hasn't been tokened
    yet is polled every `poll_interval_seconds`.
    """

    asset_name: str = Field(
        description="Base name. Emits `{asset_name}_posted` asset + `{asset_name}_watcher` sensor."
    )
    upstream_asset_key: Union[str, List[str]] = Field(
        description=(
            "Upstream asset whose text is emailed for approval. "
            "String (not AssetKey object); multi-part keys use slash notation."
        )
    )
    approval_dir: str = Field(
        description=(
            "Where to write the standard JSON approval token on quorum, and "
            "where the outbound message sidecar lives. Plain path or fsspec URI."
        )
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when approval_dir is a bucket of that kind. Default: the machine's own sign-in.")

    # SMTP (outbound)
    smtp_server: str = Field(description="SMTP host, e.g. `smtp.gmail.com`.")
    smtp_port: int = Field(default=587, description="SMTP port. 587=TLS, 465=SSL.")
    smtp_use_tls: bool = Field(default=True, description="Use STARTTLS after connect.")
    smtp_username_env_var: str = Field(
        description="Env var holding the SMTP username (usually the from-email). Required in both auth_mode values.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    smtp_password_env_var: Optional[str] = Field(
        default=None,
        description="auth_mode='basic' only -- env var holding the SMTP password (app password for Gmail; account password elsewhere).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    from_email: str = Field(
        description="`From:` address on the outbound approval request."
    )
    to_emails: List[str] = Field(
        description="Recipient emails. Everyone here gets the request."
    )
    cc_emails: Optional[List[str]] = Field(
        default=None,
        description="Optional CC list (typically escalation contacts or auditors).",
    )
    subject_template: Optional[str] = Field(
        default=None,
        description=(
            "Outbound Subject template. Placeholders: `{partition_key}`. "
            "Default: `[Dagster] Approval needed: {partition_key}`."
        ),
    )
    body_template: Optional[str] = Field(
        default=None,
        description=(
            "Outbound plain-text body template. Placeholders: "
            "`{upstream_text}` (truncated to 4000 chars), `{approve_keyword}`, "
            "`{reject_keyword}`, `{required_approvers}`, `{n_allowlisted}`, "
            "`{partition_key}`. Default explains how to reply."
        ),
    )

    # IMAP (inbound polling)
    imap_server: str = Field(description="IMAP host, e.g. `imap.gmail.com`.")
    imap_port: int = Field(default=993, description="IMAP port (993=SSL, 143=cleartext).")
    imap_use_ssl: bool = Field(default=True, description="Use IMAPS (SSL/TLS from connect).")
    imap_username_env_var: str = Field(
        description="Env var holding the IMAP username (often same as SMTP username). Required in both auth_mode values.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    imap_password_env_var: Optional[str] = Field(
        default=None,
        description="auth_mode='basic' only -- env var holding the IMAP password (often same as SMTP password).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    imap_mailbox: str = Field(
        default="INBOX",
        description="Mailbox to poll (folder name). Default `INBOX`.",
    )

    auth_mode: Literal["basic", "oauth2"] = Field(
        default="basic",
        description=(
            "'basic' (default): SMTP/IMAP login with smtp_password_env_var/imap_password_env_var "
            "(app password or account password). 'oauth2': Exchange Online / Office 365 modern auth -- "
            "authenticates both SMTP and IMAP via SASL XOAUTH2 using a delegated Azure AD token, for "
            "tenants that have disabled Basic Auth (Microsoft has been deprecating it for Exchange "
            "Online). Requires oauth_tenant_id_env_var/oauth_client_id_env_var/"
            "oauth_client_secret_env_var/oauth_refresh_token_env_var; smtp_password_env_var/"
            "imap_password_env_var are ignored. This keeps the existing IMAP/SMTP protocol (and this "
            "component's reply-correlation logic) unchanged -- only the login mechanism changes -- "
            "rather than rewriting around the Microsoft Graph mail API, whose message-matching "
            "semantics for an arbitrary reply are not equivalent. Gmail/Zoho/self-hosted mailboxes "
            "always use 'basic' (app passwords); 'oauth2' only applies to Exchange Online/Office 365."
        ),
    )
    oauth_tenant_id_env_var: Optional[str] = Field(
        default=None,
        description="auth_mode='oauth2' only -- env var holding the Azure AD tenant id.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    oauth_client_id_env_var: Optional[str] = Field(
        default=None,
        description="auth_mode='oauth2' only -- env var holding the Azure AD app registration's client id.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    oauth_client_secret_env_var: Optional[str] = Field(
        default=None,
        description="auth_mode='oauth2' only -- env var holding the Azure AD app registration's client secret.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    oauth_refresh_token_env_var: Optional[str] = Field(
        default=None,
        description=(
            "auth_mode='oauth2' only -- env var holding the INITIAL refresh token, captured via a "
            "one-time interactive consent (e.g. MSAL device-code flow) as the dedicated mailbox "
            "account. Azure AD can rotate the refresh token on any use; the rotated value is "
            "persisted to '<approval_dir>/.email_oauth_state.json' and preferred over this env var "
            "from then on."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    oauth_state_key: Optional[str] = Field(default=None, description="auth_mode='oauth2' only -- optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it. Mail needs a name of its own, not the one of a Teams connection.")

    approve_keyword: str = Field(
        default="APPROVE",
        description="Case-insensitive. Match in subject (`[APPROVE ...]`) or first body line. Ignored when `response_options` is set.",
    )
    reject_keyword: str = Field(
        default="REJECT",
        description="Case-insensitive. Match in subject (`[REJECT ...]`) or first body line. Ignored when `response_options` is set.",
    )
    response_options: Optional[List[str]] = Field(
        default=None,
        description=(
            "Optional branch-selection mode (a person picks which branch runs next): instead of a "
            "binary approve/reject, the responder picks ONE of these named options (>= 2 required) -- "
            "same matching convention as approve/reject (subject `[OPTION ...]`, or the reply's first "
            "body line starting with the option name, case-insensitive), scanned against every option "
            "here instead of two fixed keywords. The written token gains a `selected_option` field "
            "naming the exact chosen option; `approved` is still set for unchanged composition with "
            "`HumanApprovalGateComponent` (true iff the FIRST entry in this list was selected -- treat "
            "that entry as the 'positive'/default-branch option). A downstream pipeline branches on "
            "`selected_option` the same way `conditional_asset` branches today: read the token, then "
            "yield only the `AssetOut(is_required=False)` output matching the selected option so every "
            "dependent on the others skips. `approve_keyword`/`reject_keyword` are ignored in this "
            "mode. If replies from different approvers pick different options, each option accumulates "
            "its own quorum independently and whichever reaches `required_approvers` first wins (same "
            "race the binary approve/reject quorums already run)."
        ),
    )

    # Quorum + timeout (same shape as SlackApprovalGate)
    required_approvers: int = Field(
        default=1,
        description="How many allowlisted approvers must reply approve before the token is written.",
    )
    approver_allowlist: List[str] = Field(
        description=(
            "Email addresses allowed to vote. Replies from anyone else are ignored. "
            "Sender email is extracted from the `From:` header (case-insensitive)."
        ),
    )
    timeout_hours: Optional[float] = Field(
        default=None,
        description="Optional. If quorum isn't reached within this many hours, applies `on_timeout` policy.",
    )
    on_timeout: str = Field(
        default="escalate",
        description="`escalate` (default — CC escalation contact on a follow-up email, keep waiting) | `reject` (auto-reject) | `approve` (auto-approve — use with caution).",
    )
    escalate_email: Optional[str] = Field(
        default=None,
        description="Email address CC'd on the escalation follow-up. Only used when `on_timeout: escalate`.",
    )

    poll_interval_seconds: int = Field(
        default=60,
        description="Sensor cadence — how often to poll IMAP for new replies. 60s default; lower for demos, higher for shared corporate mailboxes with rate limits.",
    )

    # Catalog / governance
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    kinds: Optional[List[str]] = Field(
        default=None, description="Asset kinds. Default: ['human', 'approval', 'email']."
    )
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra tags.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    # Partitioning — must match upstream asset's partitions_def.
    partition_type: Optional[str] = Field(default=None)

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Any] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "sends ONE approval request covering the whole backfill range "
            "(the range's partition keys are joined into a single request/"
            "sidecar-state key, so one approve/reject decision applies to the "
            "entire range as a unit) rather than one request per partition. "
            "'multi_run' launches one run -- and one separate approval request "
            "-- per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _validate_auth_mode(self):
        if self.auth_mode == "basic":
            missing = [f for f in ("smtp_password_env_var", "imap_password_env_var") if not getattr(self, f)]
            if missing:
                raise ValueError(
                    f"EmailApprovalGateComponent: auth_mode='basic' requires {missing} to be set."
                )
        else:  # oauth2
            missing = [
                f for f in (
                    "oauth_tenant_id_env_var", "oauth_client_id_env_var",
                    "oauth_client_secret_env_var", "oauth_refresh_token_env_var",
                )
                if not getattr(self, f)
            ]
            if missing:
                raise ValueError(
                    f"EmailApprovalGateComponent: auth_mode='oauth2' requires {missing} to be set."
                )
        return self

    @model_validator(mode="after")
    def _validate_response_options(self):
        if self.response_options is not None and len(self.response_options) < 2:
            raise ValueError(
                f"EmailApprovalGateComponent: response_options needs >= 2 entries when set, "
                f"got {self.response_options!r}. A single option isn't a branch."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Email Approval Gate", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset_name = self.asset_name
        posted_asset_name = f"{asset_name}_posted"
        upstream_asset_key = self.upstream_asset_key
        approval_dir = self.approval_dir

        smtp_server = self.smtp_server
        smtp_port = self.smtp_port
        smtp_use_tls = self.smtp_use_tls
        smtp_user_env = self.smtp_username_env_var
        smtp_pass_env = self.smtp_password_env_var
        from_email = self.from_email
        to_emails = list(self.to_emails)
        cc_emails = list(self.cc_emails or [])

        imap_server = self.imap_server
        imap_port = self.imap_port
        imap_use_ssl = self.imap_use_ssl
        imap_user_env = self.imap_username_env_var
        imap_pass_env = self.imap_password_env_var
        imap_mailbox = self.imap_mailbox

        auth_mode = self.auth_mode
        oauth_tenant_env = self.oauth_tenant_id_env_var
        oauth_client_env = self.oauth_client_id_env_var
        oauth_secret_env = self.oauth_client_secret_env_var
        oauth_refresh_env = self.oauth_refresh_token_env_var
        oauth_state_key = self.oauth_state_key

        approve_keyword = self.approve_keyword
        reject_keyword = self.reject_keyword
        response_options = list(self.response_options) if self.response_options else None

        subject_template = self.subject_template or "[Dagster] Approval needed: {partition_key}"
        if response_options:
            _options_list = ", ".join(f"`{o}`" for o in response_options)
            body_template = self.body_template or (
                "A decision is requested for partition `{partition_key}`.\n\n"
                "--- Content ---\n{upstream_text}\n\n"
                "--- How to respond ---\n"
                f"Reply with ONE of these options on the first line (or in the subject "
                f"as `[OPTION]`): {_options_list}.\n\n"
                "Requires {required_approvers} of {n_allowlisted} allowlisted "
                "approvers to pick the SAME option.\n"
            )
        else:
            body_template = self.body_template or (
                "An approval is requested for partition `{partition_key}`.\n\n"
                "--- Content ---\n{upstream_text}\n\n"
                "--- How to respond ---\n"
                "Reply with `{approve_keyword}` on the first line (or in the subject "
                "as `[{approve_keyword}]`) to approve. Reply with `{reject_keyword}` "
                "to reject.\n\n"
                "Requires {required_approvers} of {n_allowlisted} allowlisted "
                "approvers.\n"
            )

        required_approvers = self.required_approvers
        approver_allowlist = [e.lower().strip() for e in self.approver_allowlist]
        if required_approvers > len(approver_allowlist):
            raise ValueError(
                f"required_approvers={required_approvers} > "
                f"len(approver_allowlist)={len(approver_allowlist)}. Impossible quorum."
            )
        timeout_hours = self.timeout_hours
        on_timeout = self.on_timeout
        if on_timeout not in ("escalate", "reject", "approve"):
            raise ValueError(f"on_timeout must be escalate|reject|approve; got {on_timeout!r}")
        escalate_email = self.escalate_email
        poll_interval_seconds = self.poll_interval_seconds

        kinds = self.kinds or ["human", "approval", "email"]
        tag_map = dict(self.tags or {})
        for k in kinds:
            tag_map[f"dagster/kind/{k}"] = ""

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,

    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            key=dg.AssetKey.from_user_string(posted_asset_name),
            description=self.description or f"Email approval request for {upstream_asset_key}",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(upstream_asset_key))},
        )
        def _posted_asset(context: dg.AssetExecutionContext, upstream):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            if context.has_partition_key:
                raw_key = context.partition_key
            elif context.has_partition_key_range:
                raw_key = ",".join(str(k) for k in context.partition_keys)
            else:
                raw_key = "default"
            safe_key = _safe_partition_key(raw_key)
            fs = _ApprovalFS(approval_dir)
            fs.mkdir()
            sidecar_path = fs.path(f"{safe_key}{_EMAIL_STATE_SUFFIX}")

            if fs.exists(sidecar_path):
                state = fs.read_json(sidecar_path)
                context.log.info(
                    f"[email_approval] partition {raw_key!r} already posted "
                    f"(message_id={state.get('message_id')}); not resending."
                )
                return state

            username = os.environ.get(smtp_user_env, "")
            if not username:
                raise RuntimeError(f"SMTP username not set: {smtp_user_env!r}=MISSING")
            password: Optional[str] = None
            access_token: Optional[str] = None
            if auth_mode == "oauth2":
                access_token = _get_email_oauth2_bearer(fs, oauth_tenant_env, oauth_client_env, oauth_secret_env, oauth_refresh_env, oauth_state_key)
            else:
                password = os.environ.get(smtp_pass_env, "")
                if not password:
                    raise RuntimeError(f"SMTP password not set: {smtp_pass_env!r}=MISSING")

            upstream_text = _extract_upstream_text(upstream)[:4000]
            subject = subject_template.format(partition_key=raw_key)
            body = body_template.format(
                upstream_text=upstream_text,
                approve_keyword=approve_keyword,
                reject_keyword=reject_keyword,
                required_approvers=required_approvers,
                n_allowlisted=len(approver_allowlist),
                partition_key=raw_key,
            )
            message_id = _make_message_id(from_email, safe_key)

            _send_email(
                smtp_server=smtp_server, smtp_port=smtp_port,
                username=username, password=password, use_tls=smtp_use_tls,
                from_email=from_email, to_emails=to_emails, cc_emails=cc_emails,
                subject=subject, body=body, message_id=message_id,
                access_token=access_token,
            )

            state = {
                "message_id": message_id,
                "subject": subject,
                "from_email": from_email,
                "to_emails": to_emails,
                "cc_emails": cc_emails,
                "partition_key": raw_key,
                "safe_partition_key": safe_key,
                "sent_at": _now_iso(),
                "required_approvers": required_approvers,
                "approver_allowlist": approver_allowlist,
                "approve_keyword": approve_keyword,
                "reject_keyword": reject_keyword,
                "response_options": response_options,
                "timeout_hours": timeout_hours,
                "on_timeout": on_timeout,
                "escalate_email": escalate_email,
                "imap_server": imap_server,
                "imap_port": imap_port,
                "imap_use_ssl": imap_use_ssl,
                "imap_user_env": imap_user_env,
                "imap_pass_env": imap_pass_env,
                "imap_mailbox": imap_mailbox,
                "smtp_server": smtp_server,
                "smtp_port": smtp_port,
                "smtp_use_tls": smtp_use_tls,
                "smtp_user_env": smtp_user_env,
                "smtp_pass_env": smtp_pass_env,
                "auth_mode": auth_mode,
                "oauth_tenant_env": oauth_tenant_env,
                "oauth_client_env": oauth_client_env,
                "oauth_secret_env": oauth_secret_env,
                "oauth_refresh_env": oauth_refresh_env,
                "approval_dir": fs.root,
                "escalated_at": None,
            }
            fs.write_json(sidecar_path, state)
            context.log.info(
                f"[email_approval] sent to {to_emails} for partition "
                f"{raw_key!r} (message_id={message_id})"
            )
            context.add_output_metadata({
                "smtp_server": smtp_server,
                "message_id": message_id,
                "to_emails": ",".join(to_emails),
                "sidecar_path": sidecar_path,
                "partition_key": raw_key,
                "required_approvers": required_approvers,
                "allowlisted": ",".join(approver_allowlist),
            })
            return state

        # ── Sensor ────────────────────────────────────────────────────
        sensor_name = f"{asset_name}_watcher"

        @dg.sensor(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            name=sensor_name,
            minimum_interval_seconds=poll_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING,
        )
        def _watcher(context: dg.SensorEvaluationContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            if oauth_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            fs = _ApprovalFS(approval_dir)
            if not fs.is_uri and not Path(fs.root).exists():
                return dg.SensorResult(skip_reason=f"approval_dir does not exist yet: {fs.root}")

            sidecars = fs.glob(f"*{_EMAIL_STATE_SUFFIX}")
            if not sidecars:
                return dg.SensorResult(skip_reason="no partitions posted yet")

            actions: List[str] = []
            for sidecar in sidecars:
                try:
                    state = fs.read_json(sidecar)
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"skipping malformed sidecar {sidecar}: {e}")
                    continue

                safe_key = state["safe_partition_key"]
                token_path = fs.path(f"{safe_key}.json")
                if fs.exists(token_path):
                    continue  # already resolved

                imap_user = os.environ.get(state["imap_user_env"], "")
                state_auth_mode = state.get("auth_mode", "basic")  # old sidecars predate auth_mode -> basic
                imap_pass: Optional[str] = None
                imap_access_token: Optional[str] = None
                if state_auth_mode == "oauth2":
                    try:
                        imap_access_token = _get_email_oauth2_bearer(
                            fs, state["oauth_tenant_env"], state["oauth_client_env"],
                            state["oauth_secret_env"], state["oauth_refresh_env"], oauth_state_key,
                        )
                    except Exception as e:  # noqa: BLE001
                        context.log.error(f"OAuth2 token fetch failed for {safe_key}: {e}. Skipping this tick.")
                        continue
                    if not imap_user:
                        context.log.error(f"IMAP username missing for {safe_key} ({state['imap_user_env']!r}); skipping this tick.")
                        continue
                else:
                    imap_pass = os.environ.get(state["imap_pass_env"], "")
                    if not imap_user or not imap_pass:
                        context.log.error(
                            f"IMAP creds missing for {safe_key} "
                            f"({state['imap_user_env']!r}/{state['imap_pass_env']!r}); "
                            f"skipping this tick."
                        )
                        continue

                # Scan mailbox for candidate replies. Binary mode tracks two named
                # buckets (approvers/rejecters, unchanged); response_options mode
                # tracks one bucket per configured option, keyed by the exact
                # option string, so N options can each accumulate their own quorum.
                options_mode = bool(state.get("response_options"))
                approvers: List[str] = []
                rejecters: List[str] = []
                option_votes: Dict[str, List[str]] = (
                    {opt: [] for opt in state["response_options"]} if options_mode else {}
                )
                try:
                    conn = _connect_imap(
                        imap_server=state["imap_server"],
                        imap_port=state["imap_port"],
                        username=imap_user, password=imap_pass,
                        use_ssl=state["imap_use_ssl"],
                        mailbox=state["imap_mailbox"],
                        access_token=imap_access_token,
                    )
                except Exception as e:  # noqa: BLE001
                    context.log.error(
                        f"IMAP connect/select failed for {safe_key}: {e}. Skipping this tick."
                    )
                    continue
                try:
                    orig_msgid = state["message_id"]
                    # Search: messages with In-Reply-To matching, OR subject
                    # containing the approve/reject keywords + partition key
                    # for older mail servers that don't index In-Reply-To.
                    typ, data = conn.uid(
                        "search", None,
                        "OR",
                        f'(HEADER In-Reply-To "{orig_msgid}")',
                        f'(HEADER References "{orig_msgid}")',
                    )
                    if typ != "OK":
                        context.log.warning(f"IMAP search failed for {safe_key}: {typ}")
                        continue
                    uids = (data[0].split() if data and data[0] else [])
                    for uid in uids:
                        typ, msg_data = conn.uid("fetch", uid, "(RFC822)")
                        if typ != "OK" or not msg_data:
                            continue
                        raw = msg_data[0][1] if isinstance(msg_data[0], tuple) else None
                        if not raw:
                            continue
                        msg = email.message_from_bytes(raw)
                        sender = _extract_sender_email(msg.get("From", ""))
                        if sender not in state["approver_allowlist"]:
                            continue
                        subject = msg.get("Subject", "")
                        body_text = _extract_body_text(msg)
                        if options_mode:
                            chosen = _classify_reply_option(subject, body_text, state["response_options"])
                            if chosen is not None and sender not in option_votes[chosen]:
                                option_votes[chosen].append(sender)
                        else:
                            classification = _classify_reply(
                                subject, body_text, safe_key,
                                state["approve_keyword"], state["reject_keyword"],
                            )
                            if classification == "approve" and sender not in approvers:
                                approvers.append(sender)
                            elif classification == "reject" and sender not in rejecters:
                                rejecters.append(sender)
                finally:
                    try:
                        conn.logout()
                    except Exception:  # noqa: BLE001
                        pass

                required = state["required_approvers"]
                token_body: Optional[Dict[str, Any]] = None
                if options_mode:
                    # First option (in configured order) to reach quorum wins --
                    # same first-past-the-post race the binary approve/reject
                    # buckets already run, generalized to N buckets.
                    for opt in state["response_options"]:
                        voters = option_votes[opt]
                        if len(voters) >= required:
                            token_body = {
                                "approved": opt == state["response_options"][0],
                                "selected_option": opt,
                                "approver": ",".join(voters),
                                "reason": f"Email quorum reached: {len(voters)}/{required} selected {opt!r}",
                                "timestamp": _now_iso(),
                                "source": "email_approval_gate",
                                "message_id": state["message_id"],
                            }
                            break
                elif len(approvers) >= required:
                    token_body = {
                        "approved": True,
                        "approver": ",".join(approvers),
                        "reason": f"Email quorum reached: {len(approvers)}/{required} approved",
                        "timestamp": _now_iso(),
                        "source": "email_approval_gate",
                        "message_id": state["message_id"],
                    }
                elif len(rejecters) >= required:
                    token_body = {
                        "approved": False,
                        "approver": ",".join(rejecters),
                        "reason": f"Email rejection quorum reached: {len(rejecters)}/{required} rejected",
                        "timestamp": _now_iso(),
                        "source": "email_approval_gate",
                        "message_id": state["message_id"],
                    }
                if token_body is None:
                    # Timeout check.
                    timeout = state.get("timeout_hours")
                    if timeout is not None:
                        sent = datetime.fromisoformat(state["sent_at"])
                        if datetime.now(timezone.utc) - sent > timedelta(hours=timeout):
                            on_to = state["on_timeout"]
                            if on_to == "reject":
                                token_body = {
                                    "approved": False,
                                    "approver": "timeout",
                                    "reason": f"Timed out after {timeout}h with no quorum; auto-rejected.",
                                    "timestamp": _now_iso(),
                                    "source": "email_approval_gate",
                                }
                            elif on_to == "approve":
                                token_body = {
                                    "approved": True,
                                    "approver": "timeout",
                                    "reason": f"Timed out after {timeout}h with no quorum; auto-approved (per policy).",
                                    "timestamp": _now_iso(),
                                    "source": "email_approval_gate",
                                }
                            elif (
                                on_to == "escalate"
                                and state.get("escalate_email")
                                and not state.get("escalated_at")
                            ):
                                # Send an escalation follow-up ONCE, keep waiting.
                                try:
                                    escalation_subject = f"[Dagster ESCALATION] Approval pending: {state['partition_key']}"
                                    _reply_hint = (
                                        "replying with one of: " + ", ".join(f"`{o}`" for o in state["response_options"])
                                        if options_mode else
                                        f"replying `{state['approve_keyword']}` / `{state['reject_keyword']}`"
                                    )
                                    escalation_body = (
                                        f"A decision on partition `{state['partition_key']}` "
                                        f"has been pending for {timeout}h. Please review "
                                        f"({_reply_hint} still works)."
                                    )
                                    smtp_u = os.environ.get(state["smtp_user_env"], "")
                                    smtp_p: Optional[str] = None
                                    smtp_access_token: Optional[str] = None
                                    if state_auth_mode == "oauth2":
                                        smtp_access_token = imap_access_token or _get_email_oauth2_bearer(
                                            fs, state["oauth_tenant_env"], state["oauth_client_env"],
                                            state["oauth_secret_env"], state["oauth_refresh_env"], oauth_state_key,
                                        )
                                    else:
                                        smtp_p = os.environ.get(state["smtp_pass_env"], "")
                                    _send_email(
                                        smtp_server=state["smtp_server"],
                                        smtp_port=state["smtp_port"],
                                        username=smtp_u, password=smtp_p,
                                        use_tls=state["smtp_use_tls"],
                                        from_email=state["from_email"],
                                        to_emails=state["to_emails"],
                                        cc_emails=[state["escalate_email"]],
                                        subject=escalation_subject,
                                        body=escalation_body,
                                        access_token=smtp_access_token,
                                        message_id=_make_message_id(
                                            state["from_email"], f"{safe_key}.esc"
                                        ),
                                    )
                                    state["escalated_at"] = _now_iso()
                                    fs.write_json(sidecar, state)
                                    actions.append(f"{safe_key}: escalated")
                                except Exception as e:  # noqa: BLE001
                                    context.log.warning(f"escalation send failed for {safe_key}: {e}")

                if token_body is not None:
                    fs.write_json(token_path, token_body)
                    actions.append(f"{safe_key}: wrote token ({'approved' if token_body['approved'] else 'rejected'})")

            if not actions:
                return dg.SensorResult(skip_reason=f"polled {len(sidecars)} partition(s); no quorum changes")
            return dg.SensorResult(skip_reason="; ".join(actions))

        return dg.Definitions(assets=[_posted_asset], sensors=[_watcher])
