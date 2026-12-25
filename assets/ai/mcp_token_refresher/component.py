"""McpTokenRefresherComponent -- the ONE thing that refreshes a hosted-MCP OAuth token stored via
`token_store='state'` and writes a new version to Dagster's own `defs_state_storage`.

Everything else (`HostedMcpServerComponent`'s `build_defs`/stdio subprocess, or any asset reading
a state-backed token directly) only ever reads the latest version and uses the access token as
given -- it never refreshes. This is deliberate, not a missing feature: a hosted-MCP server's
refresh token is typically REPLACED on every refresh (a stale copy held elsewhere dies after
first use), and `defs_state_storage`'s own `set_latest_version` is last-writer-wins -- two
processes refreshing the same key at once would invalidate each other's result.

Emits a plain `@dg.job` (an `@dg.op`), not an asset: a token refresh has no durable data product
or catalog lineage worth tracking -- it's a side-effecting maintenance action, the same shape as
this repo's other op/job-based maintenance components (e.g. `warm_scheduled_job`), not an
asset-reconciliation one. Set `cron_schedule` (an inline field here, not the usual "pair with
`CronScheduleComponent`" convention -- that component only targets asset selections, not plain
jobs) to a cadence comfortably inside the access token's own lifetime (commonly ~1-8h); the
emitted schedule defaults to RUNNING (unlike most schedules in this repo), since an un-started
refresher silently defeats this component's entire purpose.

**It also keeps an idle connection signed in.** Connections and ingestions with a `state_key` (Xero,
QuickBooks, Outreach, Etsy, ...) renew by themselves whenever they run, but a service drops a refresh
token that goes unused for long enough (14 days at Outreach, 60 at Xero). Point this at the same
`state_key` on a weekly schedule when the pipeline runs less often than that. Those may renew at the
same time as this job: they take turns.

**No portable way to prune old versions** -- checked, not assumed: Dagster's `DefsStateStorage`
interface has no generic list-versions/delete-version method for a key (confirmed from the
abstract base class's own docstring on `set_latest_version`: "Stored bytes for prior versions
are not cleaned up by this call; backends that care about orphan cleanup should handle it
out-of-band."). Configure a lifecycle/retention policy at the storage backend itself (e.g. an S3
bucket lifecycle rule under the `__state__/<key>/` prefix) if you need this -- this component
cannot portably do it itself.

**This is a secret with the same blast radius as the refresh token.** The stored blob grants
everything the signed-in person can see on the target MCP server. Your `defs_state_storage`'s
own backend needs the same access control you'd give any other secret store. Dagster's own
`UPathDefsStateStorage` explicitly does not support a LOCAL FILESYSTEM `base_path` when state is
read from a different process than wrote it (confirmed: it raises a clear error naming this
exact case) -- use a real remote blob backend (`s3://`, `gs://`, `azure://`, `abfs://`) if the
refresher and the components reading this key might ever run in different processes/machines,
which is the normal case in any real deployment.
"""
import os
import time
from typing import Any, Dict, Literal, Optional

import dagster as dg
from pydantic import Field


# BEGIN mcp state token store (inlined per component; keep copies identical — see tests/test_mcp_state_token_store_drift.py)
def _read_mcp_state_token_blob(state_key: str) -> Dict[str, Any]:
    """Reads the current {access_token, expires_at, refresh_token, client_id, client_secret,
    token_endpoint} blob for state_key from the Dagster instance's configured
    defs_state_storage. Only ever called from build_defs (component load time) or a refresher's
    own run body -- never from the stdio subprocess itself, which gets a resolved access token
    baked into its env instead (see token_store='state' in the module docstring)."""
    from dagster._core.storage.defs_state.base import DefsStateStorage

    storage = DefsStateStorage.get()
    if storage is None:
        raise RuntimeError(
            "token_store='state' requires a defs_state_storage configured on this Dagster "
            "instance (dagster.yaml's defs_state_storage: section) -- none is configured here."
        )
    version = storage.get_latest_version(state_key)
    if version is None:
        raise RuntimeError(
            f"No token found in defs_state_storage for state_key={state_key!r}. Sign in first: "
            f"python -m dagster_community_components.resources.mcp_oauth_login --url <mcp url> "
            f"--state-key {state_key!r}"
        )
    import json as _json
    import tempfile as _tempfile
    from pathlib import Path as _Path

    with _tempfile.TemporaryDirectory() as tmp_dir:
        path = _Path(tmp_dir) / "blob.json"
        storage.download_state_to_path(state_key, version, path)
        return _json.loads(path.read_text(encoding="utf-8"))


def _write_mcp_state_token_blob(state_key: str, blob: Dict[str, Any]) -> None:
    """The ONE place this should ever be called from -- a scheduled refresher
    (McpTokenRefresherComponent), per this component family's 'one writer' contract (everything
    else only reads the latest version). upload_state_from_path also sets the latest-version
    pointer (confirmed against Dagster's own UPathDefsStateStorage implementation -- it calls
    set_latest_version itself after writing the blob)."""
    from dagster._core.storage.defs_state.base import DefsStateStorage

    storage = DefsStateStorage.get()
    if storage is None:
        raise RuntimeError(
            "token_store='state' requires a defs_state_storage configured on this Dagster "
            "instance (dagster.yaml's defs_state_storage: section) -- none is configured here."
        )
    import json as _json
    import tempfile as _tempfile
    import uuid as _uuid
    from pathlib import Path as _Path

    with _tempfile.TemporaryDirectory() as tmp_dir:
        path = _Path(tmp_dir) / "blob.json"
        path.write_text(_json.dumps(blob), encoding="utf-8")
        storage.upload_state_from_path(state_key, version=str(_uuid.uuid4()), path=path)
# END mcp state token store


def _refresh_token_blob(blob: Dict[str, Any], state_key: str) -> Dict[str, Any]:
    """Performs the refresh_token grant against blob['token_endpoint'] and returns a NEW blob
    (same shape, access_token/refresh_token/expires_at updated). Raises dg.Failure with a clear
    'sign in again' message on a rejected refresh token -- never a raw HTTP/auth exception."""
    import requests

    refresh_token = blob.get("refresh_token")
    if not refresh_token:
        raise dg.Failure(
            description=(
                f"No refresh_token stored for state_key={state_key!r} -- sign in again: "
                f"python -m dagster_community_components.resources.mcp_oauth_login --url <mcp "
                f"url> --state-key {state_key!r}"
            ),
        )
    token_endpoint = blob.get("token_endpoint")
    if not token_endpoint:
        raise dg.Failure(description=f"No token_endpoint stored for state_key={state_key!r} -- sign in again.")

    resp = requests.post(
        token_endpoint,
        data={
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": blob.get("client_id"),
            "client_secret": blob.get("client_secret") or "",
        },
        headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
        timeout=30,
    )
    if resp.status_code in (400, 401):
        raise dg.Failure(
            description=(
                f"Refresh token for state_key={state_key!r} was rejected (HTTP "
                f"{resp.status_code}). Sign in again: python -m "
                f"dagster_community_components.resources.mcp_oauth_login --url <mcp url> "
                f"--state-key {state_key!r}"
            ),
        )
    resp.raise_for_status()
    data = resp.json()
    return {
        **blob,
        "access_token": data["access_token"],
        "refresh_token": data.get("refresh_token") or refresh_token,
        "expires_at": time.time() + data.get("expires_in", 3600),
    }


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


def _renew_kept_sign_in(blob: Dict[str, Any], state_key: str, secret_env_var: Optional[str], log) -> Dict[str, Any]:
    """Renews a sign-in that a connection or ingestion keeps under its own `state_key`. What it takes was kept with it,
    except the client secret, which is read from the environment variable named there or in this component."""
    import requests

    how = blob["how"]
    secret_env_var = secret_env_var or how.get("client_secret_env_var")
    secret = os.environ.get(secret_env_var) if secret_env_var else None
    if (secret_env_var or how.get("needs_secret")) and not secret:
        raise dg.Failure(description=(
            f"Renewing state_key={state_key!r} needs the client secret: "
            + (f"{secret_env_var} isn't set here." if secret_env_var else "set client_secret_env_var on this component.")
        ))
    if how.get("more_settings"):
        raise dg.Failure(description=(
            f"The sign-in under state_key={state_key!r} is renewed with extra_form_params ({', '.join(how['more_settings'])}), "
            "which are not kept. Schedule a step that uses the connection instead of this job."
        ))

    def _ask(newest):
        basic = how.get("auth") == "basic"
        resp = requests.post(
            how["token_endpoint"],
            data={"grant_type": "refresh_token", "refresh_token": newest, **(how.get("extra") or {}),
                  **({} if basic else {"client_id": how.get("client_id"), **({"client_secret": secret} if secret else {})})},
            auth=(how.get("client_id") or "", secret or "") if basic else None,
            headers={"Accept": "application/json"},
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()

    try:
        return _stay_signed_in(_ask, None, state_key, log=log, force=True)
    except RuntimeError as e:
        raise dg.Failure(description=str(e)) from e


class McpTokenRefresherComponent(dg.Component, dg.Model, dg.Resolvable):
    """The one writer for a `token_store='state'` hosted-MCP OAuth token: refreshes via the
    stored refresh_token and uploads a new version to `defs_state_storage`. Emits a plain job
    (not an asset -- see module docstring for why) with an optional inline `cron_schedule`
    firing every few hours -- see module docstring for why this must be the ONLY thing
    refreshing this `state_key`."""

    job_name: str = Field(description="Dagster job name for the refresher.")
    state_key: str = Field(description="The defs_state_storage key to refresh: the state_key of a connection or ingestion that keeps its sign-in, or for a hosted MCP server the --state-key used at sign-in (mcp_oauth_login) and the consuming component's own state_key (e.g. HostedMcpServerComponent).")
    client_secret_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable with the client secret. Only for a connection's kept sign-in whose step has the secret itself instead of a variable's name.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Optional cron expression (e.g. '0 */4 * * *' for every 4 hours). When set, a "
            "ScheduleDefinition fires this job on this cadence -- pick something comfortably "
            "inside the access token's own lifetime (commonly ~1-8h). Leave unset to trigger "
            "this job some other way (your own schedule/sensor)."
        ),
    )
    default_status: Literal["running", "stopped"] = Field(
        default="running",
        description=(
            "Status of the emitted schedule (cron_schedule only). Defaults to 'running', unlike "
            "most schedules in this repo -- an un-started refresher silently defeats this "
            "component's entire purpose (the token just expires with nothing catching it), "
            "unlike a stopped informational/optional schedule elsewhere."
        ),
    )
    only_in_dagster_plus: bool = Field(
        default=False,
        description=(
            "Start the schedule only in a full Dagster+ deployment. Locally and in branch deployments "
            "it stays off: two copies renewing the same sign-in would end each other's."
        ),
    )
    description: Optional[str] = Field(default=None, description="Job description.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="MCP Token Refresher", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        state_key = self.state_key
        secret_env_var = self.client_secret_env_var

        @dg.op(
            name=f"{self.job_name}_op",
            description=self.description or f"Refreshes the hosted-MCP OAuth token stored under state_key={state_key!r} -- the ONE writer for this key.",
        )
        def _refresh_op(context: dg.OpExecutionContext) -> None:
            try:
                blob = _read_mcp_state_token_blob(state_key)
            except RuntimeError as e:
                raise dg.Failure(description=f"{e} If a connection or ingestion keeps its sign-in here, run a step that uses it once first.") from e
            if blob.get("how"):
                _renew_kept_sign_in(blob, state_key, secret_env_var, context.log)
                context.log.info(f"Renewed the sign-in kept under state_key={state_key!r}.")
                return
            old_expires_at = blob.get("expires_at")
            new_blob = _refresh_token_blob(blob, state_key)
            _write_mcp_state_token_blob(state_key, new_blob)
            context.log.info(
                f"Refreshed token for state_key={state_key!r}; new expiry in "
                f"{new_blob['expires_at'] - time.time():.0f}s (old_expires_at={old_expires_at})."
            )

        @dg.job(name=self.job_name, description=self.description)
        def _refresh_job():
            _refresh_op()

        running = self.default_status == "running"
        if self.only_in_dagster_plus:
            running = running and bool(os.environ.get("DAGSTER_CLOUD_DEPLOYMENT_NAME")) and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT", "0") != "1"
        schedules = []
        if self.cron_schedule:
            schedules.append(dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                job=_refresh_job,
                cron_schedule=self.cron_schedule,
                default_status=dg.DefaultScheduleStatus.RUNNING if running else dg.DefaultScheduleStatus.STOPPED,
            ))

        return dg.Definitions(jobs=[_refresh_job], schedules=schedules)

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
