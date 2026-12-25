"""Outreach Resource.

Wraps Outreach's REST API (https://api.outreach.io/api/v2), which is
JSON:API-shaped (`data`/`attributes`/`relationships`, `links.next` cursor
pagination).

Auth: standard OAuth2 refresh_token grant (NOT Outreach's newer "S2S" app
flow, which requires an RSA keypair + app install and is meant for
marketplace apps, not a single-org server-side Dagster pipeline). A
one-time authorization-code exchange (done once, outside this resource,
e.g. via Outreach's OAuth playground or a short script) produces the
initial refresh_token; after that, this resource refreshes automatically.

Token endpoint: POST https://api.outreach.io/oauth/token
  grant_type=refresh_token, client_id, client_secret, refresh_token

Gotcha: Outreach ROTATES the refresh_token on every exchange -- the
response's `refresh_token` is not the same one you sent, and the old one
stops working after a while. Refresh tokens are valid for 14 days. Set `state_key`
to keep the newest one in Dagster's defs state storage, so the connection keeps
working from run to run; without it the newest one is remembered only until the
process ends.
"""
import os
import time
from typing import Optional

import dagster as dg
from pydantic import Field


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


class OutreachResource(dg.ConfigurableResource):
    """Outreach REST API client wrapper (OAuth2 refresh_token grant)."""

    client_id_env_var: str = Field(description="Env var holding the Outreach OAuth Client ID", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(description="Env var holding the Outreach OAuth Client Secret", json_schema_extra={"ui:widget": "env_var"})
    refresh_token_env_var: str = Field(
        description="Env var holding the initial OAuth refresh token (obtained once via the authorization_code grant)",
        json_schema_extra={"ui:widget": "env_var"},
    )
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. Outreach replaces the refresh token at every renewal, and drops one that goes unused for 14 days. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    base_url: str = Field(
        default="https://api.outreach.io/api/v2",
        description="Outreach API base URL",
    )
    token_url: str = Field(
        default="https://api.outreach.io/oauth/token",
        description="Outreach OAuth token endpoint",
    )

    _token_cache: dict = {}

    def _get_access_token(self) -> str:
        import requests

        cache_key = self.client_id_env_var
        cache = OutreachResource._token_cache.get(cache_key) or {}
        if cache.get("expires", 0) > time.time() + 60:
            return cache["access_token"]

        client_id = os.environ.get(self.client_id_env_var)
        client_secret = os.environ.get(self.client_secret_env_var)
        refresh_token = os.environ.get(self.refresh_token_env_var)
        if not all([client_id, client_secret, refresh_token or self.state_key]):
            raise RuntimeError(
                "Missing Outreach OAuth env vars (client_id/client_secret/refresh_token)"
            )

        def _ask(newest):
            resp = requests.post(
                self.token_url,
                data={
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "grant_type": "refresh_token",
                    "refresh_token": newest,
                },
                timeout=30,
            )
            resp.raise_for_status()
            return resp.json()

        data = _stay_signed_in(_ask, refresh_token, self.state_key, how={
            "token_endpoint": self.token_url, "auth": "form", "client_id": client_id, "client_secret_env_var": self.client_secret_env_var,
        })
        OutreachResource._token_cache[cache_key] = {
            "access_token": data["access_token"],
            # Refresh a little early (60s) rather than racing expiry.
            "expires": time.time() + data.get("expires_in", 7200) - 60,
        }
        return data["access_token"]

    def get(self, path: str, params: Optional[dict] = None) -> dict:
        """GET a path (relative to base_url) or a full URL (e.g. a JSON:API
        `links.next` cursor URL, which already carries its own querystring)."""
        import requests

        url = path if path.startswith("http") else f"{self.base_url.rstrip('/')}/{path.lstrip('/')}"
        token = self._get_access_token()
        resp = requests.get(
            url,
            params=params,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/vnd.api+json",
                "Accept": "application/vnd.api+json",
            },
            timeout=60,
        )
        resp.raise_for_status()
        return resp.json()


class OutreachResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an OutreachResource for use by other components."""

    resource_key: str = Field(
        default="outreach_resource",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    client_id_env_var: str = Field(
        default="OUTREACH_CLIENT_ID",
        description="Env var holding the Outreach OAuth Client ID",
        json_schema_extra={"ui:widget": "env_var"},
    )
    client_secret_env_var: str = Field(
        default="OUTREACH_CLIENT_SECRET",
        description="Env var holding the Outreach OAuth Client Secret",
        json_schema_extra={"ui:widget": "env_var"},
    )
    refresh_token_env_var: str = Field(
        default="OUTREACH_REFRESH_TOKEN",
        description="Env var holding the initial OAuth refresh token",
        json_schema_extra={"ui:widget": "env_var"},
    )
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. Outreach replaces the refresh token at every renewal, and drops one that goes unused for 14 days. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    base_url: str = Field(
        default="https://api.outreach.io/api/v2",
        description="Outreach API base URL",
    )
    token_url: str = Field(
        default="https://api.outreach.io/oauth/token",
        description="Outreach OAuth token endpoint",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Outreach Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = OutreachResource(
            client_id_env_var=self.client_id_env_var,
            client_secret_env_var=self.client_secret_env_var,
            refresh_token_env_var=self.refresh_token_env_var,
            state_key=self.state_key,
            base_url=self.base_url,
            token_url=self.token_url,
        )
        return dg.Definitions(resources={self.resource_key: resource})
