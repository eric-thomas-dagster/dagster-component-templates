"""Xero Resource.

Wraps the Xero Accounting API (`https://api.xero.com/api.xro/2.0/...`).

Auth: OAuth 2.0 refresh-token flow -- `POST https://identity.xero.com/connect/token`
with `grant_type=refresh_token`, `client_id` + `client_secret` + `refresh_token`
in the form body (Xero does NOT use HTTP Basic for this call -- client_id/
client_secret are posted as regular form fields, unlike QuickBooks/Zuora).

Xero is multi-tenant per OAuth2 app connection: a single access token can be
authorized against multiple orgs ("tenants"), and every API call must carry
an `Xero-tenant-id` header identifying which one. The tenant id is NOT the
access token's `sub` claim -- it's discovered via a dedicated endpoint,
`GET https://api.xero.com/connections`, which returns the list of tenants
the current token is authorized for. This resource discovers the first
connected tenant automatically (caching it), or an explicit `tenant_id` may
be supplied to skip discovery (recommended when more than one tenant is
connected to the same app, since discovery order is otherwise undefined).

Xero replaces the refresh token at every renewal, and drops one that goes unused for 60 days. Set
`state_key` to keep the newest one in Dagster's defs state storage, so the connection keeps working
from run to run.
"""
import os
import time
from typing import Any, Optional

import dagster as dg
from pydantic import Field

_TOKEN_URL = "https://identity.xero.com/connect/token"
_CONNECTIONS_URL = "https://api.xero.com/connections"
_API_BASE = "https://api.xero.com/api.xro/2.0"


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


class XeroResource(dg.ConfigurableResource):
    """Xero Accounting API client wrapper. OAuth2 refresh-token flow;
    every request is scoped to an `Xero-tenant-id` header."""

    client_id_env_var: str = Field(description="Env var with OAuth2 Client ID", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(description="Env var with OAuth2 Client Secret", json_schema_extra={"ui:widget": "env_var"})
    refresh_token_env_var: str = Field(description="Env var with OAuth2 Refresh Token", json_schema_extra={"ui:widget": "env_var"})
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. Xero replaces the refresh token at every renewal, and drops one that goes unused for 60 days. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    tenant_id: Optional[str] = Field(
        default=None,
        description=(
            "Xero tenant (org) id. If unset, auto-discovered via "
            "GET /connections (uses the first connected tenant -- set "
            "explicitly if your app is connected to more than one org)."
        ),
    )

    _token_cache: dict = {}
    _tenant_id_cache: dict = {}

    def _get_access_token(self) -> str:
        import requests

        cache_key = self.refresh_token_env_var
        cache = self._token_cache.get(cache_key) or {}
        if cache.get("expires", 0) > time.time() + 60:
            return cache["token"]

        client_id = os.environ.get(self.client_id_env_var)
        client_secret = os.environ.get(self.client_secret_env_var)
        refresh_token = os.environ.get(self.refresh_token_env_var)
        if not all([client_id, client_secret, refresh_token or self.state_key]):
            raise RuntimeError("Missing Xero OAuth2 env vars")

        def _ask(newest):
            resp = requests.post(
                _TOKEN_URL,
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": newest,
                    "client_id": client_id,
                    "client_secret": client_secret,
                },
                headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
                timeout=30,
            )
            resp.raise_for_status()
            return resp.json()

        data = _stay_signed_in(_ask, refresh_token, self.state_key, how={
            "token_endpoint": _TOKEN_URL, "auth": "form", "client_id": client_id, "client_secret_env_var": self.client_secret_env_var,
        })
        token = data["access_token"]
        self._token_cache[cache_key] = {
            "token": token,
            "expires": time.time() + data.get("expires_in", 1800),
        }
        return token

    def _get_tenant_id(self, token: str) -> str:
        import requests

        if self.tenant_id:
            return self.tenant_id

        cache_key = self.refresh_token_env_var
        cached = self._tenant_id_cache.get(cache_key)
        if cached:
            return cached

        resp = requests.get(
            _CONNECTIONS_URL,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=30,
        )
        resp.raise_for_status()
        connections = resp.json() or []
        if not connections:
            raise RuntimeError(
                "Xero /connections returned no authorized tenants for this token."
            )
        discovered = connections[0]["tenantId"]
        self._tenant_id_cache[cache_key] = discovered
        return discovered

    def request(
        self,
        method: str,
        path: str,
        json_body: Optional[dict] = None,
        params: Optional[dict] = None,
    ) -> Any:
        import requests

        token = self._get_access_token()
        tenant_id = self._get_tenant_id(token)
        url = f"{_API_BASE}/{path.lstrip('/')}"
        resp = requests.request(
            method,
            url,
            json=json_body,
            params=params,
            headers={
                "Authorization": f"Bearer {token}",
                "Xero-tenant-id": tenant_id,
                "Accept": "application/json",
                "Content-Type": "application/json",
            },
            timeout=60,
        )
        resp.raise_for_status()
        if not resp.content:
            return {}
        return resp.json()


class XeroResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a XeroResource for use by other components."""

    resource_key: str = Field(default="xero", description="Dagster resource key")
    client_id_env_var: str = Field(description="Env var with OAuth2 Client ID", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(description="Env var with OAuth2 Client Secret", json_schema_extra={"ui:widget": "env_var"})
    refresh_token_env_var: str = Field(description="Env var with OAuth2 Refresh Token", json_schema_extra={"ui:widget": "env_var"})
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. Xero replaces the refresh token at every renewal, and drops one that goes unused for 60 days. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    tenant_id: Optional[str] = Field(
        default=None,
        description="Xero tenant (org) id. If unset, auto-discovered via GET /connections.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Xero Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(resources={self.resource_key: XeroResource(
            client_id_env_var=self.client_id_env_var,
            client_secret_env_var=self.client_secret_env_var,
            refresh_token_env_var=self.refresh_token_env_var,
            state_key=self.state_key,
            tenant_id=self.tenant_id,
        )})
