"""QuickBooks Online Resource.

Wraps the QuickBooks Online Accounting API (`v3/company/<realmId>/...`).
Auth: OAuth 2.0 refresh-token flow. Every request additionally requires
the `realm_id` (QuickBooks' name for the company/tenant id returned during
the OAuth authorization callback) as a URL path segment -- there is no
account-wide endpoint, every call is scoped to one company.

Token refresh: `POST https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer`
with `grant_type=refresh_token`, Basic-Auth'd with `client_id:client_secret`.

Intuit replaces the refresh token as it is used. Set `state_key` to keep the newest one in Dagster's
defs state storage, so the connection keeps working from run to run.
"""
import os
import time
from typing import Any, Optional

import dagster as dg
from pydantic import Field

_TOKEN_URL = "https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer"
_API_BASE = "https://quickbooks.api.intuit.com/v3/company"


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


class QuickBooksResource(dg.ConfigurableResource):
    """QuickBooks Online Accounting API client wrapper. OAuth2
    refresh-token flow; every request is scoped to `realm_id`."""

    realm_id: str = Field(description="QuickBooks company/tenant id (realmId).")
    client_id_env_var: str = Field(description="Env var with OAuth2 Client ID", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(description="Env var with OAuth2 Client Secret", json_schema_extra={"ui:widget": "env_var"})
    refresh_token_env_var: str = Field(description="Env var with OAuth2 Refresh Token", json_schema_extra={"ui:widget": "env_var"})
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. QuickBooks replaces the refresh token as it is used, and drops one that goes unused for 100 days. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    minor_version: int = Field(
        default=75,
        description="QuickBooks API minor version (appended to every request).",
    )

    _token_cache: dict = {}

    def _get_access_token(self) -> str:
        import requests

        cache = self._token_cache.get(self.realm_id) or {}
        if cache.get("expires", 0) > time.time() + 60:
            return cache["token"]

        client_id = os.environ.get(self.client_id_env_var)
        client_secret = os.environ.get(self.client_secret_env_var)
        refresh_token = os.environ.get(self.refresh_token_env_var)
        if not all([client_id, client_secret, refresh_token or self.state_key]):
            raise RuntimeError("Missing QuickBooks OAuth2 env vars")

        def _ask(newest):
            resp = requests.post(
                _TOKEN_URL,
                data={"grant_type": "refresh_token", "refresh_token": newest},
                auth=(client_id, client_secret),
                headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
                timeout=30,
            )
            resp.raise_for_status()
            return resp.json()

        data = _stay_signed_in(_ask, refresh_token, self.state_key, how={
            "token_endpoint": _TOKEN_URL, "auth": "basic", "client_id": client_id, "client_secret_env_var": self.client_secret_env_var,
        })
        token = data["access_token"]
        self._token_cache[self.realm_id] = {
            "token": token,
            "expires": time.time() + data.get("expires_in", 3600),
        }
        return token

    def request(
        self,
        method: str,
        path: str,
        json_body: Optional[dict] = None,
        params: Optional[dict] = None,
    ) -> dict:
        import requests

        token = self._get_access_token()
        url = f"{_API_BASE}/{self.realm_id}/{path.lstrip('/')}"
        all_params = dict(params or {})
        all_params.setdefault("minorversion", self.minor_version)
        resp = requests.request(
            method,
            url,
            json=json_body,
            params=all_params,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "Content-Type": "application/json",
            },
            timeout=60,
        )
        resp.raise_for_status()
        return resp.json()

    def query(self, query_str: str) -> dict:
        """Run a QBO SQL-like query, e.g. `SELECT * FROM Customer WHERE
        DisplayName = 'Acme Co'`. Returns the raw QueryResponse envelope."""
        return self.request("GET", "query", params={"query": query_str})


class QuickBooksResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a QuickBooksResource for use by other components."""

    resource_key: str = Field(default="quickbooks", description="Dagster resource key")
    realm_id: str = Field(description="QuickBooks company/tenant id (realmId).")
    client_id_env_var: str = Field(description="Env var with OAuth2 Client ID", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(description="Env var with OAuth2 Client Secret", json_schema_extra={"ui:widget": "env_var"})
    refresh_token_env_var: str = Field(description="Env var with OAuth2 Refresh Token", json_schema_extra={"ui:widget": "env_var"})
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. QuickBooks replaces the refresh token as it is used, and drops one that goes unused for 100 days. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    minor_version: int = Field(default=75, description="QuickBooks API minor version.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Quick Books Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(resources={self.resource_key: QuickBooksResource(
            realm_id=self.realm_id,
            client_id_env_var=self.client_id_env_var,
            client_secret_env_var=self.client_secret_env_var,
            refresh_token_env_var=self.refresh_token_env_var,
            state_key=self.state_key,
            minor_version=self.minor_version,
        )})
