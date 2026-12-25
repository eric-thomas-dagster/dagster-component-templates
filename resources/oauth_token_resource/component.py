"""OAuth Token Resource.

Headless-friendly OAuth 2.0 token manager. Mints and caches access tokens for
machine-to-machine workflows. Supports the three grant types you actually see
in enterprise:

1. **client_credentials** — pure M2M. Easiest to operate headless. Used by Ariba,
   Microsoft Graph (app permissions), most SAP cloud APIs designed for service-
   to-service.

2. **refresh_token** — user does OAuth dance ONCE on a laptop, captures the
   refresh token, drops it in a secret manager. Pipeline mints short-lived
   access tokens from it. Used by Concur, Salesforce, Gmail, many SaaS.

   The gotcha: many providers ROTATE the refresh token on each refresh — i.e.
   each call returns a NEW refresh token, and you must persist it back somewhere
   reachable for the next run. Set `state_key` and the newest one is kept in
   Dagster's own defs state storage. To put it in your secret store as well or
   instead, use a command (see `refresh_writeback_command_env_var`).

3. **password** (Resource Owner Password Credentials) — username + password.
   Deprecated by most providers but still found on older SAP systems. Avoid if
   you can; useful only for legacy.

Token caching: the access_token is held in memory on the resource for the
duration of a Dagster run. If the token expires mid-run, the resource refreshes
automatically (using whichever grant is configured) and updates its cache.

NO interactive prompts. If credentials are missing or invalid, it raises — no
fallback to a browser flow.
"""

import os
import subprocess
import time
from typing import Any, Optional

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


class OAuthTokenResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Headless OAuth 2.0 token resource.

    Example — Ariba (client_credentials):

        ```yaml
        type: dagster_community_components.OAuthTokenResourceComponent
        attributes:
          resource_key: ariba_token
          token_endpoint: https://api.ariba.com/v2/oauth/token
          grant_type: client_credentials
          client_id_env_var: ARIBA_CLIENT_ID
          client_secret_env_var: ARIBA_CLIENT_SECRET
          scope: "OperationalReporting"
        ```

    Example — Concur (refresh_token, with rotation):

        ```yaml
        type: dagster_community_components.OAuthTokenResourceComponent
        attributes:
          resource_key: concur_token
          token_endpoint: https://us.api.concursolutions.com/oauth2/v0/token
          grant_type: refresh_token
          client_id_env_var: CONCUR_CLIENT_ID
          client_secret_env_var: CONCUR_CLIENT_SECRET
          refresh_token_env_var: CONCUR_REFRESH_TOKEN
          # Concur rotates refresh tokens — persist the new one back to AWS SM:
          refresh_writeback_command_env_var: CONCUR_TOKEN_WRITEBACK_CMD
          # In your env: export CONCUR_TOKEN_WRITEBACK_CMD='aws secretsmanager update-secret --secret-id concur/refresh_token --secret-string {token}'
        ```
    """

    resource_key: str = Field(default="oauth_token", description="Dagster resource key")

    token_endpoint: str = Field(description="OAuth token URL (e.g. https://api.ariba.com/v2/oauth/token)")
    grant_type: str = Field(
        default="client_credentials",
        description="'client_credentials' | 'refresh_token' | 'password'",
    )

    # --- Credentials (env-var only — headless) -----------------------------

    client_id_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, json_schema_extra={"ui:widget": "env_var"})

    refresh_token_env_var: Optional[str] = Field(
        default=None, description="grant_type=refresh_token",
        json_schema_extra={"ui:widget": "env_var"},
    )
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. Needed when the service replaces the refresh token at each renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    username_env_var: Optional[str] = Field(default=None, description="grant_type=password", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="grant_type=password", json_schema_extra={"ui:widget": "env_var"})

    # --- Refresh token rotation: your own place for the new one (state_key is simpler) ---

    refresh_writeback_command_env_var: Optional[str] = Field(
        default=None,
        description=(
            "If set: when grant_type=refresh_token and the provider returns a NEW refresh_token, "
            "the resource executes this command (env-var holds the command template) with `{token}` "
            "substituted. Use this to persist rotated tokens back to your secret store. "
            "Example value: 'aws secretsmanager update-secret --secret-id myapp/refresh_token --secret-string {token}'."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    refresh_writeback_file: Optional[str] = Field(
        default=None,
        description="Simpler alternative: write the new refresh token to this file path. Useful for k8s persistent-volume scenarios.",
    )

    # --- Request shape ------------------------------------------------------

    scope: Optional[str] = Field(default=None, description="OAuth scope string (space-separated)")
    audience: Optional[str] = Field(default=None, description="Auth0-style audience parameter")

    auth_in: str = Field(
        default="form",
        description="Where to send client_id/secret: 'form' (default — in body) or 'basic' (HTTP Basic auth header).",
    )

    extra_form_params: Optional[dict] = Field(
        default=None,
        description="Additional form fields to include in the token request (vendor-specific).",
    )

    timeout_seconds: int = Field(default=30)
    early_refresh_seconds: int = Field(
        default=60,
        description="Refresh the token this many seconds BEFORE it expires (avoid mid-request expiry).",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='O Auth Token Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        cfg = self

        class OAuthTokenResource(dg.ConfigurableResource):
            """In-memory access-token cache + auto-refresh."""

            _cached_token: Any = None
            _expires_at: float = 0.0
            _current_refresh_token: Any = None

            def _do_token_request(self, newest: Any = None) -> dict:
                import requests

                data: dict = {"grant_type": cfg.grant_type}
                auth = None
                client_id = (
                    os.environ.get(cfg.client_id_env_var) if cfg.client_id_env_var else None
                )
                client_secret = (
                    os.environ.get(cfg.client_secret_env_var) if cfg.client_secret_env_var else None
                )

                if cfg.auth_in == "basic":
                    if not (client_id and client_secret):
                        raise ValueError(
                            "auth_in='basic' requires client_id_env_var + client_secret_env_var."
                        )
                    auth = (client_id, client_secret)
                else:
                    if client_id:
                        data["client_id"] = client_id
                    if client_secret:
                        data["client_secret"] = client_secret

                if cfg.scope:
                    data["scope"] = cfg.scope
                if cfg.audience:
                    data["audience"] = cfg.audience

                if cfg.grant_type == "refresh_token":
                    rt = newest or self._current_refresh_token or (
                        os.environ.get(cfg.refresh_token_env_var) if cfg.refresh_token_env_var else None
                    )
                    if not rt:
                        raise ValueError(
                            "grant_type='refresh_token' requires refresh_token_env_var to be set."
                        )
                    data["refresh_token"] = rt
                elif cfg.grant_type == "password":
                    if not (cfg.username_env_var and cfg.password_env_var):
                        raise ValueError(
                            "grant_type='password' requires username_env_var + password_env_var."
                        )
                    u = os.environ.get(cfg.username_env_var)
                    p = os.environ.get(cfg.password_env_var)
                    if not (u and p):
                        raise ValueError("password env vars are set but empty.")
                    data["username"] = u
                    data["password"] = p

                if cfg.extra_form_params:
                    data.update(cfg.extra_form_params)

                r = requests.post(
                    cfg.token_endpoint,
                    data=data,
                    auth=auth,
                    timeout=cfg.timeout_seconds,
                    headers={"Accept": "application/json"},
                )
                if r.status_code >= 400:
                    failed = RuntimeError(
                        f"OAuth token request failed: HTTP {r.status_code} {r.text[:500]}"
                    )
                    failed.response = r
                    raise failed
                return r.json()

            def _writeback_rotated_refresh_token(self, new_rt: str) -> None:
                """Persist a rotated refresh token back to the configured destination."""
                if cfg.refresh_writeback_file:
                    try:
                        with open(cfg.refresh_writeback_file, "w", encoding="utf-8") as f:
                            f.write(new_rt)
                    except Exception as e:
                        raise RuntimeError(
                            f"Failed to write rotated refresh_token to {cfg.refresh_writeback_file!r}: {e}"
                        ) from e
                    return
                if cfg.refresh_writeback_command_env_var:
                    cmd_template = os.environ.get(cfg.refresh_writeback_command_env_var)
                    if not cmd_template:
                        raise RuntimeError(
                            f"refresh_writeback_command_env_var={cfg.refresh_writeback_command_env_var!r} "
                            "is set but empty. Define the command in your env."
                        )
                    cmd = cmd_template.replace("{token}", new_rt)
                    # shell=True is intentional: the user supplied the command template.
                    # We're explicitly trusting it; this is a secret-management hook.
                    result = subprocess.run(
                        cmd, shell=True, capture_output=True, text=True, timeout=60, encoding="utf-8", errors="replace"
                    )
                    if result.returncode != 0:
                        raise RuntimeError(
                            f"Refresh-token writeback command failed (exit {result.returncode}): "
                            f"{result.stderr[:500]}"
                        )
                # Otherwise: no writeback configured. If the provider rotates tokens
                # and we don't persist, the NEXT run will fail when it tries to refresh
                # with the original (now-invalidated) token. We log a warning at refresh time.

            def get_access_token(self) -> str:
                """Return a valid access token. Refreshes if expired (or about to expire)."""
                now = time.time()
                if (
                    self._cached_token
                    and now < self._expires_at - cfg.early_refresh_seconds
                ):
                    return self._cached_token

                if cfg.grant_type == "refresh_token" and cfg.state_key:
                    how = {
                        "token_endpoint": cfg.token_endpoint, "auth": cfg.auth_in,
                        "client_id": os.environ.get(cfg.client_id_env_var) if cfg.client_id_env_var else None,
                        "client_secret_env_var": cfg.client_secret_env_var,
                        "extra": {**({"scope": cfg.scope} if cfg.scope else {}), **({"audience": cfg.audience} if cfg.audience else {})},
                        "more_settings": sorted(cfg.extra_form_params or {}),  # names only: a value could be a secret
                    }
                    first = os.environ.get(cfg.refresh_token_env_var) if cfg.refresh_token_env_var else None
                    body = _stay_signed_in(self._do_token_request, first, cfg.state_key, how=how)
                else:
                    body = self._do_token_request()
                access_token = body.get("access_token")
                if not access_token:
                    raise RuntimeError(
                        f"Token endpoint returned no access_token: {list(body.keys())}"
                    )

                expires_in = int(body.get("expires_in") or 3600)
                self._cached_token = access_token
                self._expires_at = now + expires_in

                # Handle refresh-token rotation if the provider returned a new one.
                new_rt = body.get("refresh_token")
                if (
                    cfg.grant_type == "refresh_token"
                    and new_rt
                    and new_rt != self._current_refresh_token
                ):
                    old_rt = self._current_refresh_token or (
                        os.environ.get(cfg.refresh_token_env_var) if cfg.refresh_token_env_var else None
                    )
                    self._current_refresh_token = new_rt
                    if new_rt != old_rt:
                        if cfg.refresh_writeback_file or cfg.refresh_writeback_command_env_var:
                            self._writeback_rotated_refresh_token(new_rt)
                        # else: silent — user-acknowledged they don't need persistence (e.g. provider
                        # doesn't actually rotate, or they're OK re-bootstrapping)

                return access_token

            def get_authorization_header(self) -> str:
                """Convenience: returns the full 'Bearer <token>' header value."""
                return f"Bearer {self.get_access_token()}"

        return dg.Definitions(resources={cfg.resource_key: OAuthTokenResource()})
