"""HTTP Resource component."""
import time as _time
from typing import Any, Dict, List, Literal, Optional, Tuple
from urllib.parse import urljoin, urlsplit, unquote

import dagster as dg
from pydantic import Field, PrivateAttr


def _parse_connection_uri(uri: str) -> Dict[str, Any]:
    """Parse an Airflow-style connection URI
    ('scheme://login:password@host:port/schema?param=value&...', per
    https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html)
    into its parts. Login/password are percent-decoded."""
    parts = urlsplit(uri)
    return {
        "scheme": parts.scheme or None,
        "login": unquote(parts.username) if parts.username else None,
        "password": unquote(parts.password) if parts.password else None,
        "host": parts.hostname,
        "port": parts.port,
        "schema": parts.path.lstrip("/") or None,
    }


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _optional_env_var_or_empty(name: Optional[str]):
    """For a genuinely OPTIONAL credential (auth_header_env_var): if a name was given AND
    that env var is actually set in this environment, return a `dg.EnvVar(name)` so Dagster
    resolves it properly at run-launch config time (never baking the secret value in).
    If the name was given but the env var is NOT set, return "" (treated as "not configured")
    instead of the `dg.EnvVar(...)` placeholder -- wrapping an unresolvable name would make
    Dagster's config resolution raise `DagsterInvalidConfigError` for every run in this code
    location, even runs that never touch this resource. A REQUIRED credential for the
    selected auth_type (basic/bearer/oauth2) is NOT run through this helper -- those should
    keep failing clearly, since an unset required credential is a real misconfiguration, not
    an absent optional one."""
    if not name:
        return ""
    return dg.EnvVar(name) if dg.EnvVar(name).get_value() is not None else ""


# Module-level (not instance/class-attribute) OAuth2 token cache, keyed by
# (token_url, client_id_env_var) -- same convention as per_row_http_fetcher's own
# cache: a resource instance can be long-lived across a run, but this still keys
# on the config that actually identifies the token rather than relying on that.
_OAUTH2_TOKEN_CACHE: Dict[str, Dict[str, Any]] = {}


def _fetch_oauth2_client_credentials_token(
    token_url: str,
    client_id: str,
    client_secret: str,
    scope: Optional[str],
    audience: Optional[str],
) -> Dict[str, Any]:
    """Isolates the one external token-request call so it can be monkeypatched
    wholesale in tests. Returns the raw token response dict ({'access_token',
    'expires_in', ...}); caller is responsible for caching."""
    import requests

    body: Dict[str, Any] = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
    }
    if scope:
        body["scope"] = scope
    if audience:
        body["audience"] = audience
    resp = requests.post(token_url, data=body, timeout=30)
    resp.raise_for_status()
    return resp.json()


def _get_oauth2_access_token(
    token_url: str,
    client_id_env_var: str,
    client_secret_env_var: str,
    scope: Optional[str],
    audience: Optional[str],
    client_id_literal: Optional[str] = None,
) -> str:
    cache_key = f"{token_url}:{client_id_literal or client_id_env_var}"
    cached = _OAUTH2_TOKEN_CACHE.get(cache_key) or {}
    if cached.get("expires", 0) > _time.time() + 60:
        return cached["access_token"]

    client_id = client_id_literal or _require_env(client_id_env_var)
    client_secret = _require_env(client_secret_env_var)
    data = _fetch_oauth2_client_credentials_token(
        token_url=token_url,
        client_id=client_id,
        client_secret=client_secret,
        scope=scope,
        audience=audience,
    )
    _OAUTH2_TOKEN_CACHE[cache_key] = {
        "access_token": data["access_token"],
        # Refresh a little early rather than racing expiry.
        "expires": _time.time() + data.get("expires_in", 3600) - 60,
    }
    return data["access_token"]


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


def _fetch_oauth2_refresh_token(
    token_url: str,
    client_id: str,
    client_secret: str,
    refresh_token: str,
) -> Dict[str, Any]:
    """Standard RFC 6749 refresh-token grant: POST <token_endpoint> with
    grant_type=refresh_token, form-encoded -- isolated the same way the client-credentials
    fetch is, so it can be monkeypatched wholesale in tests. SnapLogic's own httpoauth2account
    is not always client-credentials; this covers the refresh-token case (authorization-code
    itself needs a live, interactive user redirect a headless Dagster resource can't perform,
    so that flow is intentionally not built here)."""
    import requests

    body = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "client_id": client_id,
        "client_secret": client_secret,
    }
    resp = requests.post(token_url, data=body, timeout=30)
    resp.raise_for_status()
    return resp.json()


def _get_oauth2_refresh_token_access_token(
    token_url: str,
    client_id_env_var: str,
    client_secret_env_var: str,
    refresh_token_env_var: str,
    client_id_literal: Optional[str] = None,
    state_key: Optional[str] = None,
) -> str:
    cache_key = f"refresh:{token_url}:{client_id_literal or client_id_env_var}:{state_key or ''}"
    cached = _OAUTH2_TOKEN_CACHE.get(cache_key) or {}
    if cached.get("expires", 0) > _time.time() + 60:
        return cached["access_token"]

    client_id = client_id_literal or _require_env(client_id_env_var)
    client_secret = _require_env(client_secret_env_var)
    refresh_token = _require_env(refresh_token_env_var)
    data = _stay_signed_in(
        lambda newest: _fetch_oauth2_refresh_token(
            token_url=token_url, client_id=client_id, client_secret=client_secret, refresh_token=newest,
        ),
        refresh_token, state_key,
        how={"token_endpoint": token_url, "auth": "form", "client_id": client_id, "client_secret_env_var": client_secret_env_var},
    )
    _OAUTH2_TOKEN_CACHE[cache_key] = {
        "access_token": data["access_token"],
        "expires": _time.time() + data.get("expires_in", 3600) - 60,
    }
    return data["access_token"]


def _extract_json_path(data: Any, path: Optional[str]) -> Any:
    """Dotted-path extraction into a parsed JSON value, e.g. 'data.id' for {'data': {'id': 123}}."""
    if not path or data is None:
        return None
    cur = data
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


def _status_is_success(status_code: int, success_status_codes: Optional[List[int]]) -> bool:
    if success_status_codes:
        return status_code in success_status_codes
    return 200 <= status_code < 300


# Azure managed identity / DefaultAzureCredential: one credential object per
# managed_identity_client_id, and a token cache keyed by (client id, scope). azure-identity
# is imported lazily -- only when auth_type='azure_managed_identity' is actually used.
_AZURE_CREDENTIALS: Dict[str, Any] = {}


def _azure_scope(scope_or_resource: str) -> str:
    """Accept either a scope ('https://management.azure.com/.default') or a bare resource /
    audience URI ('https://management.azure.com', as ADF's MSI 'resource' field holds it);
    a resource gets '/.default' appended, which is how AAD v2 expresses 'all static scopes
    of that resource'."""
    s = scope_or_resource.strip()
    if s.endswith("/.default") or " " in s:
        return s
    return s.rstrip("/") + "/.default"


def _get_azure_access_token(scope: str, managed_identity_client_id: Optional[str]) -> str:
    cache_key = f"azure:{managed_identity_client_id or ''}:{scope}"
    cached = _OAUTH2_TOKEN_CACHE.get(cache_key) or {}
    if cached.get("expires", 0) > _time.time() + 60:
        return cached["access_token"]
    cred_key = managed_identity_client_id or ""
    credential = _AZURE_CREDENTIALS.get(cred_key)
    if credential is None:
        try:
            from azure.identity import DefaultAzureCredential
        except ImportError as e:  # pragma: no cover - exercised only without the package
            raise ImportError(
                "auth_type='azure_managed_identity' needs the azure-identity package: pip install azure-identity"
            ) from e
        kwargs: Dict[str, Any] = {}
        if managed_identity_client_id:
            kwargs["managed_identity_client_id"] = managed_identity_client_id
        credential = DefaultAzureCredential(**kwargs)
        _AZURE_CREDENTIALS[cred_key] = credential
    token = credential.get_token(scope)
    _OAUTH2_TOKEN_CACHE[cache_key] = {"access_token": token.token, "expires": float(token.expires_on)}
    return token.token


def _get_azure_certificate_token(
    scope: str,
    tenant_id: str,
    client_id: str,
    certificate_value: str,
    password: Optional[str],
) -> str:
    """Entra ID service principal with a certificate (ADF's servicePrincipalCert / Web activity
    `pfx`): azure-identity's CertificateCredential, imported lazily. The certificate value is a
    path to a .pfx/.p12/.pem file or the bundle base64-encoded (as client_cert_pfx_env_var).
    One credential per (tenant, client, certificate); its token is cached until shortly before
    expiry and fetched again after that, as the other token modes are."""
    import hashlib

    ident = hashlib.sha256(
        "\0".join([tenant_id, client_id, certificate_value, password or ""]).encode("utf-8")
    ).hexdigest()
    cache_key = f"azure-cert:{ident}:{scope}"
    cached = _OAUTH2_TOKEN_CACHE.get(cache_key) or {}
    if cached.get("expires", 0) > _time.time() + 60:
        return cached["access_token"]
    credential = _AZURE_CREDENTIALS.get("cert:" + ident)
    if credential is None:
        try:
            from azure.identity import CertificateCredential
        except ImportError as e:  # pragma: no cover - exercised only without the package
            raise ImportError(
                "auth_type='azure_client_certificate' needs the azure-identity package: pip install azure-identity"
            ) from e
        kwargs: Dict[str, Any] = {"certificate_data": _load_pfx_bytes(certificate_value)}
        if password:
            kwargs["password"] = password.encode("utf-8")
        credential = CertificateCredential(tenant_id, client_id, **kwargs)
        _AZURE_CREDENTIALS["cert:" + ident] = credential
    token = credential.get_token(scope)
    _OAUTH2_TOKEN_CACHE[cache_key] = {"access_token": token.token, "expires": float(token.expires_on)}
    return token.token


# Client-certificate (mutual TLS) auth: requests wants PEM files, so a PFX/PKCS#12 bundle
# is converted once per process into a temp cert+key PEM pair (cached by content hash).
_CLIENT_CERT_FILES: Dict[str, Tuple[str, str]] = {}


def _load_pfx_bytes(value: str) -> bytes:
    """The env var holds either a path to a .pfx/.p12 file or the bundle itself, base64-encoded
    (the usual way to put a binary certificate into an env var / secret store)."""
    import base64
    import os

    if os.path.isfile(value):
        with open(value, "rb") as fh:
            return fh.read()
    try:
        return base64.b64decode(value, validate=False)
    except Exception as e:
        raise ValueError(
            "client_cert_pfx_env_var must hold a path to a .pfx/.p12 file or the base64-encoded bundle."
        ) from e


def _client_cert_pem_files(pfx_value: str, password: Optional[str]) -> Tuple[str, str]:
    import hashlib
    import tempfile

    cache_key = hashlib.sha256((pfx_value + "\0" + (password or "")).encode("utf-8")).hexdigest()
    if cache_key in _CLIENT_CERT_FILES:
        return _CLIENT_CERT_FILES[cache_key]
    try:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.serialization import pkcs12
    except ImportError as e:  # pragma: no cover - exercised only without the package
        raise ImportError("client_cert_pfx_env_var needs the cryptography package: pip install cryptography") from e
    key, cert, extra = pkcs12.load_key_and_certificates(
        _load_pfx_bytes(pfx_value), password.encode("utf-8") if password else None,
    )
    if key is None or cert is None:
        raise ValueError("client certificate bundle has no private key or no certificate")
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    for c in extra or []:
        cert_pem += c.public_bytes(serialization.Encoding.PEM)
    key_pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption(),
    )
    with tempfile.NamedTemporaryFile("wb", suffix="-cert.pem", delete=False) as cf:
        cf.write(cert_pem)
    with tempfile.NamedTemporaryFile("wb", suffix="-key.pem", delete=False) as kf:
        kf.write(key_pem)
    _CLIENT_CERT_FILES[cache_key] = (cf.name, kf.name)
    return cf.name, kf.name


def _safe_json(response: Any) -> Any:
    content_type = (response.headers.get("content-type", "") if response.headers else "") or ""
    if "json" not in content_type.lower():
        return None
    try:
        return response.json()
    except ValueError:
        return None


def _response_bytes(response: Any) -> bytes:
    content = getattr(response, "content", None)
    if isinstance(content, (bytes, bytearray)):
        return bytes(content)
    text = getattr(response, "text", None)
    return text.encode("utf-8") if isinstance(text, str) else b""


def _retry_after_seconds(response: Any, default: float) -> float:
    value = (response.headers or {}).get("Retry-After") if response is not None else None
    try:
        return max(0.0, float(value)) if value is not None else default
    except (TypeError, ValueError):
        return default


class HTTPRequestResult:
    """Result of HTTPResource.request() -- a single HTTP call's outcome. `content` is the raw
    response bytes (binary downloads); `body` is the decoded text."""

    def __init__(self, status_code: int, body: str, json: Any, headers: Dict[str, str], success: bool, response_value: Any = None, content: bytes = b"", url: Optional[str] = None):
        self.status_code = status_code
        self.body = body
        self.json = json
        self.headers = headers
        self.success = success
        self.response_value = response_value
        self.content = content
        self.url = url

    def __repr__(self):
        return f"HTTPRequestResult(status_code={self.status_code}, success={self.success})"


class PaginateResult(list):
    """paginate()'s return value: the accumulated items (a plain list, as before) plus
    `.pages`, one HTTPRequestResult per page fetched (status_code, headers, json, content)."""

    def __init__(self, items=(), pages: Optional[List[HTTPRequestResult]] = None):
        super().__init__(items)
        self.pages: List[HTTPRequestResult] = list(pages or [])

    @property
    def status_codes(self) -> List[int]:
        return [p.status_code for p in self.pages]

    @property
    def success(self) -> bool:
        return all(p.success for p in self.pages)


class HTTPResource(dg.ConfigurableResource):
    """Provides a configured requests.Session with base URL and auth, plus a one-shot
    `request()` helper for the common "call this endpoint and check success" case --
    the reusable logic behind the Airflow `SimpleHttpOperator` equivalent. Injectable
    into any op/asset, not tied to a single pre-built asset shape.

    Auth: `auth_header_value` (a raw, pre-formed header -- the original mode), or
    `auth_type` (none/basic/bearer/oauth2_client_credentials), matching
    `per_row_http_fetcher`'s exact field names/behavior for registry-wide consistency.
    `oauth2_client_id_env_var`/`oauth2_client_secret_env_var` hold env var NAMES
    (resolved lazily per call, like that sibling), not pre-resolved values -- this
    keeps credential resolution consistent with the token-refresh path.
    """

    base_url: Optional[str] = None
    auth_header_value: str = ""
    auth_header_name: str = "Authorization"
    auth_type: Literal["none", "basic", "bearer", "oauth2_client_credentials", "oauth2_refresh_token", "azure_managed_identity", "azure_client_certificate"] = "none"
    auth_username: str = ""
    auth_password: str = ""
    auth_token: str = ""
    oauth2_token_url: str = ""
    oauth2_client_id: str = ""
    oauth2_client_id_env_var: str = ""
    oauth2_client_secret_env_var: str = ""
    oauth2_refresh_token_env_var: str = ""
    state_key: str = ""
    oauth2_scope: str = ""
    oauth2_audience: str = ""
    azure_scope: str = ""
    azure_managed_identity_client_id: str = ""
    azure_tenant_id: str = ""
    azure_client_id: str = ""
    azure_client_certificate: str = ""
    azure_client_certificate_password: str = ""
    client_cert_pfx: str = ""
    client_cert_password: str = ""
    poll_async_location: bool = False
    async_poll_interval_seconds: float = 5.0
    async_poll_timeout_seconds: float = 3600.0
    timeout_seconds: int = 30
    retries: int = 0
    retry_on_status_codes: List[int] = Field(default_factory=lambda: [429, 500, 502, 503, 504])
    retry_backoff_seconds: float = 0.5

    def get_session(self):
        import requests
        session = requests.Session()
        if self.client_cert_pfx:
            session.cert = _client_cert_pem_files(self.client_cert_pfx, self.client_cert_password or None)
        self._apply_auth(session)
        return session

    # ONE requests.Session per resource instance, shared by this resource's own
    # helpers (get/post/request/poke/paginate -- connection reuse) and closed in
    # teardown_after_execution, which Dagster calls at the end of a run even when
    # a step fails. Outside a run it is released at garbage collection.
    # get_session() still returns a NEW session on every call -- that one belongs
    # to the caller.
    _cached_session: Any = PrivateAttr(default=None)

    def _session(self):
        """This resource's cached session, built lazily by get_session(). On reuse the
        auth is applied again, so a refreshed OAuth2/Azure token (a cache hit until it
        nears expiry) replaces the one the session was built with."""
        if self._cached_session is None:
            self._cached_session = self.get_session()
        else:
            self._apply_auth(self._cached_session)
        return self._cached_session

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        """Close the cached session. No-op if no helper ever ran; a close error
        is logged as a warning, never raised."""
        session, self._cached_session = self._cached_session, None
        if session is not None:
            try:
                session.close()
            except Exception as e:  # cleanup must never fail the run
                log = getattr(context, "log", None)
                if log is not None:
                    log.warning(f"http_resource: error closing the HTTP session: {e}")
        super().teardown_after_execution(context)

    def _apply_auth(self, session) -> None:
        """Set the configured auth (header, basic auth or a current bearer token) on `session`."""
        custom_header = bool(self.auth_header_name) and self.auth_header_name.lower() != "authorization"
        if self.auth_header_value:
            session.headers[self.auth_header_name or "Authorization"] = self.auth_header_value
        if self.auth_header_value and not custom_header:
            pass  # the raw Authorization header is the whole auth config
        elif self.auth_type == "basic":
            session.auth = (self.auth_username, self.auth_password)
        elif self.auth_type == "bearer":
            session.headers["Authorization"] = f"Bearer {self.auth_token}"
        elif self.auth_type == "oauth2_client_credentials":
            token = _get_oauth2_access_token(
                token_url=self.oauth2_token_url,
                client_id_env_var=self.oauth2_client_id_env_var,
                client_secret_env_var=self.oauth2_client_secret_env_var,
                scope=self.oauth2_scope or None,
                audience=self.oauth2_audience or None,
                client_id_literal=self.oauth2_client_id or None,
            )
            session.headers["Authorization"] = f"Bearer {token}"
        elif self.auth_type == "oauth2_refresh_token":
            token = _get_oauth2_refresh_token_access_token(
                token_url=self.oauth2_token_url,
                client_id_env_var=self.oauth2_client_id_env_var,
                client_secret_env_var=self.oauth2_client_secret_env_var,
                refresh_token_env_var=self.oauth2_refresh_token_env_var,
                client_id_literal=self.oauth2_client_id or None,
                state_key=self.state_key or None,
            )
            session.headers["Authorization"] = f"Bearer {token}"
        elif self.auth_type == "azure_managed_identity":
            token = _get_azure_access_token(
                _azure_scope(self.azure_scope), self.azure_managed_identity_client_id or None,
            )
            session.headers["Authorization"] = f"Bearer {token}"
        elif self.auth_type == "azure_client_certificate":
            token = _get_azure_certificate_token(
                _azure_scope(self.azure_scope),
                self.azure_tenant_id,
                self.azure_client_id,
                self.azure_client_certificate,
                self.azure_client_certificate_password or None,
            )
            session.headers["Authorization"] = f"Bearer {token}"

    def _resolve_url(self, path: str) -> str:
        """base_url is optional (a caller whose every request already passes an absolute
        URL has no use for it) -- this is the one place that actually needs it, so the clear
        error happens here, at the point of an actual relative-path request, not eagerly at
        component-build time when nothing has been requested yet."""
        if path.startswith(("http://", "https://")):
            return path
        if not self.base_url:
            raise ValueError(
                f"HTTPResource: no base_url configured and path {path!r} is not an absolute "
                "URL (must start with http:// or https://). Set base_url, "
                "or always pass an absolute URL."
            )
        return f"{self.base_url.rstrip('/')}/{path.lstrip('/')}"

    def get(self, path: str, **kwargs):
        return self._session().get(self._resolve_url(path), timeout=self.timeout_seconds, **kwargs)

    def post(self, path: str, **kwargs):
        return self._session().post(self._resolve_url(path), timeout=self.timeout_seconds, **kwargs)

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        body: Optional[str] = None,
        json_body: Optional[Dict[str, Any]] = None,
        success_status_codes: Optional[List[int]] = None,
        response_json_path: Optional[str] = None,
        response_json_success_value: Optional[str] = None,
        timeout_seconds: Optional[int] = None,
        raise_on_failure: bool = True,
        data: Optional[Any] = None,
        files: Optional[Any] = None,
        poll_async_location: Optional[bool] = None,
    ) -> HTTPRequestResult:
        """One HTTP call, with a status-code (and optional response-field) success check,
        and retry-with-backoff on a retryable status code or connection error (when
        `retries` > 0) -- the Airflow `SimpleHttpOperator` equivalent as reusable code.
        `params` is the query string (e.g. {"since": "2026-01-01"}), passed straight
        through to `requests`. Raises `dg.Failure` on a non-matching final result unless
        `raise_on_failure=False`, in which case the caller can inspect `result.success`
        itself.

        Body: `json_body` (JSON), `data` (a dict is form-encoded as
        application/x-www-form-urlencoded; str/bytes sent verbatim), `files` (multipart/
        form-data, the `requests` files= shape, e.g. {"file": ("a.csv", b"...", "text/csv")};
        combined with a dict `data` the dict becomes the other form fields), or `body` (raw
        string). Precedence when several are given: json_body, then files/data, then body.

        `poll_async_location` (default: the resource's poll_async_location field): when the
        response is 202 Accepted with a Location header, GET that URL every
        async_poll_interval_seconds (or the response's Retry-After) until the status is no
        longer 202, and return that final response -- the Azure async request-reply pattern
        ADF's Web activity follows. Raises dg.Failure after async_poll_timeout_seconds."""
        import requests

        session = self._session()
        # Per-call headers go on this call only: the session is shared by every helper.
        call_headers = dict(session.headers)
        if headers:
            call_headers.update(headers)

        url = self._resolve_url(path)
        request_kwargs: Dict[str, Any] = {"headers": call_headers, "timeout": timeout_seconds if timeout_seconds is not None else self.timeout_seconds}
        if params is not None:
            request_kwargs["params"] = params
        if json_body is not None:
            request_kwargs["json"] = json_body
        elif files is not None or data is not None:
            if files is not None:
                request_kwargs["files"] = files
            if data is not None:
                request_kwargs["data"] = data
        elif body is not None:
            request_kwargs["data"] = body

        response = None
        last_exc: Optional[Exception] = None
        for attempt in range(self.retries + 1):
            try:
                response = session.request(method, url, **request_kwargs)
                if response.status_code in self.retry_on_status_codes and attempt < self.retries:
                    _time.sleep(self.retry_backoff_seconds * (2 ** attempt))
                    continue
                last_exc = None
                break
            except requests.RequestException as e:
                last_exc = e
                response = None
                if attempt < self.retries:
                    _time.sleep(self.retry_backoff_seconds * (2 ** attempt))
                    continue
                break

        if response is None:
            if raise_on_failure:
                raise dg.Failure(f"HTTPResource.request: {method} {url} failed after {self.retries + 1} attempt(s): {last_exc}")
            return HTTPRequestResult(status_code=-1, body=f"ERROR: {last_exc}", json=None, headers={}, success=False, url=url)

        should_poll = self.poll_async_location if poll_async_location is None else poll_async_location
        if should_poll:
            response, url = self._poll_location(session, response, url, request_kwargs["timeout"], headers=call_headers)

        response_json = _safe_json(response)

        response_value = _extract_json_path(response_json, response_json_path) if response_json_path else None
        status_ok = _status_is_success(response.status_code, success_status_codes)
        value_ok = True
        if response_json_path and response_json_success_value is not None:
            value_ok = str(response_value) == response_json_success_value
        success = status_ok and value_ok

        result = HTTPRequestResult(
            status_code=response.status_code, body=response.text, json=response_json,
            headers=dict(response.headers), success=success, response_value=response_value,
            content=_response_bytes(response), url=url,
        )

        if raise_on_failure and not success:
            raise dg.Failure(
                f"HTTPResource.request: {method} {url} did not succeed (status_code={response.status_code}"
                + (f", response_value={response_value!r} != {response_json_success_value!r}" if not value_ok else "")
                + f"): {response.text[:500]}",
                metadata={"status_code": dg.MetadataValue.int(response.status_code)},
            )
        return result

    def _poll_location(self, session, response, url: str, timeout: Any, headers: Optional[Dict[str, str]] = None):
        """Follow a 202 Accepted + Location header until the status is no longer 202."""
        deadline = _time.monotonic() + float(self.async_poll_timeout_seconds)
        polls = 0
        while response.status_code == 202:
            location = (response.headers or {}).get("Location") or (response.headers or {}).get("location")
            if not location:
                return response, url
            if _time.monotonic() >= deadline:
                raise dg.Failure(
                    f"HTTPResource: async operation at {location} still 202 after "
                    f"{self.async_poll_timeout_seconds}s ({polls} poll(s))."
                )
            _time.sleep(_retry_after_seconds(response, float(self.async_poll_interval_seconds)))
            url = urljoin(url, location)
            response = session.request("GET", url, headers=dict(headers if headers is not None else session.headers), timeout=timeout)
            polls += 1
        return response, url

    def poke(
        self,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        success_status_codes: Optional[List[int]] = None,
        response_check: Optional[Any] = None,
        timeout_seconds: Optional[int] = None,
    ) -> bool:
        """One HTTP call that answers "is the condition met yet?" as a plain bool, never
        raising -- the Airflow `HttpSensor` equivalent. A connection error or timeout means
        "not yet" (returns False), same as a sensor poke that hasn't succeeded. Default
        success rule is a 2xx status code; pass `response_check` (a `requests.Response ->
        bool` callable) for a custom rule (e.g. checking a response body field)."""
        import requests

        session = self._session()
        # Per-call headers go on this call only: the session is shared by every helper.
        call_headers = dict(session.headers)
        if headers:
            call_headers.update(headers)
        url = self._resolve_url(path)
        request_kwargs: Dict[str, Any] = {"headers": call_headers, "timeout": timeout_seconds if timeout_seconds is not None else self.timeout_seconds}
        if params is not None:
            request_kwargs["params"] = params

        try:
            response = session.request(method, url, **request_kwargs)
        except requests.RequestException:
            return False

        if response_check is not None:
            return bool(response_check(response))
        return _status_is_success(response.status_code, success_status_codes)

    def paginate(
        self,
        method: str,
        path: str,
        *,
        next_url_field: Optional[str] = None,
        has_next_field: Optional[str] = None,
        items_field: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        max_pages: int = 100,
        timeout_seconds: Optional[int] = None,
        raise_on_failure: bool = True,
        flatten: bool = True,
        success_status_codes: Optional[List[int]] = None,
    ) -> List[Any]:
        """Declarative next-URL/has-next pagination -- the reusable shape behind SnapLogic's
        HTTP Client/REST Get `hasNext`/`nextUrl` response-driven pagination. After each page's
        response, `next_url_field` (a dotted JSON path, e.g. 'paging.nextUrl') names the next
        page's absolute URL and/or `next_url_field`'s a `has_next_field` boolean says whether to
        continue at all -- set either or both; pagination stops when `next_url_field` yields
        nothing, or `has_next_field` is falsy, or `max_pages` is reached (a hard safety cap
        against a misconfigured/looping pagination contract). `items_field` (a dotted JSON path
        into each page's body) extracts that page's list of records into the accumulated
        result; leave unset to accumulate each page's whole parsed JSON body instead.

        `flatten` (default True): a page whose items are a list is extended into the result;
        flatten=False appends each page's items as ONE element instead (a list of pages).

        `raise_on_failure` (default True raises on a non-2xx page, as before). False: a
        failed page (status outside success_status_codes, default 2xx) stops pagination
        without raising; its status code, headers and body stay on the returned value's
        `.pages`.

        Returns a PaginateResult -- a list of the accumulated items (or page bodies) across
        every page fetched, with `.pages` (one HTTPRequestResult per page, each with its
        status_code), `.status_codes` and `.success`."""
        import requests

        session = self._session()
        # Per-call headers go on this call only: the session is shared by every helper.
        call_headers = dict(session.headers)
        if headers:
            call_headers.update(headers)

        url = self._resolve_url(path)
        results = PaginateResult()
        page_params = params
        for _ in range(max_pages):
            request_kwargs: Dict[str, Any] = {
                "headers": dict(call_headers),
                "timeout": timeout_seconds if timeout_seconds is not None else self.timeout_seconds,
            }
            if page_params is not None:
                request_kwargs["params"] = page_params
            response = session.request(method, url, **request_kwargs)
            page_ok = _status_is_success(response.status_code, success_status_codes)
            if raise_on_failure:
                response.raise_for_status()
                if success_status_codes and not page_ok:
                    raise dg.Failure(f"HTTPResource.paginate: {method} {url} returned status {response.status_code}")
                body = response.json()
            else:
                body = _safe_json(response)
                if body is None and page_ok:
                    try:
                        body = response.json()
                    except ValueError:
                        body = None
            results.pages.append(HTTPRequestResult(
                status_code=response.status_code, body=getattr(response, "text", "") or "", json=body,
                headers=dict(response.headers or {}), success=page_ok, content=_response_bytes(response), url=url,
            ))
            if not page_ok:
                break

            page_items = _extract_json_path(body, items_field) if items_field else body
            if isinstance(page_items, list) and flatten:
                results.extend(page_items)
            elif page_items is not None:
                results.append(page_items)

            if has_next_field:
                has_next = _extract_json_path(body, has_next_field)
                if not has_next:
                    break

            next_url = _extract_json_path(body, next_url_field) if next_url_field else None
            if not next_url:
                break
            url = next_url if str(next_url).startswith(("http://", "https://")) else self._resolve_url(str(next_url))
            page_params = None  # the next URL already carries its own query string

        return results


class HTTPResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an HTTP resource (base URL + auth) for use by other components.

    Supports two auth shapes: a raw `auth_header_env_var` (the original, pre-existing
    mode -- a fully-formed Authorization header value, e.g. 'Bearer token123'), or the
    richer `auth_type` scheme (none/basic/bearer/oauth2_client_credentials, matching
    `per_row_http_fetcher`'s convention). Set one or the other, not both.
    """

    resource_key: str = Field(default="http_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    base_url: Optional[str] = Field(default=None, description="Base URL for all requests, e.g. 'https://api.example.com/v1'. Optional: a caller whose every request already passes an absolute URL doesn't need this set at all -- in that case, leave it unset; only an actual relative-path request without one configured raises, at request time, not here.")
    connection_uri_env_var: Optional[str] = Field(default=None, description="Older setting, still read so that projects made before library 0.10.281 keep working: the whole address in one environment variable (https://user:password@host:port/path). Use base_url and the auth settings instead; whatever they say wins.", json_schema_extra={"ui:widget": "env_var", "ui:hidden": True})
    auth_header_env_var: Optional[str] = Field(default=None, description="Env var containing a fully-formed Authorization header value, e.g. 'Bearer token123'. Mutually exclusive with auth_type. Genuinely optional: if this env var is not actually set in a given deployment, the resource proceeds with no auth header rather than failing the run -- use it if present, skip it otherwise.", json_schema_extra={"ui:widget": "env_var"})
    auth_header_name: Optional[str] = Field(default=None, description="Header that auth_header_env_var's value is sent in. Default 'Authorization'. Set e.g. 'x-functions-key' (Azure Functions) or 'X-API-Key' for an API-key header; a non-Authorization header can be combined with auth_type (e.g. a function key plus a managed-identity bearer token).")
    auth_type: Literal["none", "basic", "bearer", "oauth2_client_credentials", "oauth2_refresh_token", "azure_managed_identity", "azure_client_certificate"] = Field(default="none", description="Auth scheme, as an alternative to auth_header_env_var: none/basic/bearer/oauth2_client_credentials/oauth2_refresh_token/azure_managed_identity. azure_managed_identity gets a bearer token from azure-identity's DefaultAzureCredential (managed identity, workload identity, env-var service principal, az login) for azure_scope. Authorization-code OAuth2 is NOT supported -- it needs a live, interactive user redirect a headless Dagster resource can't perform.")
    azure_scope: Optional[str] = Field(default=None, description="Required for auth_type='azure_managed_identity' and 'azure_client_certificate': the token scope, e.g. 'https://management.azure.com/.default', or a bare resource URI such as 'https://management.azure.com' (ADF's MSI 'resource'), to which '/.default' is appended.")
    azure_managed_identity_client_id: Optional[str] = Field(default=None, description="Client ID of a user-assigned managed identity for auth_type='azure_managed_identity'. Leave unset for the system-assigned identity / the DefaultAzureCredential chain.")
    azure_tenant_id: Optional[str] = Field(default=None, description="auth_type='azure_client_certificate': the Entra ID tenant ID (ADF's userTenant / tenant). Set this or azure_tenant_id_env_var.")
    azure_tenant_id_env_var: Optional[str] = Field(default=None, description="auth_type='azure_client_certificate': env var holding the tenant ID, as an alternative to azure_tenant_id.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_id: Optional[str] = Field(default=None, description="auth_type='azure_client_certificate': the application (client) ID of the service principal (ADF's username / servicePrincipalId). Set this or azure_client_id_env_var.")
    azure_client_id_env_var: Optional[str] = Field(default=None, description="auth_type='azure_client_certificate': env var holding the application (client) ID, as an alternative to azure_client_id.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_certificate_env_var: Optional[str] = Field(default=None, description="Required for auth_type='azure_client_certificate': env var holding the service principal's certificate, either a path to a .pfx/.p12/.pem file or the bundle base64-encoded (ADF's pfx). The bearer token for azure_scope is taken with azure-identity's CertificateCredential and fetched again shortly before it expires. Unlike client_cert_pfx_env_var this is not mutual TLS: the certificate only signs the token request.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_certificate_password_env_var: Optional[str] = Field(default=None, description="auth_type='azure_client_certificate': env var holding the certificate's password, if it has one.", json_schema_extra={"ui:widget": "env_var"})
    client_cert_pfx_env_var: Optional[str] = Field(default=None, description="Env var holding a client certificate for mutual-TLS (ADF 'ClientCertificate' auth): either a path to a .pfx/.p12 file or the PKCS#12 bundle base64-encoded. Converted once per process to PEM files for requests (needs the cryptography package). Combines with any auth_type.", json_schema_extra={"ui:widget": "env_var"})
    client_cert_password_env_var: Optional[str] = Field(default=None, description="Env var holding the password of the client_cert_pfx_env_var bundle, if it has one.", json_schema_extra={"ui:widget": "env_var"})
    poll_async_location: bool = Field(default=False, description="request(): when a response is 202 Accepted with a Location header, poll that URL (GET) until it stops returning 202 and return the final response -- the async request-reply pattern ADF's Web activity follows. Off by default (the 202 is returned as-is); request(poll_async_location=...) overrides per call.")
    async_poll_interval_seconds: float = Field(default=5.0, description="Seconds between 202/Location polls when the response has no Retry-After header.")
    async_poll_timeout_seconds: float = Field(default=3600.0, description="Give up (dg.Failure) when a 202/Location operation is still 202 after this many seconds.")
    auth_username_env_var: Optional[str] = Field(default=None, description="Required for auth_type='basic'.", json_schema_extra={"ui:widget": "env_var"})
    auth_password_env_var: Optional[str] = Field(default=None, description="Required for auth_type='basic'.", json_schema_extra={"ui:widget": "env_var"})
    auth_token_env_var: Optional[str] = Field(default=None, description="Required for auth_type='bearer'.", json_schema_extra={"ui:widget": "env_var"})
    oauth2_token_url: Optional[str] = Field(default=None, description="Token endpoint. Required for auth_type='oauth2_client_credentials'/'oauth2_refresh_token'.")
    oauth2_client_id: Optional[str] = Field(default=None, description="The OAuth2 client ID itself (a client ID is not a secret), as an alternative to oauth2_client_id_env_var; wins when both are set. One of the two is required for auth_type='oauth2_client_credentials'/'oauth2_refresh_token'.")
    oauth2_client_id_env_var: Optional[str] = Field(default=None, description="Env var holding the OAuth2 client ID. Required for auth_type='oauth2_client_credentials'/'oauth2_refresh_token' unless oauth2_client_id is set.", json_schema_extra={"ui:widget": "env_var"})
    oauth2_client_secret_env_var: Optional[str] = Field(default=None, description="Env var holding the OAuth2 client secret. Required for auth_type='oauth2_client_credentials'/'oauth2_refresh_token'.", json_schema_extra={"ui:widget": "env_var"})
    oauth2_refresh_token_env_var: Optional[str] = Field(default=None, description="Env var holding a long-lived OAuth2 refresh token. Required for auth_type='oauth2_refresh_token' -- exchanged for a fresh access token (standard RFC 6749 grant_type=refresh_token request), cached and refreshed before expiry the same way oauth2_client_credentials is.", json_schema_extra={"ui:widget": "env_var"})
    state_key: Optional[str] = Field(default=None, description="auth_type='oauth2_refresh_token' only. Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. Needed when the service replaces the refresh token at each renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    oauth2_scope: Optional[str] = Field(default=None, description="Optional OAuth2 scope to request.")
    oauth2_audience: Optional[str] = Field(default=None, description="Optional OAuth2 audience parameter.")
    timeout_seconds: int = Field(default=30, description="Request timeout in seconds")
    retries: int = Field(default=0, ge=0, le=10, description="Retry count per request on a retryable status code / connection error (with exponential backoff). Only applies to request(), not get()/post().")
    retry_on_status_codes: List[int] = Field(default_factory=lambda: [429, 500, 502, 503, 504], description="Response status codes that trigger a retry (in addition to connection/timeout errors, which always retry). Only takes effect when retries > 0.")
    retry_backoff_seconds: float = Field(default=0.5, description="Base delay for exponential backoff between retries (delay = base * 2**attempt).")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='HTTP Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        custom_header = bool(self.auth_header_name) and self.auth_header_name.lower() != "authorization"
        if self.auth_header_env_var and self.auth_type != "none" and not custom_header:
            raise ValueError("Set either auth_header_env_var or auth_type, not both.")
        if self.auth_header_name and not self.auth_header_env_var:
            raise ValueError("auth_header_name needs auth_header_env_var (the env var holding that header's value).")
        if self.auth_type == "azure_managed_identity" and not self.azure_scope:
            raise ValueError("auth_type='azure_managed_identity' requires azure_scope (e.g. 'https://management.azure.com/.default').")
        if self.auth_type == "azure_client_certificate" and not (
            self.azure_scope
            and (self.azure_tenant_id or self.azure_tenant_id_env_var)
            and (self.azure_client_id or self.azure_client_id_env_var)
            and self.azure_client_certificate_env_var
        ):
            raise ValueError(
                "auth_type='azure_client_certificate' requires azure_scope, azure_tenant_id (or "
                "azure_tenant_id_env_var), azure_client_id (or azure_client_id_env_var) and "
                "azure_client_certificate_env_var."
            )
        if self.azure_client_certificate_password_env_var and not self.azure_client_certificate_env_var:
            raise ValueError("azure_client_certificate_password_env_var needs azure_client_certificate_env_var.")
        if self.client_cert_password_env_var and not self.client_cert_pfx_env_var:
            raise ValueError("client_cert_password_env_var needs client_cert_pfx_env_var.")
        if self.auth_type == "basic" and not (self.auth_username_env_var and self.auth_password_env_var):
            raise ValueError("auth_type='basic' requires auth_username_env_var + auth_password_env_var.")
        if self.auth_type == "bearer" and not self.auth_token_env_var:
            raise ValueError("auth_type='bearer' requires auth_token_env_var.")
        has_client_id = bool(self.oauth2_client_id or self.oauth2_client_id_env_var)
        if self.auth_type == "oauth2_client_credentials" and not (
            self.oauth2_token_url and has_client_id and self.oauth2_client_secret_env_var
        ):
            raise ValueError(
                "auth_type='oauth2_client_credentials' requires oauth2_token_url, "
                "oauth2_client_id_env_var (or oauth2_client_id), and oauth2_client_secret_env_var."
            )
        if self.auth_type == "oauth2_refresh_token" and not (
            self.oauth2_token_url and has_client_id
            and self.oauth2_client_secret_env_var and self.oauth2_refresh_token_env_var
        ):
            raise ValueError(
                "auth_type='oauth2_refresh_token' requires oauth2_token_url, oauth2_client_id_env_var "
                "(or oauth2_client_id), oauth2_client_secret_env_var, and oauth2_refresh_token_env_var."
            )

        base_url = self.base_url
        auth_type = self.auth_type
        uri_username: Optional[str] = None
        uri_password: Optional[str] = None
        if self.connection_uri_env_var:
            uri_value = dg.EnvVar(self.connection_uri_env_var).get_value()
            if uri_value:
                parsed = _parse_connection_uri(uri_value)
                if not base_url and parsed["host"]:
                    scheme = parsed["scheme"] or "https"
                    port_part = f":{parsed['port']}" if parsed["port"] else ""
                    path_part = f"/{parsed['schema']}" if parsed["schema"] else ""
                    base_url = f"{scheme}://{parsed['host']}{port_part}{path_part}"
                uri_username, uri_password = parsed["login"], parsed["password"]
        # base_url is genuinely optional now -- a caller whose every request already passes an
        # absolute URL has no use for it. No eager raise here: HTTPResource._resolve_url raises
        # a clear error, but only at the point an actual relative-path request needs base_url
        # and doesn't have one, not at component-build time when nothing has been requested yet.
        if (
            auth_type == "none"
            and not (self.auth_header_env_var and not custom_header)
            and uri_username is not None
        ):
            # A login was present in the connection URI and no other auth was
            # explicitly configured -- treat it as HTTP basic auth, same as
            # Airflow's generic HTTP connection does with a login/password.
            auth_type = "basic"

        resource = HTTPResource(
            base_url=base_url,
            auth_header_value=_optional_env_var_or_empty(self.auth_header_env_var),
            auth_header_name=self.auth_header_name or "Authorization",
            auth_type=auth_type,
            auth_username=(dg.EnvVar(self.auth_username_env_var) if self.auth_username_env_var
                            else (uri_username or "")),
            auth_password=(dg.EnvVar(self.auth_password_env_var) if self.auth_password_env_var
                            else (uri_password or "")),
            auth_token=dg.EnvVar(self.auth_token_env_var) if self.auth_token_env_var else "",
            # Passed through as raw env var NAMES (not pre-resolved) -- resolved lazily
            # per call via _require_env, same as per_row_http_fetcher's oauth2 path.
            oauth2_token_url=self.oauth2_token_url or "",
            oauth2_client_id=self.oauth2_client_id or "",
            oauth2_client_id_env_var=self.oauth2_client_id_env_var or "",
            oauth2_client_secret_env_var=self.oauth2_client_secret_env_var or "",
            oauth2_refresh_token_env_var=self.oauth2_refresh_token_env_var or "",
            state_key=self.state_key or "",
            oauth2_scope=self.oauth2_scope or "",
            oauth2_audience=self.oauth2_audience or "",
            azure_scope=self.azure_scope or "",
            azure_managed_identity_client_id=self.azure_managed_identity_client_id or "",
            azure_tenant_id=(dg.EnvVar(self.azure_tenant_id_env_var) if self.azure_tenant_id_env_var and not self.azure_tenant_id
                             else (self.azure_tenant_id or "")),
            azure_client_id=(dg.EnvVar(self.azure_client_id_env_var) if self.azure_client_id_env_var and not self.azure_client_id
                             else (self.azure_client_id or "")),
            azure_client_certificate=dg.EnvVar(self.azure_client_certificate_env_var) if self.azure_client_certificate_env_var else "",
            azure_client_certificate_password=(dg.EnvVar(self.azure_client_certificate_password_env_var)
                                               if self.azure_client_certificate_password_env_var else ""),
            client_cert_pfx=dg.EnvVar(self.client_cert_pfx_env_var) if self.client_cert_pfx_env_var else "",
            client_cert_password=dg.EnvVar(self.client_cert_password_env_var) if self.client_cert_password_env_var else "",
            poll_async_location=self.poll_async_location,
            async_poll_interval_seconds=self.async_poll_interval_seconds,
            async_poll_timeout_seconds=self.async_poll_timeout_seconds,
            timeout_seconds=self.timeout_seconds,
            retries=self.retries,
            retry_on_status_codes=list(self.retry_on_status_codes or [429, 500, 502, 503, 504]),
            retry_backoff_seconds=self.retry_backoff_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})
