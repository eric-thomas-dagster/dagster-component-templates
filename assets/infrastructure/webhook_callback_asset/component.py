"""ADF / Synapse WebHook activity as an asset: send a request carrying a callback URL, then wait
for the called service to call that URL back.

1. A one-off callback URL is made: `<callback_base_url>/<random token>`.
2. The request (POST by default) is sent to `url` with the JSON `body`, to which the callback URL is
   added under `callback_uri_property` (ADF: `callBackUri`). A non-2xx response fails the asset.
3. The asset waits up to `timeout` (ADF's default is 10 minutes) for a request on the callback URL.
   With `report_status_on_callback` the callback body's `StatusCode` (>= 400) or `Error` fails the
   asset, as ADF's `reportStatusOnCallBack` does; its `Output` is recorded as metadata.

How the callback reaches the asset (`callback_mode`):

- `listen` (default): the asset itself listens on `listen_host:listen_port` (stdlib http.server)
  for the length of the wait. `callback_base_url` is the URL the called service can reach that
  port by (a reverse proxy / ingress / tunnel); unset, it is `http://<advertise_host>:<port>`.
- `inbox`: an always-on `webhook_inbox_receiver` (see that component) already appends every
  request it gets to a JSONL inbox; the asset waits for a line whose `path` ends with its token.
  `callback_base_url` is the receiver's public URL.

The random token in the path is what makes the callback URL unguessable; nothing else
authenticates the callback.

Authenticating the outgoing request (ADF WebHook `authentication`): by default only `headers` /
`header_env_vars`. Set `resource_key` to the key of an `http_resource` (HTTPResource) and the
request is sent through that resource's session, so every auth mode it has applies unchanged
(basic, bearer, OAuth2 client credentials / refresh token, Azure managed identity or a service
principal certificate for an `azure_scope`, mutual-TLS client certificate, raw header), and a
relative `url` is joined to its base_url. Same pattern as http_file_download_asset's resource_key.
"""
import http.server
import json
import os
import re
import secrets
import threading
import time
from typing import Any, Dict, List, Literal, Optional, Union

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    Failure,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


def _parse_timeout(value: Union[str, int, float, None], default: float = 600.0) -> float:
    """ADF timespan ('HH:MM:SS', 'D.HH:MM:SS') or a number of seconds -> seconds."""
    if value is None or value == "":
        return default
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip()
    if re.fullmatch(r"\d+(\.\d+)?", s):
        return float(s)
    m = re.fullmatch(r"(?:(\d+)\.)?(\d{1,2}):(\d{2}):(\d{2})(?:\.\d+)?", s)
    if not m:
        raise ValueError(f"timeout {value!r}: expected 'HH:MM:SS', 'D.HH:MM:SS' or seconds")
    days, h, mi, sec = (int(x) if x else 0 for x in m.groups())
    return float(((days * 24 + h) * 60 + mi) * 60 + sec)


def _ci_get(d: Any, key: str) -> Any:
    """Case-insensitive dict lookup (ADF documents StatusCode / Error / Output; callers vary the case)."""
    if not isinstance(d, dict):
        return None
    for k, v in d.items():
        if str(k).lower() == key.lower():
            return v
    return None


def callback_failure(body: Any) -> Optional[str]:
    """The failure message a callback body reports (ADF reportStatusOnCallBack), or None."""
    status = _ci_get(body, "StatusCode")
    error = _ci_get(body, "Error")
    try:
        status_int = int(str(status).strip()) if status not in (None, "") else None
    except ValueError:
        status_int = None
    message = None
    if isinstance(error, dict):
        code = _ci_get(error, "ErrorCode")
        msg = _ci_get(error, "Message")
        if code or msg:
            message = f"{code or 'error'}: {msg or ''}".strip()
    elif error:
        message = str(error)
    if status_int is not None and status_int >= 400:
        return f"callback StatusCode {status_int}" + (f" ({message})" if message else "")
    if message:
        return f"callback reported an error: {message}"
    return None


class _CallbackServer:
    """A one-shot HTTP listener: records the first POST / PUT on `path` and answers 200."""

    def __init__(self, host: str, port: int, path: str):
        self.path = path
        self.event = threading.Event()
        self.received: Dict[str, Any] = {}
        outer = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def _handle(self):
                if self.path.split("?", 1)[0].rstrip("/") != outer.path:
                    self.send_response(404)
                    self.end_headers()
                    return
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                if not outer.event.is_set():
                    outer.received = {"raw": raw.decode("utf-8", errors="replace"), "headers": dict(self.headers)}
                    outer.event.set()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b"{}")

            do_POST = _handle
            do_PUT = _handle

            def log_message(self, *args):  # keep the run log clean
                pass

        self.httpd = http.server.ThreadingHTTPServer((host, port), _Handler)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()


def _parse_body(raw: str) -> Any:
    if not raw.strip():
        return {}
    try:
        return json.loads(raw)
    except ValueError:
        return raw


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


class WebhookCallbackAssetComponent(Component, Model, Resolvable):
    """Send a request with a callback URL and wait for the callback (ADF WebHook activity).

    ```yaml
    type: dagster_community_components.WebhookCallbackAssetComponent
    attributes:
      asset_name: refresh_model_via_webhook
      url: https://example.com/api/jobs
      body: {job: nightly}
      headers: {Content-Type: application/json}
      header_env_vars: {x-functions-key: JOBS_API_KEY}
      timeout: "00:30:00"
      report_status_on_callback: true
      callback_base_url: https://hooks.example.com/dagster
      listen_port: 8085
    ```
    """

    asset_name: str = Field(description="Dagster asset key ('/' for a key path).")
    url: str = Field(description="URL the request is sent to (the WebHook activity's url).")
    method: Literal["POST", "PUT", "PATCH"] = Field(default="POST", description="HTTP method (ADF's WebHook activity sends POST).")
    body: Optional[Dict[str, Any]] = Field(
        default=None,
        description="JSON object sent as the request body; the callback URL is added to it under callback_uri_property.",
    )
    headers: Optional[Dict[str, str]] = Field(default=None, description="Literal request headers (no secrets).")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of an http_resource (HTTPResource) the request is sent through: its session supplies the auth "
            "(basic / bearer / OAuth2 client credentials / Azure managed identity or service principal via azure_scope / "
            "azure_client_certificate / mutual-TLS client certificate / raw header; ADF WebHook authentication) and its "
            "base_url resolves a relative `url`. headers / header_env_vars are still added. Unset: a plain request with "
            "only headers / header_env_vars."
        ),
    )
    header_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="Request headers whose values come from env vars at run time: {header name: env var name} (API keys, bearer tokens).",
    )
    callback_uri_property: str = Field(default="callBackUri", description="Body property that carries the callback URL (ADF: callBackUri).")
    timeout: Optional[str] = Field(
        default="00:10:00",
        description="How long to wait for the callback: 'HH:MM:SS', 'D.HH:MM:SS' or seconds (ADF's default is 10 minutes).",
    )
    report_status_on_callback: bool = Field(
        default=False,
        description="ADF reportStatusOnCallBack: fail when the callback body has StatusCode >= 400 or an Error object. Off: any callback succeeds.",
    )
    request_timeout_seconds: float = Field(default=60.0, description="Timeout for sending the request itself.")
    callback_mode: Literal["listen", "inbox"] = Field(
        default="listen",
        description="'listen': the asset listens for the callback itself for the length of the wait. 'inbox': wait for a webhook_inbox_receiver's JSONL inbox to get the callback.",
    )
    callback_base_url: Optional[str] = Field(
        default=None,
        description="Public URL prefix the called service can reach the listener (or the inbox receiver) by; the callback URL is '<callback_base_url>/<token>'. Required for inbox mode.",
    )
    listen_host: str = Field(default="0.0.0.0", description="listen mode: interface to bind.")
    listen_port: int = Field(default=0, description="listen mode: port to bind (0 = any free port; then set no callback_base_url, or one without a fixed port mapping).")
    advertise_host: str = Field(default="127.0.0.1", description="listen mode, no callback_base_url: host name put in the callback URL.")
    inbox_path: Optional[str] = Field(default=None, description="inbox mode: the JSONL inbox webhook_inbox_receiver appends to.")
    poll_interval_seconds: float = Field(default=2.0, description="inbox mode: seconds between inbox reads.")
    dry_run: bool = Field(default=False, description="Log the request and skip it: nothing is sent and nothing listens.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this step runs after.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default http, webhook).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("kinds", "owners", "deps"), strs=("headers",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Webhook With Callback", editable=True)

    def _headers(self) -> Dict[str, str]:
        out = {"Content-Type": "application/json"}
        out.update(self.headers or {})
        for name, env_var in (self.header_env_vars or {}).items():
            value = os.environ.get(env_var)
            if value is None:
                raise Failure(description=f"webhook_callback_asset: header {name!r} needs env var {env_var!r}, which is not set.")
            out[name] = value
        return out

    def _send(self, context, callback_url: str) -> None:
        import requests

        body = dict(self.body or {})
        body[self.callback_uri_property] = callback_url
        url = self.url
        resource = getattr(context.resources, self.resource_key) if self.resource_key else None
        if resource is not None:
            # The http_resource's session carries its auth (Authorization header, session.auth or
            # a client certificate); our headers are merged over the session's per request.
            session = resource.get_session()
            url = resource._resolve_url(self.url)
            resp = session.request(
                self.method, url, json=body, headers=self._headers(), timeout=self.request_timeout_seconds
            )
        else:
            resp = requests.request(
                self.method, url, json=body, headers=self._headers(), timeout=self.request_timeout_seconds
            )
        context.log.info(f"{self.method} {url} -> {resp.status_code}; waiting for the callback")
        if not 200 <= resp.status_code < 300:
            raise Failure(
                description=f"webhook_callback_asset: {self.method} {url} returned {resp.status_code}: {resp.text[:500]}"
            )

    def run_webhook(self, context) -> Dict[str, Any]:
        """Send the request and wait for the callback; returns {"callback_url", "body"}."""
        timeout_s = _parse_timeout(self.timeout)
        token = secrets.token_urlsafe(24)
        if self.callback_mode == "inbox":
            if not self.inbox_path or not self.callback_base_url:
                raise Failure(description="webhook_callback_asset: inbox mode needs inbox_path and callback_base_url.")
            callback_url = f"{self.callback_base_url.rstrip('/')}/{token}"
            start_offset = os.path.getsize(self.inbox_path) if os.path.exists(self.inbox_path) else 0
            self._send(context, callback_url)
            deadline = time.monotonic() + timeout_s
            offset = start_offset
            while True:
                if os.path.exists(self.inbox_path):
                    with open(self.inbox_path, "rb") as fh:
                        fh.seek(offset)
                        chunk = fh.read()
                    complete, _, _rest = chunk.rpartition(b"\n")
                    if complete:
                        offset += len(complete) + 1
                        for line in complete.decode("utf-8", errors="replace").splitlines():
                            try:
                                rec = json.loads(line)
                            except ValueError:
                                continue
                            if str(rec.get("path", "")).split("?", 1)[0].rstrip("/").endswith("/" + token):
                                return {"callback_url": callback_url, "body": rec.get("body", {})}
                if time.monotonic() >= deadline:
                    break
                time.sleep(self.poll_interval_seconds)
            raise Failure(description=f"webhook_callback_asset: no callback on {callback_url} within {timeout_s:.0f} s.")

        path = "/" + token
        with _CallbackServer(self.listen_host, self.listen_port, path) as server:
            base = self.callback_base_url or f"http://{self.advertise_host}:{server.port}"
            callback_url = f"{base.rstrip('/')}/{token}"
            self._send(context, callback_url)
            if not server.event.wait(timeout_s):
                raise Failure(description=f"webhook_callback_asset: no callback on {callback_url} within {timeout_s:.0f} s.")
            return {"callback_url": callback_url, "body": _parse_body(server.received.get("raw", ""))}

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        _parse_timeout(self.timeout)  # validate at load
        if self.callback_mode == "inbox" and (not self.inbox_path or not self.callback_base_url):
            raise ValueError("webhook_callback_asset: callback_mode 'inbox' needs inbox_path and callback_base_url.")
        cfg = self

        @asset(
            key=AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Webhook with callback: {self.method} {self.url}",
            owners=self.owners or [],
            kinds=set(self.kinds or ["http", "webhook"]),
            deps=[AssetKey.from_user_string(d) for d in (self.deps or [])],
            required_resource_keys={self.resource_key} if (self.resource_key and not self.dry_run) else set(),
        )
        def webhook_callback(context: AssetExecutionContext) -> MaterializeResult:
            md = {"url": MetadataValue.text(cfg.url), "method": MetadataValue.text(cfg.method)}
            if cfg.dry_run:
                context.log.info(f"[DRY RUN] would {cfg.method} {cfg.url} with a {cfg.callback_uri_property} and wait for the callback")
                return MaterializeResult(metadata={**md, "dry_run": MetadataValue.bool(True)})
            got = cfg.run_webhook(context)
            body = got["body"]
            if cfg.report_status_on_callback:
                failure = callback_failure(body)
                if failure:
                    raise Failure(description=f"webhook_callback_asset: {failure}", metadata={"callback_body": MetadataValue.json(body if isinstance(body, (dict, list)) else {"raw": body})})
            output = _ci_get(body, "Output")
            md["callback_body"] = MetadataValue.json(body if isinstance(body, (dict, list)) else {"raw": str(body)[:2000]})
            if output is not None:
                md["callback_output"] = MetadataValue.json(output if isinstance(output, (dict, list)) else {"value": output})
            return MaterializeResult(metadata=md)

        return Definitions(assets=[webhook_callback])
