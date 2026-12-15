# Webhook With Callback

Send a request that carries a one-off callback URL, then wait for the called service to call that
URL back. It is the ADF / Synapse **WebHook activity**: the callback URL is added to the JSON body
as `callBackUri`, the activity waits up to its `timeout` (10 minutes by default), and with
`reportStatusOnCallBack` the callback's `StatusCode` / `Error` decide whether it failed.

## How it works

1. A callback URL is made: `<callback_base_url>/<random token>` (the token makes it unguessable;
   nothing else authenticates the callback).
2. The request (`POST` by default) goes to `url` with `body` plus `callback_uri_property`
   (default `callBackUri`). A non-2xx response fails the asset at once.
3. The asset waits for a POST / PUT on the callback URL, up to `timeout`.
4. With `report_status_on_callback: true`, a callback body with `StatusCode` >= 400 or an `Error`
   object (`{ErrorCode, Message}`) fails the asset (keys matched without regard to case). The
   body's `Output` is recorded as `callback_output` metadata, the whole body as `callback_body`.

## Receiving the callback

| `callback_mode` | What listens | `callback_base_url` |
|---|---|---|
| `listen` (default) | the asset itself, on `listen_host:listen_port`, only while it waits | the URL the called service reaches that port by (reverse proxy, ingress, tunnel). Unset: `http://<advertise_host>:<port>` |
| `inbox` | an always-on `webhook_inbox_receiver` that appends each request to a JSONL inbox | the receiver's public URL; the asset waits for an inbox line whose `path` ends with its token |

Use `inbox` when runs execute somewhere a caller cannot reach (a run worker pod with no ingress);
use `listen` with a fixed `listen_port` and a route to it otherwise.

## Example

```yaml
type: dagster_community_components.WebhookCallbackAssetComponent
attributes:
  asset_name: refresh_scoring_model
  url: https://example.com/api/jobs
  body: {job: nightly_scoring}
  header_env_vars: {x-functions-key: JOBS_API_KEY}
  timeout: "00:30:00"
  report_status_on_callback: true
  callback_base_url: https://hooks.example.com/dagster
  listen_port: 8085
```

Secrets go in `header_env_vars` (`{header: env var}`), read at run time; `headers` is for literal
values only.

## Authentication (ADF WebHook `authentication`)

With no `resource_key` the request carries only `headers` / `header_env_vars` (unchanged default).
For anything more, define an `http_resource` and name it in `resource_key`: the request is sent
through that resource's `requests` session, so its auth modes apply exactly as they do everywhere
else (one implementation, no copy), and a relative `url` is joined to its `base_url`.
`headers` / `header_env_vars` are still added on top. Every credential stays in an env var.

| ADF WebHook `authentication.type` | `http_resource` settings |
|---|---|
| `MSI` (`resource`) | `auth_type: azure_managed_identity`, `azure_scope: <resource>` (a bare resource gets `/.default`), optional `azure_managed_identity_client_id` (user-assigned identity) |
| `ServicePrincipal` with a secret (`userTenant`, `username`, `password`, `resource`) | `auth_type: oauth2_client_credentials`, `oauth2_token_url: https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token`, `oauth2_client_id: <app id>`, `oauth2_client_secret_env_var: <env var>`, `oauth2_scope: <resource>/.default` |
| `ServicePrincipal` with a certificate (`pfx`) | `auth_type: azure_client_certificate`, `azure_tenant_id`, `azure_client_id`, `azure_client_certificate_env_var` (+ `_password_env_var`), `azure_scope: <resource>` |
| `Basic` | `auth_type: basic`, `auth_username_env_var`, `auth_password_env_var` |
| `ClientCertificate` (`pfx`, mutual TLS) | `client_cert_pfx_env_var` (+ `client_cert_password_env_var`); combines with any `auth_type` |
| (bearer token / API key) | `auth_type: bearer` + `auth_token_env_var`, or `auth_header_env_var` (+ `auth_header_name`) |

```yaml
# defs/http/component.yaml
type: dagster_community_components.HTTPResourceComponent
attributes:
  resource_key: jobs_api
  base_url: https://jobs.example.com
  auth_type: azure_managed_identity
  azure_scope: api://jobs-api          # ADF MSI "resource"
---
# defs/refresh/component.yaml
type: dagster_community_components.WebhookCallbackAssetComponent
attributes:
  asset_name: refresh_scoring_model
  resource_key: jobs_api
  url: /api/jobs                       # joined to the resource's base_url
  body: {job: nightly_scoring}
  callback_base_url: https://hooks.example.com/dagster
  listen_port: 8085
```

The callback itself is still authenticated only by its unguessable token, as in ADF.

## Validation

`unit`: `tests/test_webhook_callback_asset.py` runs the asset against a real local callee
(stdlib `http.server`) that answers the request and then calls the callback URL, over real
sockets, in both modes, including through a real `http_resource` (basic auth, base_url join)
and a stub resource whose session carries a bearer token. The Azure token paths are
http_resource's own (tested there); they were not run against Entra ID from this component. The ADF callback body shape (`StatusCode`, `Error`, `Output`) is taken from
Microsoft's WebHook activity documentation; it has not been run against Azure Data Factory itself.

## Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_name` | `str` | required | Dagster asset key. |
| `url` | `str` | required | URL the request is sent to. |
| `method` | `str` | `POST` | `POST`, `PUT` or `PATCH`. |
| `body` | `dict` | — | JSON object sent; the callback URL is added to it. |
| `headers` | `dict` | — | Literal headers. |
| `header_env_vars` | `dict` | — | `{header: env var}` read at run time. |
| `resource_key` | `str` | — | Key of an `http_resource` the request is sent through (its auth + base_url). |
| `callback_uri_property` | `str` | `callBackUri` | Body property carrying the callback URL. |
| `timeout` | `str` | `00:10:00` | Wait for the callback: `HH:MM:SS`, `D.HH:MM:SS` or seconds. |
| `report_status_on_callback` | `bool` | `false` | Fail on a callback `StatusCode` >= 400 or `Error`. |
| `request_timeout_seconds` | `float` | `60` | Timeout for sending the request. |
| `callback_mode` | `str` | `listen` | `listen` or `inbox`. |
| `callback_base_url` | `str` | — | Public prefix of the callback URL (required for `inbox`). |
| `listen_host` / `listen_port` / `advertise_host` | | `0.0.0.0` / `0` / `127.0.0.1` | `listen` mode binding. |
| `inbox_path` / `poll_interval_seconds` | | — / `2` | `inbox` mode. |
| `dry_run` | `bool` | `false` | Log the request; send nothing. |
| `group_name`, `description`, `deps`, `owners`, `kinds` | | | Asset metadata. |
