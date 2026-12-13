# `DynamicsCrmResourceComponent`

Self-contained **Microsoft Dynamics 365 (Dataverse) Web API workhorse**. Azure AD OAuth 2.0 `client_credentials` auth, retries on 401 (token refresh) / 429 / 5xx. Read/write convenience methods for downstream components — no dependency on any third-party Dagster integration package.

## Why this exists

Consumed by:
- **`dynamics_crm_record_upsert`** — reverse-ETL sink using Dataverse's native alternate-key upsert.
- Custom Dagster asset code that needs ad-hoc Dataverse Web API reads/writes.

`dynamics_crm_ingestion` (dlt-backed bulk pull) builds its own inline OAuth token and does NOT use this resource.

## Auth: Azure AD OAuth 2.0 `client_credentials` grant

```
POST https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token
    grant_type=client_credentials
    client_id=<client_id>
    client_secret=<client_secret>
    scope={org_url}/.default
```

Headless, no browser. The returned bearer token is sent on every subsequent call to `{org_url}/api/data/{api_version}/...`.

### Setup checklist

1. **Azure AD (Entra ID) app registration** — create one, generate a client secret, note the tenant ID / client ID.
2. **Dataverse Application User** — in the Power Platform Admin Center, open the target environment → *Settings → Users + permissions → Application users* → add a new one backed by the app registration's client ID.
3. **Security role** — assign the Application User a security role (e.g. *System Administrator* for testing, or a scoped custom role for production) covering the entities this resource will read/write.

> **Important correction vs. the common assumption:** access here is governed entirely by the **Application User + its security role**, not by an "API permissions" block on the Azure AD app registration. Entra happily issues an access token for the Dataverse resource (`{org_url}/.default`) even with zero API permissions configured on the registration — Dataverse is the one that authorizes (or 403s) each call, based on whether an Application User exists for that client ID and what its security role allows. Don't waste time hunting for a "Dynamics CRM" permission to grant in Entra; the Application User step is the one that actually matters.

### Other auth types and bypass headers

`auth_type: certificate` (`client_id_env_var` + `certificate_path_env_var`
[+ `certificate_password_env_var`]), `managed_identity` (`client_id_env_var` optionally picks a
user-assigned identity) and `default_credential` (DefaultAzureCredential) use the
`azure-identity` package (`pip install azure-identity`). `bypass_business_logic: CustomSync`
(or `CustomAsync`, or both) sends `MSCRM.BypassBusinessLogicExecution`;
`bypass_power_automate_flows: true` sends `MSCRM.SuppressCallbackRegistrationExpanderJob: true`.

`get_entity_set_name('account')` and `get_alternate_key_attributes('account', key_name)` read
Dataverse metadata (EntityDefinitions).

## Upsert-by-alternate-key mechanics

Dataverse's native create-or-update:

```
PATCH {org_url}/api/data/{api_version}/{entity_set}({key}='{value}')
```

- `{key}` must be a pre-defined **Alternate Key** on the table (maker portal → table → *Keys*) — not just any column.
- Composite (multi-column) alternate keys are supported: `(key1=val1,key2=val2)`.
- **Without** `Prefer: return=representation`: Dataverse always returns `204 No Content`, for *both* create and update — the two are indistinguishable from the status code, and the `OData-EntityId` response header echoes back the same alternate-key reference you sent, not the row's real GUID.
- **With** `Prefer: return=representation` (this resource's default): `201 Created` (new row) or `200 OK` (existing row updated), with the full row — including its GUID primary-key attribute — in the response body. This is the only reliable way to learn created-vs-updated *and* recover the real GUID in one round trip.

Every JSON body this resource sends (`post`, `patch`, `upsert_by_key`) converts values the Web API
takes but `json` can't serialize: datetimes, dates and times (pandas `Timestamp` included) to ISO 8601,
`Decimal` to a number, `UUID` to text, bytes to base64. In an alternate key, a `Decimal` or `UUID` value
is written unquoted (`(id=12345678-...)`, `(amount=2.50)`).

`upsert_by_key()` wraps this and returns `{"action": "created" | "updated" | "unknown", "id": <guid-or-None>}` (mirroring `salesforce_resource.upsert_record()`'s return shape). `"unknown"` only happens if you explicitly pass `prefer_representation=False`.

## No native bulk upsert — `$batch` exists but isn't implemented here

Unlike Salesforce (`/composite/sobjects`, Bulk 2.0), Dataverse has no single-call bulk/composite upsert endpoint. An OData `$batch` endpoint does exist (`POST {org_url}/api/data/{api_version}/$batch`, `multipart/mixed` bodies, optionally grouped into atomic "changesets" of up to 1,000 operations), but using it means hand-building and parsing raw MIME multipart request/response bodies — real complexity for a win that's about HTTP round-trip count, not server-side parallelism the way Salesforce's Bulk 2.0 is. This resource (and `dynamics_crm_record_upsert`) issues one PATCH per row. `$batch` is a documented, not-yet-implemented future optimization, not a fake "composite mode."

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `org_url` | `str` | Dynamics 365 organization URL, e.g. 'https://myorg.crm.dynamics.com'. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"dynamics_crm"` | Resource key. Other components reference it via this name. |
| `client_id_env_var` | `str` | `"DYNAMICS_CLIENT_ID"` | Env var holding the Azure AD app registration's client ID. For auth_type 'managed_identity', optionally a user-assigned identity's client ID (an unset env var means the system-assigned identity). |
| `client_secret_env_var` | `str` | `"DYNAMICS_CLIENT_SECRET"` | Env var holding the Azure AD app registration's client secret (auth_type 'client_secret'). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `api_version` | `str` | `"v9.2"` | Dataverse Web API version segment (e.g. 'v9.2'). |
| `max_retries` | `int` | `3` | Retry attempts on 429 / 5xx + one on 401 (token refresh). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `tenant_id` | `str` | — | Azure AD (Entra ID) tenant ID. Required for auth_type 'client_secret' and 'certificate'. |
| `auth_type` | `str` | `"client_secret"` | 'client_secret' (default: OAuth2 client_credentials with client_id_env_var + client_secret_env_var), 'certificate' (service principal with a certificate: client_id_env_var + certificate_path_env_var [+ certificate_passwo… _(full docs in schema.json + component README)_ |
| `certificate_path_env_var` | `str` | — | auth_type 'certificate': env var holding the path to the PEM or PFX certificate file (with its private key). |
| `certificate_password_env_var` | `str` | — | auth_type 'certificate': env var holding the certificate's password, if it has one. |
| `bypass_business_logic` | `str` | — | Sends the MSCRM.BypassBusinessLogicExecution header on every request: 'CustomSync', 'CustomAsync' or 'CustomSync,CustomAsync' (skips custom plug-ins / workflows). The calling user needs the prvBypassCustomBusinessLogic p… _(full docs in schema.json + component README)_ |
| `bypass_power_automate_flows` | `bool` | `false` | Sends 'MSCRM.SuppressCallbackRegistrationExpanderJob: true' on every request, so Dataverse doesn't trigger Power Automate flows for these writes (BypassPowerAutomateFlows). Default False: not sent. |
| `request_timeout_seconds` | `int` | `60` | Per-request timeout in seconds. |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.DynamicsCrmResourceComponent
attributes:
  resource_key: dynamics_crm
  org_url: "https://myorg.crm.dynamics.com"
  tenant_id: "${DYNAMICS_TENANT_ID}"

  client_id_env_var:     DYNAMICS_CLIENT_ID
  client_secret_env_var: DYNAMICS_CLIENT_SECRET

  api_version: "v9.2"
```

## Convenience methods

- `get(path, params)` — GET, relative to `{org_url}/api/data/{api_version}/`.
- `post(path, json_body)` — POST.
- `patch(path, json_body, prefer_representation=True)` — raw PATCH, returns `{'status_code', 'body', 'odata_entity_id'}`.
- `delete(path)` — DELETE.
- **`upsert_by_key(entity_set, key_name_or_names, key_value_or_values, body)`** — native alternate-key upsert. `key_name_or_names` / `key_value_or_values` accept either scalars (simple key) or parallel lists (composite key). Returns `{"action": "created"|"updated"|"unknown", "id": ...}`.

## Pairs with

- **`dynamics_crm_record_upsert`** — reverse-ETL sink using this resource's `upsert_by_key()`.
- **`dynamics_crm_ingestion`** — dlt-based bulk pull (builds its own inline OAuth token, doesn't use this resource).

## What doesn't work here

Interactive OAuth flows (Authorization Code, device code) DO NOT work in Dagster resources — the code-location process has no browser and no user context. `client_credentials` is the only flow this resource supports, which is also Microsoft's own recommendation for unattended service-to-service integrations.
