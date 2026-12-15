# `SalesforceResourceComponent`

Self-contained **Salesforce REST API workhorse**. Four auth modes (password grant, JWT Bearer, SOAP login, client credentials), retries on 401 (token refresh) / 429 / 5xx. Read + write convenience methods for downstream components — no dependency on any third-party Dagster integration package.

## Why this exists

Consumed by:
- **`salesforce_record_upsert`** — reverse-ETL sink using Salesforce's native External-ID upsert (composite + Bulk 2.0 modes).
- Custom Dagster asset code that needs SOQL queries or SObject CRUD.

`salesforce_ingestion` (dlt-backed bulk pull) has its own dlt configuration and does NOT use this resource.

## Auth modes

Pick one via `auth_mode`. All are headless — no browser required.

### `auth_mode: password` (default) — OAuth 2.0 password grant

```
POST /services/oauth2/token
    grant_type=password
    client_id=<consumer_key>
    client_secret=<consumer_secret>
    username=<username>
    password=<password><security_token>   # concatenated
```

Simple. Works everywhere. **But Salesforce is deprecating password grant for newly created orgs** — for future-proofing, use JWT Bearer instead.

Requires: Connected App consumer key + secret, Salesforce user password, optional security token (IP-restricted orgs).

### `auth_mode: jwt_bearer` — OAuth 2.0 JWT Bearer flow

```
POST /services/oauth2/token
    grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer
    assertion=<signed JWT>
```

The component builds a JWT with `iss=consumer_key`, `sub=username`, `aud=https://{domain}.salesforce.com`, `exp=now+180s`, signs it RS256 with your private key, and exchanges it for an access token. **No password stored anywhere.**

Requires:
- A **Connected App** with a **Digital Certificate** uploaded (Setup → App Manager → the app → Digital Certificates).
- The **matching RSA private key** in PEM format, held in an env var (`private_key_pem_env_var`).
- Consumer key from the Connected App.
- The user in `username` must be pre-authorized for the Connected App (Setup → Manage → Manage Profiles / Permission Sets).

This is Salesforce's recommended headless auth for new orgs.

### `auth_mode: soap` — SOAP API login (no Connected App)

```
POST https://{domain}.salesforce.com/services/Soap/u/{api_version}
    SOAPAction: login
    <login><username>…</username><password>password + security token</password></login>
```

The returned `sessionId` is used as the Bearer token and `serverUrl` gives the instance URL. Requires `password_env_var` (and `security_token_env_var` for IP-restricted orgs); `consumer_key_env_var` is not needed. Salesforce is retiring SOAP `login()` in newer API versions, so prefer `jwt_bearer` where you can.

### `auth_mode: client_credentials` — OAuth 2.0 client-credentials flow

```
POST https://{domain}.salesforce.com/services/oauth2/token
    grant_type=client_credentials
    client_id=<consumer_key>
    client_secret=<consumer_secret>
```

The response's `access_token` and `instance_url` are used exactly like the other OAuth modes. No user password: Salesforce runs the calls as the Connected App's **Run As** user (Connected App → Manage → Edit Policies → Client Credentials Flow → Run As). `username` is not needed.

Requires `consumer_key_env_var` and `consumer_secret_env_var`, and `domain` set to the org's **My Domain** (`mycompany.my`, or `mycompany--sbx.sandbox.my` for a sandbox): Salesforce does not serve this grant on `login.salesforce.com` / `test.salesforce.com`. This is the equivalent of ADF's SalesforceV2 linked service with `authenticationType: OAuth2ClientCredential` (the host of its `environmentUrl` gives `domain`).

```yaml
type: dagster_community_components.SalesforceResourceComponent
attributes:
  resource_key: salesforce
  auth_mode: client_credentials
  consumer_key_env_var:    SF_CONSUMER_KEY
  consumer_secret_env_var: SF_CONSUMER_SECRET
  domain: mycompany.my
```

## Reading and bulk methods

- `soql(query, include_deleted=False)` — REST query, following `nextRecordsUrl`; `include_deleted=True` calls `/queryAll` (deleted and archived records too).
- `bulk_query(query, include_deleted=False)` — Bulk API 2.0 query job (`queryAll` when `include_deleted`): create, poll until `JobComplete`, download every CSV results page (`Sforce-Locator`), return a list of row dicts (values are strings).
- `bulk_insert(sobject, records)`, `bulk_upsert(sobject, ext_id_field, records)`, `bulk_ingest(sobject, records, operation=...)` — Bulk API 2.0 ingest jobs (`insert`, `update`, `upsert`, `delete`, `hardDelete`).

## Connected App setup

Common to both modes:

- Setup → App Manager → New Connected App.
- Enable OAuth Settings; add scopes `api`, `refresh_token`, `offline_access` (at minimum).

Password mode additionally requires:
- Under *"Grant Access Using"*, check *"Username-Password Flows"*.
- User's security token — reset via *Personal Info → Reset My Security Token*.

JWT Bearer mode additionally requires:
- Generate an RSA keypair (`openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -keyout key.pem -out cert.pem`).
- Upload `cert.pem` under the Connected App's Digital Certificates section.
- Store `key.pem` contents in the env var referenced by `private_key_pem_env_var`.
- Pre-authorize the user in the Connected App's Manage Profiles/Permission Sets.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `username` | `str` | Salesforce username (usually an email). Required for auth_mode 'password', 'jwt_bearer' and 'soap'; not used by 'client_credentials'. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"salesforce"` | Resource key. Other components reference it via this name. |
| `password_env_var` | `str` | — | Env var holding the Salesforce password. Required when auth_mode='password'. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `api_version` | `str` | `"58.0"` | Salesforce REST API version, e.g. '58.0'. Bump when you rely on newer surface. A number is accepted too (Dagster's YAML rendering turns a quoted '43.0' into the float 43.0) and kept with one decimal: 43 / 43.0 -> '43.0'… _(full docs in schema.json + component README)_ |
| `max_retries` | `int` | `3` | Retry attempts on 429 / 5xx (exponential backoff, capped at 10s) + one on 401 (token refresh). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `auth_mode` | `str` | `"password"` | OAuth flow: 'password' (default; legacy but universal), 'jwt_bearer' (modern headless; SF-recommended for new orgs), or 'soap' (SOAP API login with username + password + security token; no Connected App, so consumer_key_… _(full docs in schema.json + component README)_ |
| `security_token_env_var` | `str` | — | Env var holding the Salesforce security token (password grant only). Appended to the password at auth time. Required for IP-restricted orgs; leave unset for orgs with IP-relaxed access. |
| `consumer_secret_env_var` | `str` | — | Env var holding the Connected App Consumer Secret. Required when auth_mode is 'password' or 'client_credentials'. Not used for JWT Bearer. |
| `consumer_key_env_var` | `str` | — | Env var holding the Connected App Consumer Key (from Setup → App Manager). Required for auth_mode 'password', 'jwt_bearer' and 'client_credentials'; not used by 'soap'. |
| `private_key_pem_env_var` | `str` | — | Env var holding the RSA private key PEM content (full '-----BEGIN RSA PRIVATE KEY-----' block through '-----END ...-----'). Whose matching cert has been uploaded to the Connected App under Digital Certificates. Required… _(full docs in schema.json + component README)_ |
| `jwt_subject` | `str` | — | JWT `sub` claim — the Salesforce user the assertion authorizes as. Defaults to `username`. Only used when auth_mode='jwt_bearer'. |
| `jwt_audience` | `str` | — | JWT `aud` claim — SF token endpoint host. Defaults to `https://{domain}.salesforce.com`. Only used when auth_mode='jwt_bearer'. |
| `domain` | `str` | `"login"` | Salesforce login domain — `login` for production, `test` for sandbox, or `mycompany.my` for custom domains. Used to construct `https://<domain>.salesforce.com/services/oauth2/token`. |
| `request_timeout_seconds` | `int` | `60` | Per-request timeout in seconds. |

[//]: # (FIELDS:END)

## Example (password grant, production org)

```yaml
type: dagster_community_components.SalesforceResourceComponent
attributes:
  resource_key: salesforce
  username: svc-account@mycompany.com
  auth_mode: password

  password_env_var:        SF_PASSWORD
  security_token_env_var:  SF_SECURITY_TOKEN   # optional (IP-restricted orgs)
  consumer_key_env_var:    SF_CONSUMER_KEY
  consumer_secret_env_var: SF_CONSUMER_SECRET

  domain: login          # 'login' (prod), 'test' (sandbox), 'mycompany.my' (custom)
  api_version: "58.0"
```

## Example (JWT Bearer)

```yaml
type: dagster_community_components.SalesforceResourceComponent
attributes:
  resource_key: salesforce
  username: svc-account@mycompany.com
  auth_mode: jwt_bearer

  consumer_key_env_var:    SF_CONSUMER_KEY
  private_key_pem_env_var: SF_PRIVATE_KEY_PEM   # full '-----BEGIN...-----' block

  domain: login
```

Set the env var to the whole PEM including begin/end markers:

```bash
export SF_PRIVATE_KEY_PEM="$(cat /path/to/key.pem)"
```

## Convenience methods

Read:
- `describe_sobject(sobject)` — field metadata for an SObject.
- `soql(query, batch_size, max_records)` — iterate every record from a SOQL query, transparently following `nextRecordsUrl`.
- `get_record(sobject, id)` — GET single by Id.
- `find_record(sobject, ext_id_field, ext_id_value)` — GET single by external Id.

Write:
- `create_record(sobject, body)` — POST.
- `update_record(sobject, id, body)` — PATCH by Id.
- `upsert_record(sobject, ext_id_field, ext_id_value, body)` — native External-ID upsert.
- `composite_upsert(sobject, ext_id_field, records)` — batch upsert up to 200 records per call.
- **`bulk_upsert(sobject, ext_id_field, records)` — Bulk 2.0 async ingest job**. 10-100x faster than composite for >200-row loads; Salesforce chunks + parallelizes server-side. Submits + polls to completion; returns aggregate counts.
- `delete_record(sobject, id)` — DELETE by Id.

## Pairs with

- **`salesforce_record_upsert`** — reverse-ETL sink using this resource. Toggle `use_bulk: true` for Bulk 2.0 mode on large loads.
- **`salesforce_ingestion`** — dlt-based bulk pull (uses its own dlt config, doesn't touch this resource).

## What doesn't work here

Interactive OAuth flows (Authorization Code, PKCE) DO NOT work in Dagster resources — the code-location process has no browser. Use `password`, `jwt_bearer`, `client_credentials` or `soap`; all are headless.
