"""MicrosoftAdvertisingIngestionComponent -- Ingest Microsoft Advertising (formerly Bing
Ads) Campaign Management data using dlt's generic REST API source.

Microsoft Advertising has no dlt-maintained verified-source package. This component wraps
its REST API directly, same "no official source" pattern as eclinicalworks_ingestion in
this directory.

Two things worth knowing up front, confirmed via Microsoft's own 2026 migration
announcements (https://learn.microsoft.com/en-us/advertising/guides/migrate-to-rest,
https://about.ads.microsoft.com/en/blog/post/april-2026/evolving-the-microsoft-advertising-api-platform):

1. **The REST API is NOT resource-oriented REST -- it's RPC-over-HTTP.** Every call is a
   POST to a `{ServiceName}/v13/{OperationName}` path (e.g.
   `CampaignManagement/v13/GetCampaignsByAccountId`), with a JSON body mirroring the old
   SOAP operation's parameters, and the response is a JSON object carrying the SOAP
   operation's result shape (e.g. `{"Campaigns": [...]}`). This is confirmed from
   Microsoft's own migration guide and operation reference pages; it is NOT a guess.
2. **The exact REST *header* names for auth context (developer token, customer id,
   account id) are confirmed for the SOAP SDK's header set, but Microsoft's REST docs for
   the equivalent HTTP headers were not independently confirmed while researching this
   component** -- only a community report of a working REST call to
   `CampaignManagement/v13/GetCampaignsByAccountId`. This component sends them as
   `DeveloperToken`, `CustomerAccountId`, `CustomerId`, and `Authorization: Bearer
   {access_token}` (the SOAP header names, PascalCase, carried over as HTTP headers --
   Microsoft's own REST migration guide describes REST bodies as "mirroring" the SOAP
   element names). **Confirm these against a real account/response before depending on
   this in production** -- same honesty standard as eclinicalworks_ingestion's base-URL
   caveat.

**Scoped OUT, explicitly, not silently**: the Reporting service (async submit-report /
poll-status / download-file lifecycle, a materially different shape than a paginated GET/
POST resource) and the Bulk service (TSV-at-scale uploads/downloads). Both would need
their own dedicated async-polling implementation, not a straightforward REST resource --
a reasonable follow-up, not attempted here. SOAP-only operations with no REST equivalent
are out of scope by definition (Microsoft's own migration guide says the REST surface
covers Campaign Management; other services are migrating on Microsoft's own timeline,
with SOAP fully retiring 2027-01-31).

Covers Campaign Management's three core read operations: `GetCampaignsByAccountId`,
`GetAdGroupsByCampaignId` (one call per returned campaign), and `GetAdsByAdGroupId` (one
call per returned ad group) -- a real parent/child fan-out, same shape as any other
hierarchical ads-platform API in this repo.

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame.
Set `destination` to persist directly to any dlt-supported destination
(snowflake, bigquery, postgres, filesystem, etc.). See
`assets/ingestion/DESTINATIONS.md` for the full configuration reference.
"""

import os
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd
import dlt
from dagster import (
    EnvVar,
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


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
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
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


# BEGIN Microsoft identity platform OAuth2 refresh-token grant (inlined per component)
def exchange_refresh_token(tenant_id: str, client_id: str, client_secret: str, refresh_token: str, scope: str) -> Dict[str, Any]:
    """POSTs the Microsoft identity platform (Azure AD) OAuth2 refresh-token grant and
    returns its answer: access_token, expires_in and a new refresh_token. Confirmed endpoint shape against Microsoft's own
    identity-platform docs: `https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token`,
    grant_type=refresh_token. Raises requests.HTTPError (an environment/auth error -- the
    caller should NOT treat this as a bad-data/quarantine case) on a non-2xx response."""
    import requests as _requests

    token_endpoint = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    resp = _requests.post(
        token_endpoint,
        data={
            "grant_type": "refresh_token",
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "scope": scope,
        },
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    resp.raise_for_status()
    return resp.json()
# END Microsoft identity platform OAuth2 refresh-token grant


_RESOURCE_TYPES = {"campaigns", "ad_groups", "ads"}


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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class MicrosoftAdvertisingIngestionComponent(Component, Model, Resolvable):
    """Ingest Microsoft Advertising (Bing Ads) Campaign Management data using dlt's generic
    REST API source.

    Example:

        ```yaml
        type: dagster_community_components.MicrosoftAdvertisingIngestionComponent
        attributes:
          asset_name: microsoft_advertising_ingestion
          customer_id: "123456789"
          account_id: "987654321"
          client_id: "${MS_ADS_CLIENT_ID}"
          client_secret_env_var: MS_ADS_CLIENT_SECRET
          refresh_token_env_var: MS_ADS_REFRESH_TOKEN
          developer_token_env_var: MS_ADS_DEVELOPER_TOKEN
        ```
    """

    asset_name: str = Field(description="Name of the asset that will hold the data")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Advertising login in this project (a service_login_resource component). It fills in whichever of these are left empty: tenant_id, client_id, client_secret_env_var, refresh_token_env_var, state_key, account_id.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    tenant_id: str = Field(
        default="common",
        description=(
            "Microsoft identity platform (Azure AD) tenant id for your app registration's "
            "token endpoint, e.g. a GUID, or 'common'/'organizations'/'consumers' for a "
            "multi-tenant app registration. Microsoft Advertising accounts are most often "
            "registered as multi-tenant apps, so 'common' (the default) is correct unless "
            "your app registration is single-tenant."
        ),
    )
    client_id: Optional[str] = Field(default=None, description="OAuth 2.0 client (application) ID from your Microsoft Entra ID (Azure AD) app registration.")
    client_secret_env_var: Optional[str] = Field(default=None, description="Env var holding the OAuth 2.0 client secret from your app registration.", json_schema_extra={"ui:widget": "env_var"})
    refresh_token_env_var: Optional[str] = Field(default=None, 
        description=(
            "Env var holding a user-consented OAuth refresh token (obtained once via the "
            "Microsoft identity platform's authorization-code flow with scope "
            "'https://ads.microsoft.com/msads.manage offline_access' -- this one-time "
            "interactive consent step is not performed by this component). Refresh tokens "
            "expire after 90 days of inactivity (confirmed against Microsoft's own token-"
            "refresh docs) -- re-run the consent flow if calls start failing with "
            "AADSTS700082/invalid_grant."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    oauth_scope: str = Field(
        default="https://ads.microsoft.com/msads.manage offline_access",
        description="OAuth scope requested on refresh. Microsoft's docs are inconsistent about 'msads.manage' vs 'ads.manage' across different guide pages -- confirm the exact scope your app registration was granted before changing this default.",
    )
    developer_token_env_var: str = Field(description="Env var holding your Microsoft Advertising developer token (one universal token per application, issued instantly via the Microsoft Advertising Developer Portal).", json_schema_extra={"ui:widget": "env_var"})
    customer_id: str = Field(description="Microsoft Advertising CustomerId (the manager/customer account identifier) that owns account_id.")
    account_id: Optional[str] = Field(default=None, description="Microsoft Advertising AccountId to extract campaign data from.")

    campaign_type: str = Field(
        default="Search",
        description="Microsoft Advertising CampaignType filter for GetCampaignsByAccountId (e.g. 'Search', 'Shopping', 'DynamicSearchAds', 'Audience', 'Hotel'). The API defaults to 'Search' if unset, so this is set explicitly rather than relying on that implicit default.",
    )
    resources: str = Field(
        default="campaigns,ad_groups,ads",
        description=(
            "Comma-separated resources to extract: 'campaigns' (GetCampaignsByAccountId), "
            "'ad_groups' (GetAdGroupsByCampaignId, one call per campaign returned), 'ads' "
            "(GetAdsByAdGroupId, one call per ad group returned -- requires 'ad_groups' "
            "also be selected, since ad group ids come from that resource)."
        ),
    )

    asset_shape: Literal["single", "multi_asset"] = Field(
        default="single",
        description=(
            "Whether everything goes into one table or each kind of data gets its own. 'single': one table, "
            "with a column (`_resource_type`) saying which kind of data each row is. 'multi_asset': a "
            "separate table for each kind of data, which you can run and schedule on its own."
        ),
    )
    on_schema_change: Literal["allow_all", "allow_new_columns", "block_all"] = Field(
        default="allow_all",
        description=(
            "What to do when incoming data's shape differs from the destination table's "
            "established schema. 'allow_all' (default): accept any change. "
            "'allow_new_columns': accept new columns, reject a column's data type changing. "
            "'block_all': reject both. A rejected change fails the run with a clear error."
        ),
    )
    hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to pseudonymize (salted SHA-256, hex-encoded) before the data "
            "reaches the destination -- same deterministic-hashing pattern dlt's own docs "
            "recommend for PII (https://dlthub.com/docs/general-usage/customising-pipelines/"
            "pseudonymizing_columns). A column missing from a given resource's rows is "
            "skipped, not an error. Requires hash_salt or hash_salt_env_var."
        ),
    )
    hash_salt: Optional[str] = Field(
        default=None,
        description=(
            "Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns "
            "is set -- a hardcoded/shared salt would let the hash be reversed by dictionary "
            "attack on common values. Use \"{{ env.VAR_NAME }}\" for the inline form. Keep it "
            "stable across runs: changing it changes every hash."
        ),
    )
    hash_salt_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    exclude_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to drop from every row before it reaches the destination. "
            "Applied before hash_columns (so a column in both ends up excluded, not "
            "hashed-then-excluded). A column missing from a given resource's rows is "
            "skipped, not an error, matching hash_columns."
        ),
    )
    max_rows_per_resource: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many rows each resource loads. Unset (default): no cap. This still "
            "loads real rows into the real destination -- it is not a dry run or a preview "
            "-- meant for a first run to check a connection and the shape of the data "
            "cheaply, not for routine use. Never applied unless you set it."
        ),
    )

    # --- Destination fields (see ../DESTINATIONS.md) --------------------------

    destination: Optional[str] = Field(
        default=None,
        description=(
            "dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', "
            "'redshift', 'filesystem', 'duckdb', 'databricks', 'athena'). Leave empty for "
            "in-memory DuckDB -> DataFrame mode."
        ),
    )
    dataset_name: Optional[str] = Field(default=None, description="Target dataset/schema in the destination. Defaults to the asset name.")
    persist_only: bool = Field(
        default=False,
        description="If True with destination set: emit a MaterializeResult and skip DataFrame return. If False: query the destination back into a DataFrame (SQL destinations only).",
    )
    destination_credentials_url: Optional[str] = Field(default=None, description="Inline connection string passed to dlt's destination factory. If unset, dlt resolves credentials from env vars -- see ../DESTINATIONS.md.")
    destination_credentials_env_var: Optional[str] = Field(default=None, description="Alternative to destination_credentials_url: name of an env var holding the connection string.", json_schema_extra={"ui:widget": "env_var"})
    bucket_url: Optional[str] = Field(
        default=None,
        description="Bucket/path URL for filesystem-shaped storage. Required when destination='filesystem'. Also used as the staging area for destination='databricks'/'athena'.",
    )
    destination_file_format: Optional[str] = Field(
        default=None,
        description=(
            "File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' "
            "(parquet needs the pyarrow package). Files are then written uncompressed, one folder "
            "per table, so they open directly. Leave empty for dlt's default, gzipped JSON lines."
        ),
        json_schema_extra={"enum": ["csv", "jsonl", "parquet"]},
    )
    athena_query_result_bucket: Optional[str] = Field(default=None, description="Optional S3 path where Athena writes query results. Only used when destination='athena'.")

    # --- Standard asset metadata -----------------------------------------------

    description: Optional[str] = Field(default=None, description="Asset description")
    group_name: Optional[str] = Field(default="microsoft_advertising_ingestion", description="Asset group for organization")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    include_preview_metadata: bool = Field(default=True, description="Include sample data preview in metadata")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows to include in the preview metadata when include_preview_metadata is True.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this asset depends on.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="Passed through to the underlying partitions definition.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying partitions definition.")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format. Required for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static or multi partitioning.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partition spec. Overrides flat fields when set.")
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current static/dynamic partition key.",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill strategy for a partitioned asset. 'single_run' materializes a whole backfill range in one run "
            "(rows are filtered to the whole range); 'multi_run' launches one run per partition, optionally capped by "
            "backfill_policy_max_partitions_per_run. Unset keeps Dagster's default. Needs a partition-range-aware IO "
            "manager for single_run."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1).",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")
    write_disposition: Optional[Literal["append", "replace", "merge"]] = Field(default=None, description="Override the dlt write disposition for every table this component loads. Unset (default): each resource keeps the disposition its source gives it. 'merge' needs a primary key on the resource.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_resources(self):
        requested = [r.strip() for r in self.resources.split(",") if r.strip()]
        unknown = [r for r in requested if r not in _RESOURCE_TYPES]
        if unknown:
            raise ValueError(
                f"microsoft_advertising_ingestion: unrecognized resource(s) {unknown!r} -- "
                f"known resources are {sorted(_RESOURCE_TYPES)}."
            )
        if "ads" in requested and "ad_groups" not in requested:
            raise ValueError(
                "microsoft_advertising_ingestion: resources='ads' requires 'ad_groups' also "
                "be selected -- ad group ids (needed to call GetAdsByAdGroupId) come from "
                "that resource."
            )
        return self

    def _resolve_destination(self):
        if not self.destination:
            return "duckdb"
        creds = None
        if self.destination_credentials_url:
            creds = self.destination_credentials_url
        elif self.destination_credentials_env_var:
            creds = EnvVar(self.destination_credentials_env_var).get_value()
        if creds:
            factory = getattr(dlt.destinations, self.destination, None)
            if factory is not None:
                return factory(credentials=creds)
        return self.destination

    def _resolve_destination_with_bucket(self):
        if self.destination == "filesystem" and self.bucket_url:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            if self.destination_file_format:
                # dlt gzips what it writes unless told not to, and a .csv.gz doesn't open in a spreadsheet.
                dlt.config["normalize.data_writer.disable_compression"] = True
                return dlt.destinations.filesystem(
                    bucket_url=self.bucket_url,
                    credentials=creds,
                    preferred_loader_file_format=self.destination_file_format,
                )
            return dlt.destinations.filesystem(bucket_url=self.bucket_url, credentials=creds)
        if self.destination == "athena" and self.athena_query_result_bucket:
            creds = None
            if self.destination_credentials_url:
                creds = self.destination_credentials_url
            elif self.destination_credentials_env_var:
                creds = EnvVar(self.destination_credentials_env_var).get_value()
            athena_kwargs = {"query_result_bucket": self.athena_query_result_bucket}
            if creds:
                athena_kwargs["credentials"] = creds
            return dlt.destinations.athena(**athena_kwargs)
        return self._resolve_destination()

    def _resolve_staging(self):
        if self.destination not in ("databricks", "athena"):
            return None
        if self.bucket_url:
            return dlt.destinations.filesystem(bucket_url=self.bucket_url)
        return "filesystem"

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Microsoft Advertising Ingestion', editable=True)

    def _get_access_token(self) -> str:
        client_secret = EnvVar(self.client_secret_env_var).get_value()
        refresh_token = EnvVar(self.refresh_token_env_var).get_value()
        return _stay_signed_in(
            lambda newest: exchange_refresh_token(self.tenant_id, self.client_id, client_secret, newest, self.oauth_scope),
            refresh_token, self.state_key,
            how={"token_endpoint": f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/v2.0/token", "auth": "form",
                 "client_id": self.client_id, "client_secret_env_var": self.client_secret_env_var, "extra": {"scope": self.oauth_scope}},
        )["access_token"]

    def _build_rest_api_config(self, resources_list, access_token: str, developer_token: str) -> Dict[str, Any]:
        """Builds dlt rest_api_source's config dict against Microsoft Advertising's
        RPC-over-HTTP Campaign Management REST surface: every operation is a POST to
        `CampaignManagement/v13/{OperationName}`, body mirrors the old SOAP operation's
        parameters, response is a JSON object with a top-level array field named after the
        entity (confirmed against Microsoft's own operation reference pages -- e.g.
        GetCampaignsByAccountId's response has a top-level "Campaigns" array)."""
        base_headers = {
            "Authorization": f"Bearer {access_token}",
            "DeveloperToken": developer_token,
            "CustomerId": self.customer_id,
            "CustomerAccountId": self.account_id,
            "Content-Type": "application/json",
        }

        resources: List[Dict[str, Any]] = []

        if "campaigns" in resources_list:
            resources.append({
                "name": "campaigns",
                "endpoint": {
                    "path": "CampaignManagement/v13/GetCampaignsByAccountId",
                    "method": "POST",
                    "json": {"AccountId": self.account_id, "CampaignType": [self.campaign_type], "ReturnAdditionalFields": None},
                    "headers": base_headers,
                    "data_selector": "Campaigns",
                },
            })

        if "ad_groups" in resources_list:
            resources.append({
                "name": "ad_groups",
                "endpoint": {
                    "path": "CampaignManagement/v13/GetAdGroupsByCampaignId",
                    "method": "POST",
                    "json": {"CampaignId": {"type": "resolve", "resource": "campaigns", "field": "Id"}},
                    "headers": base_headers,
                    "data_selector": "AdGroups",
                },
            })

        if "ads" in resources_list:
            resources.append({
                "name": "ads",
                "endpoint": {
                    "path": "CampaignManagement/v13/GetAdsByAdGroupId",
                    "method": "POST",
                    "json": {"AdGroupId": {"type": "resolve", "resource": "ad_groups", "field": "Id"}, "AdTypes": None},
                    "headers": base_headers,
                    "data_selector": "Ads",
                },
            })

        return {
            "client": {"base_url": "https://campaign.api.bingads.microsoft.com/"},
            "resources": resources,
        }

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"tenant_id": "$tenant_id_env_var", "client_id": "$client_id_env_var", "client_secret_env_var": "secret_env_var", "refresh_token_env_var": "refresh_token_env_var", "state_key": "state_key", "account_id": "account"}, required=["client_id", "client_secret_env_var", "refresh_token_env_var", "account_id"], service="Microsoft Advertising")
        component = self
        asset_name = self.asset_name
        description = self.description or "Ingest Microsoft Advertising Campaign Management data using dlt's generic REST API source."
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        destination = self.destination
        dataset_name = self.dataset_name or asset_name
        persist_only = self.persist_only
        on_schema_change = self.on_schema_change
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        _column_lineage_md = _column_lineage_metadata(self)
        resources_list = [r.strip() for r in self.resources.split(",") if r.strip()]
        output_names = {r: f"{asset_name}_{r}" for r in resources_list}

        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "mssql": "mssql", "clickhouse": "clickhouse", "duckdb": "duckdb",
            "motherduck": "duckdb", "databricks": "databricks", "athena": "athena",
            "filesystem": "filesystem", "delta": "delta", "iceberg": "iceberg",
        }
        _inferred_kinds = list(self.kinds or [])
        if destination and destination in _kind_map:
            _inferred_kinds.append(_kind_map[destination])
        if not _inferred_kinds:
            _inferred_kinds = ["microsoftadvertising", "python"]
        _inferred_kinds = list(dict.fromkeys(_inferred_kinds))

        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        owners = self.owners or []

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy as _BackfillPolicy

            _backfill_policy_obj = _BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy as _BackfillPolicy

            _backfill_policy_obj = _BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        def _run_pipeline(context, selected_resources):
            from dlt.sources.rest_api import rest_api_source
            import requests as _requests

            context.log.info(f"microsoft_advertising_ingestion: acquiring OAuth access token for {selected_resources!r}")
            try:
                access_token = component._get_access_token()
            except _requests.HTTPError as e:
                raise RuntimeError(f"microsoft_advertising_ingestion: token acquisition failed (environment/auth error, not a data error): {e}") from e
            developer_token = EnvVar(component.developer_token_env_var).get_value()

            config = component._build_rest_api_config(selected_resources, access_token, developer_token)
            if on_schema_change != "allow_all":
                config["resource_defaults"] = {"schema_contract": _resolve_schema_contract(on_schema_change)}

            pipeline = dlt.pipeline(
                pipeline_name=f"{asset_name}_pipeline",
                destination=component._resolve_destination_with_bucket(),
                staging=component._resolve_staging(),
                dataset_name=dataset_name,
            )
            context.log.info(f"microsoft_advertising_ingestion: extracting {selected_resources!r} for account {component.account_id}")
            source = rest_api_source(config)
            if exclude_columns:
                _apply_exclude_columns(source.resources.values(), exclude_columns)
            if hash_columns:
                _apply_hash_columns(source.resources.values(), hash_columns, hash_salt, hash_salt_env_var)
            if max_rows_per_resource:
                _apply_max_rows_per_resource(source.resources.values(), max_rows_per_resource)
            load_info = pipeline.run(source, **({"write_disposition": self.write_disposition} if self.write_disposition else {}))
            context.log.info(f"microsoft_advertising_ingestion: load complete: {load_info}")
            return pipeline

        if self.asset_shape == "single":
            @asset(pool=self.pool, backfill_policy=_backfill_policy_obj,
                retry_policy=_retry_policy, partitions_def=partitions_def,
                key=AssetKey.from_user_string(asset_name), description=description,
                owners=owners, tags=_all_tags, freshness_policy=_freshness_policy,
                group_name=group_name, deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            )
            def microsoft_advertising_ingestion_asset(context: AssetExecutionContext):
                if _column_lineage_md:
                    context.add_output_metadata(_column_lineage_md)
                pipeline = _run_pipeline(context, resources_list)

                base_metadata = {
                    "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                    "dataset_name": MetadataValue.text(dataset_name),
                    "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                    "resources_requested": MetadataValue.json(resources_list),
                }
                non_sql_destinations = {"filesystem", "delta", "iceberg"}
                is_non_sql = destination in non_sql_destinations
                if persist_only or is_non_sql:
                    if is_non_sql and not persist_only:
                        context.log.warning(f"destination={destination!r} is not SQL-backed; cannot return DataFrame. Set persist_only=true to silence this warning.")
                    return MaterializeResult(metadata=base_metadata)

                all_data = []
                resource_metadata = {}
                with pipeline.sql_client() as client:
                    for r in resources_list:
                        table = r.lower()
                        try:
                            with client.execute_query(f"SELECT * FROM {dataset_name}.{table}") as cur:
                                df = cur.df()
                            if len(df) > 0:
                                df["_resource_type"] = r
                                all_data.append(df)
                                resource_metadata[r] = len(df)
                        except Exception as e:
                            context.log.warning(f"Could not load {r}: {e}")

                if not all_data:
                    context.log.warning("No data extracted from Microsoft Advertising.")
                    return Output(value=pd.DataFrame(), metadata=base_metadata)

                combined_df = pd.concat(all_data, ignore_index=True)
                combined_df = _filter_df_to_partition(combined_df, context, partition_date_column, partition_static_column)
                metadata = {
                    **base_metadata,
                    "dagster/row_count": MetadataValue.int(len(combined_df)),
                    "row_count": MetadataValue.int(len(combined_df)),
                    "column_count": MetadataValue.int(len(combined_df.columns)),
                    "resources_loaded": MetadataValue.json(list(resource_metadata.keys())),
                }
                for resource, rows in resource_metadata.items():
                    metadata[f"rows_{resource}"] = MetadataValue.int(rows)
                if include_preview and len(combined_df) > 0:
                    try:
                        _prev = combined_df.sample(min(preview_rows, len(combined_df))) if len(combined_df) > preview_rows * 10 else combined_df.head(preview_rows)
                        metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                    except Exception as _e:
                        context.log.warning(f"preview emission failed: {_e}")
                return Output(value=combined_df, metadata=metadata)

            return Definitions(assets=[microsoft_advertising_ingestion_asset])

        from dagster import AssetOut, multi_asset

        outs = {
            output_names[r]: AssetOut(
                description=f"Microsoft Advertising resource reader: {r}",
                is_required=False, group_name=group_name, owners=owners,
                tags=_all_tags, freshness_policy=_freshness_policy,
            )
            for r in resources_list
        }

        @multi_asset(pool=self.pool, backfill_policy=_backfill_policy_obj,
            outs=outs, name=asset_name, can_subset=True, partitions_def=partitions_def,
            retry_policy=_retry_policy, deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def microsoft_advertising_ingestion_assets(context: AssetExecutionContext):
            try:
                selected_output_names = set(context.op_execution_context.selected_output_names)
            except Exception:  # noqa: BLE001
                selected_output_names = set(output_names.values())
            selected = [r for r in resources_list if output_names[r] in selected_output_names]
            if not selected:
                context.log.info("microsoft_advertising_ingestion: no resources selected; skipping.")
                return

            pipeline = _run_pipeline(context, selected)
            non_sql_destinations = {"filesystem", "delta", "iceberg"}
            is_non_sql = destination in non_sql_destinations

            if persist_only or is_non_sql:
                if is_non_sql and not persist_only:
                    context.log.warning(f"destination={destination!r} is not SQL-backed; cannot return a DataFrame. Set persist_only=true to silence this warning.")
                for r in selected:
                    yield MaterializeResult(
                        asset_key=AssetKey.from_user_string(output_names[r]),
                        metadata={
                            "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                            "dataset_name": MetadataValue.text(dataset_name),
                            "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                            "resource": MetadataValue.text(r),
                        },
                    )
                return

            with pipeline.sql_client() as client:
                for r in selected:
                    table = r.lower()
                    try:
                        with client.execute_query(f"SELECT * FROM {dataset_name}.{table}") as cur:
                            df = cur.df()
                    except Exception as e:
                        context.log.warning(f"Could not load {r}: {e}")
                        df = pd.DataFrame()

                    df = _filter_df_to_partition(df, context, partition_date_column, partition_static_column)
                    metadata = {
                        "destination": MetadataValue.text(destination or "duckdb (in-memory)"),
                        "dataset_name": MetadataValue.text(dataset_name),
                        "pipeline_name": MetadataValue.text(f"{asset_name}_pipeline"),
                        "resource": MetadataValue.text(r),
                        "dagster/row_count": MetadataValue.int(len(df)),
                        "row_count": MetadataValue.int(len(df)),
                    }
                    if include_preview and len(df) > 0:
                        try:
                            _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                            metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                        except Exception as _e:
                            context.log.warning(f"preview emission failed: {_e}")
                    if _column_lineage_md:
                        metadata.update(_column_lineage_md)
                    yield Output(value=df, output_name=output_names[r], metadata=metadata)

        return Definitions(assets=[microsoft_advertising_ingestion_assets])


# BEGIN partitions helper (inlined per component; keep copies identical, see tests/test_partition_port_ingestion.py)
def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name,
    partition_dimensions, cron_schedule=None, cron_fmt="%Y-%m-%d", end_offset=0, timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type (flat-fields shape) or partition_dimensions (multi-axis shape), not both.")

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END partitions helper


# BEGIN dlt-advanced-options helper (inlined per component; keep copies identical, see tests/test_dlt_advanced_options_ingestion.py)
_SCHEMA_CONTRACT_MAP = {
    "allow_all": {"tables": "evolve", "columns": "evolve", "data_type": "evolve"},
    "allow_new_columns": {"tables": "evolve", "columns": "evolve", "data_type": "freeze"},
    "block_all": {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
}


def _resolve_schema_contract(on_schema_change):
    contract = _SCHEMA_CONTRACT_MAP.get(on_schema_change)
    if contract is None:
        raise ValueError(
            f"on_schema_change={on_schema_change!r} must be one of {sorted(_SCHEMA_CONTRACT_MAP)}."
        )
    return dict(contract)


def _make_exclude_columns_map(columns):
    def _exclude_map(doc):
        for col in columns:
            doc.pop(col, None)
        return doc

    return _exclude_map


def _apply_exclude_columns(resources, exclude_columns):
    """Drops `exclude_columns` from every row in every resource before the data
    reaches the destination -- same per-resource add_map mechanism as
    _apply_hash_columns, applied first (see call sites) so a column in both ends up
    excluded, not hashed-then-excluded."""
    if not exclude_columns:
        return
    exclude_map = _make_exclude_columns_map(exclude_columns)
    for resource in resources:
        resource.add_map(exclude_map)


def _apply_max_rows_per_resource(resources, max_rows_per_resource):
    """Caps how many rows each resource loads -- a real cap on real rows landed in the
    real destination, never a dry run. DltResource.add_limit(count_rows=True) counts
    actual rows, not pages/yields (verified against dlt 1.30.0)."""
    if not max_rows_per_resource:
        return
    for resource in resources:
        resource.add_limit(max_items=max_rows_per_resource, count_rows=True)
# END dlt-advanced-options helper


# BEGIN column-hashing helper (inlined per component; keep copies identical, see tests/test_column_hashing_ingestion.py)
def _resolve_hash_salt(hash_salt, hash_salt_env_var):
    if hash_salt:
        return hash_salt
    if hash_salt_env_var:
        val = os.environ.get(hash_salt_env_var)
        if val is None:
            raise ValueError(
                f"hash_salt_env_var={hash_salt_env_var!r} references an environment "
                "variable that is not set."
            )
        return val
    return None


def _make_hash_columns_map(columns, salt):
    import hashlib

    def _hash_map(doc):
        for col in columns:
            value = doc.get(col)
            if value is not None:
                doc[col] = hashlib.sha256((str(value) + salt).encode()).hexdigest()
        return doc

    return _hash_map


def _apply_hash_columns(resources, hash_columns, hash_salt, hash_salt_env_var):
    """Pseudonymizes `hash_columns` (salted SHA-256, hex-encoded) on every resource in
    `resources` (an iterable of DltResource objects -- e.g. source.resources.values()
    or a selected_resources list) before the data reaches the destination -- dlt's own
    documented deterministic-hashing pattern for PII (https://dlthub.com/docs/
    general-usage/customising-pipelines/pseudonymizing_columns), via
    DltResource.add_map(), wired up as a config option instead of requiring a custom
    Python module."""
    if not hash_columns:
        return
    salt = _resolve_hash_salt(hash_salt, hash_salt_env_var)
    if not salt:
        raise ValueError(
            "hash_columns is set but neither hash_salt nor hash_salt_env_var is -- a "
            "salt is required (a hardcoded/shared salt would let the hash be reversed "
            "by dictionary attack on common values, e.g. emails)."
        )
    hash_map = _make_hash_columns_map(hash_columns, salt)
    for resource in resources:
        resource.add_map(hash_map)
# END column-hashing helper


# BEGIN partition row-filter helper (inlined per component; keep copies identical, see tests/test_partition_port_ingestion.py)
from typing import Literal  # noqa: E402,F401


def _filter_df_to_partition(df, context, partition_date_column, partition_static_column):
    """Keep the rows that belong to the run's partition(s). A no-op for an unpartitioned run.

    Time partitions use `context.partition_time_window` (which spans the whole range of a backfill run) against
    `partition_date_column`; static/dynamic/multi partitions match `partition_static_column` against
    `context.partition_keys`. Without the relevant column the frame is returned unchanged."""
    import pandas as pd

    if not (context.has_partition_key or context.has_partition_key_range):
        return df
    if partition_date_column and partition_date_column in df.columns:
        try:
            window = context.partition_time_window
        except Exception:
            return df  # static/dynamic/multi partition: no time window
        dates = pd.to_datetime(df[partition_date_column], errors="coerce", utc=True)
        return df[(dates >= pd.Timestamp(window.start)) & (dates < pd.Timestamp(window.end))]
    if partition_static_column and partition_static_column in df.columns:
        keys = {str(k) for k in context.partition_keys}
        return df[df[partition_static_column].astype(str).isin(keys)]
    return df
# END partition row-filter helper


# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat
