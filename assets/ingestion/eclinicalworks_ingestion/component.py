"""EClinicalWorksIngestionComponent -- Ingest FHIR R4 resources (Patient, Encounter,
Observation, ...) from eClinicalWorks using dlt's generic REST API source.

eClinicalWorks has no official dlt-maintained verified-source package (confirmed:
dltHub's own "context" page for it, https://dlthub.com/context/source/eclinicalworks,
is a generated scaffold, not a verified source -- it even has an internal
inconsistency: its secrets example lists client_id/client_secret/private_key_path for
OAuth 2.0, but its own example code never uses any of them, just takes a static
access_token with no token-acquisition logic shown at all). This component implements
the REAL token-acquisition flow instead of copying that gap: OAuth 2.0 SMART-on-FHIR
"Backend Services" authorization (HL7's SMART App Launch spec, built on RFC 7523's
JWT-bearer client assertion) -- same JWT-client-assertion family of flows this repo's
docusign_ingestion already implements, adapted for SMART's specific claims and token
request shape.

Known base-URL discrepancy (confirmed on the dltHub page, not reconciled there):
its code example uses `https://fhir4.eclinicalworks.com/fhir/r4/{practice_code}`, its
secrets example uses `https://fhir.eclinicalworks.com/fhir/r4/{practice_code}` (no
"4"). Neither is hardcoded here -- `base_url` is a required field; confirm yours
against your practice's own eClinicalWorks developer-portal registration before using
either guess.

Uses dlt.sources.rest_api, same config-driven REST connector pattern as the other
no-official-source ingestions in this repo (auth0_management_ingestion,
tiktok_ads_ingestion, etc.).

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame.
Set `destination` to persist directly to any dlt-supported destination
(snowflake, bigquery, postgres, filesystem, etc.). See
`assets/ingestion/DESTINATIONS.md` for the full configuration reference.
"""

import os
import time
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


# BEGIN SMART-on-FHIR backend-services JWT assertion (inlined per component; a fresh
# adaptation of docusign_ingestion's own JWT-client-assertion flow for SMART's specific
# claims/body shape -- see tests/test_eclinicalworks_smart_auth.py)
def build_smart_backend_services_assertion(client_id: str, token_endpoint: str, private_key: str, kid: Optional[str] = None):
    """Builds the signed JWT client assertion HL7's SMART App Launch "Backend Services"
    authorization requires (https://hl7.org/fhir/smart-app-launch/backend-services.html),
    itself a profile of RFC 7523's JWT-bearer client assertion: iss/sub = the registered
    client_id, aud = the token endpoint URL, a short exp, and a unique jti (replay
    protection) -- signed RS384 with the practice-registered private key. Returns the
    encoded JWT string. Raises a clear ImportError (not a cryptic one) if pyjwt/
    cryptography aren't installed."""
    try:
        import jwt as _jwt
    except ImportError as e:
        raise ImportError(
            "eclinicalworks_ingestion requires the 'pyjwt' and 'cryptography' packages for "
            "SMART-on-FHIR backend-services JWT auth. Install them (see requirements.txt)."
        ) from e
    import uuid as _uuid

    _now = int(time.time())
    headers = {"kid": kid} if kid else None
    return _jwt.encode(
        {
            "iss": client_id,
            "sub": client_id,
            "aud": token_endpoint,
            "exp": _now + 300,  # 5 minutes -- short-lived per the spec's own recommendation
            "jti": str(_uuid.uuid4()),
        },
        private_key,
        algorithm="RS384",
        headers=headers,
    )


def exchange_smart_backend_services_token(token_endpoint: str, client_id: str, private_key: str, scope: str, kid: Optional[str] = None) -> str:
    """POSTs the client-credentials + JWT-bearer-assertion token request SMART's
    backend-services profile specifies and returns the access_token string. Raises
    requests.HTTPError (an environment/auth error -- the caller should NOT treat this as
    a bad-data/quarantine case) on a non-2xx response."""
    import requests as _requests

    assertion = build_smart_backend_services_assertion(client_id, token_endpoint, private_key, kid)
    resp = _requests.post(
        token_endpoint,
        data={
            "grant_type": "client_credentials",
            "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
            "client_assertion": assertion,
            "scope": scope,
        },
        headers={"Accept": "application/json"},
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def discover_smart_token_endpoint(base_url: str) -> str:
    """Resolves the token endpoint via FHIR's standard SMART discovery document
    (`{base_url}/.well-known/smart-configuration`), which every SMART-on-FHIR-conformant
    server (eClinicalWorks included, per its own FHIR R4 claim) is expected to serve.
    Raises requests.HTTPError / KeyError (environment errors, not data errors) if the
    discovery document is missing or doesn't have a token_endpoint."""
    import requests as _requests

    resp = _requests.get(f"{base_url.rstrip('/')}/.well-known/smart-configuration")
    resp.raise_for_status()
    return resp.json()["token_endpoint"]
# END SMART-on-FHIR backend-services JWT assertion


# Real FHIR R4 resource type names (case-sensitive, PascalCase -- used directly as the
# URL path segment, e.g. GET {base_url}/Patient). Confirmed against the FHIR R4
# specification's own resource-type list, not copied from the thin 5-resource example
# on dltHub's page (which explicitly says its list "is not exhaustive").
_FHIR_RESOURCE_TYPES = {
    "Patient", "Encounter", "Observation", "Condition", "AllergyIntolerance",
    "MedicationRequest", "Immunization", "Procedure", "DiagnosticReport", "DocumentReference",
}


def _resolve_secret(value, env_var, field):
    """A credential's value at run time: the literal `<field>` if set, else the env var named by
    `<field>_env_var` (a clear error if that env var is unset or empty), else None."""
    if value:
        return value
    if env_var:
        env_value = os.environ.get(env_var)
        if not env_value:
            raise ValueError(f"{field}_env_var={env_var!r} names an environment variable that is unset or empty.")
        return env_value
    return value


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


class EClinicalWorksIngestionComponent(Component, Model, Resolvable):
    """Ingest FHIR R4 resources from eClinicalWorks using dlt's generic REST API source.

    Example:

        ```yaml
        type: dagster_community_components.EClinicalWorksIngestionComponent
        attributes:
          asset_name: eclinicalworks_ingestion
          base_url: "https://fhir4.eclinicalworks.com/fhir/r4/MYPRACTICE123"
          client_id: "${ECW_CLIENT_ID}"
          private_key: "${ECW_PRIVATE_KEY}"
        ```
    """

    asset_name: str = Field(description="Name of the asset that will hold the data")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a eClinicalWorks login in this project (a service_login_resource component). It fills in whichever of these are left empty: base_url, client_id, private_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    base_url: Optional[str] = Field(default=None, 
        description=(
            "Full FHIR R4 base URL including your practice code, e.g. "
            "'https://fhir4.eclinicalworks.com/fhir/r4/MYPRACTICE123'. eClinicalWorks' own "
            "documentation is inconsistent about the host (some pages show 'fhir4.', "
            "others 'fhir.', with no '4') -- confirm yours against your practice's actual "
            "developer-portal app registration rather than guessing."
        )
    )
    practice_code: Optional[str] = Field(
        default=None,
        description="Practice code, if not already embedded in base_url. When set, appended as the final base_url path segment.",
    )
    client_id: Optional[str] = Field(default=None, description="OAuth 2.0 client ID from your eClinicalWorks backend-services app registration.")
    private_key: Optional[str] = Field(default=None, description="RSA private key (PEM format) matching the public key/JWKS registered on the app.")
    private_key_env_var: Optional[str] = Field(default=None, description="Env var holding the RSA private key (PEM); read at run time. Alternative to private_key, so the secret never appears in YAML.", json_schema_extra={"ui:widget": "env_var"})
    kid: Optional[str] = Field(default=None, description="Key ID matching the registered JWK, if your app registration uses a JWK Set (not a single uploaded public key). Included as the JWT header 'kid' when set.")
    token_endpoint: Optional[str] = Field(
        default=None,
        description=(
            "OAuth 2.0 token endpoint URL. When unset, discovered automatically via "
            "`{base_url}/.well-known/smart-configuration` (the standard SMART-on-FHIR "
            "discovery document) -- set this explicitly only if your practice's server "
            "doesn't serve that discovery document."
        ),
    )
    scope: str = Field(default="system/*.read", description="OAuth scope requested for the backend-services token, e.g. 'system/*.read' or a narrower 'system/Patient.read system/Encounter.read'.")

    resources: str = Field(
        default="Patient,Encounter,Observation,Condition,AllergyIntolerance",
        description=(
            "Comma-separated FHIR R4 resource types to extract, e.g. 'Patient,Encounter'. "
            "Any real FHIR R4 resource type name works (case-sensitive, PascalCase) -- the "
            "default five are the ones eClinicalWorks' own docs call out explicitly, not an "
            "exhaustive or hardcoded list."
        ),
    )
    extra_resource_types: Optional[List[str]] = Field(
        default=None,
        description=(
            "Additional FHIR R4 resource type names (e.g. 'Practitioner', 'Appointment') to "
            "accept in `resources` beyond the built-in validated list above. This component's "
            "own validation only checks against that built-in list, not FHIR R4's full resource "
            "catalog -- any real FHIR R4 resource type name works against the server itself; "
            "this field just tells this component's own validator to allow it too."
        ),
    )
    page_size: Optional[int] = Field(default=None, description="FHIR search '_count' parameter -- page size per request. Unset uses the server's own default.")
    write_disposition: Literal["append", "merge", "replace"] = Field(
        default="merge",
        description=(
            "dlt write_disposition for every FHIR resource. Defaults to 'merge' (keyed on "
            "FHIR's own 'id' field, present on every resource type), since the plain REST API "
            "source's own default is 'append' -- which would duplicate every row on rerun or "
            "backfill. Set 'append' only if you intentionally want each poll to add new rows "
            "rather than upsert existing ones by id."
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
    asset_key_by_resource: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "asset_shape='multi_asset' only. {resource_type: full_asset_key_string} -- "
            "overrides the default '{asset_name}_{ResourceType}' asset key for specific "
            "resources (e.g. to line up with an existing catalog key). The underlying "
            "per-resource output name used by Dagster/dlt's own op plumbing is unaffected -- "
            "only the catalog-facing asset key changes."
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
    group_name: Optional[str] = Field(default="eclinicalworks_ingestion", description="Asset group for organization")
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

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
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
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current static/dynamic partition key.",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps', 'extra_resource_types'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_resources(self):
        requested = [r.strip() for r in self.resources.split(",") if r.strip()]
        allowed = _FHIR_RESOURCE_TYPES | set(self.extra_resource_types or [])
        unknown = [r for r in requested if r not in allowed]
        if unknown:
            raise ValueError(
                f"eclinicalworks_ingestion: unrecognized FHIR resource type(s) {unknown!r} -- "
                f"known types are {sorted(allowed)}. Any real FHIR R4 resource type works "
                "against the server itself; add it to extra_resource_types to let this "
                "component's own validator accept it too."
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
        return ComponentFormConfig(label='eClinicalWorks Ingestion', editable=True)

    def _resolved_base_url(self) -> str:
        if self.practice_code:
            return f"{self.base_url.rstrip('/')}/{self.practice_code}"
        return self.base_url

    def _get_access_token(self) -> str:
        if _resolve_secret(self.private_key, self.private_key_env_var, "private_key") is None:
            raise ValueError(
                f"{self.asset_name}: private_key is not set (nor private_key_env_var). If it's templated from an environment "
                "variable (e.g. \"{{ env.YOUR_VAR }}\"), make sure that variable has a value "
                "before this asset runs."
            )
        base_url = self._resolved_base_url()
        token_endpoint = self.token_endpoint or discover_smart_token_endpoint(base_url)
        return exchange_smart_backend_services_token(token_endpoint, self.client_id, _resolve_secret(self.private_key, self.private_key_env_var, "private_key"), self.scope, self.kid)

    def _build_rest_api_config(self, resources_list, access_token: str) -> Dict[str, Any]:
        """Builds dlt rest_api_source's config dict. Each FHIR resource is a search (GET
        /{ResourceType}) returning a Bundle; `data_selector` pulls the actual resources out
        of Bundle.entry[].resource, and the paginator follows Bundle.link[] for the entry
        whose relation is "next" (confirmed against the installed dlt's own JSONLinkPaginator
        -- its next_url_path is a jsonpath_ng.ext filter expression, verified directly
        against dlt 1.30.0 that `link[?(@.relation=="next")].url` resolves correctly)."""
        from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

        endpoint_params: Dict[str, Any] = {}
        if self.page_size:
            endpoint_params["_count"] = self.page_size

        return {
            "client": {
                "base_url": self._resolved_base_url(),
                "auth": {"type": "bearer", "token": access_token},
                "paginator": JSONLinkPaginator(next_url_path='link[?(@.relation=="next")].url'),
            },
            "resources": [
                {
                    "name": r,
                    "endpoint": {
                        "path": f"/{r}",
                        "data_selector": "entry[*].resource",
                        **({"params": dict(endpoint_params)} if endpoint_params else {}),
                    },
                    "write_disposition": self.write_disposition,
                    **({"primary_key": "id"} if self.write_disposition == "merge" else {}),
                }
                for r in resources_list
            ],
        }

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"base_url": "base_url", "client_id": "$client_id_env_var", "private_key_env_var": "secret_env_var"}, required=["base_url", "client_id"], service="eClinicalWorks")
        component = self
        asset_name = self.asset_name
        description = self.description or "Ingest FHIR R4 resources from eClinicalWorks using dlt's generic REST API source."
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
            _inferred_kinds = ["fhir", "python"]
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
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        def _run_pipeline(context, selected_resources):
            from dlt.sources.rest_api import rest_api_source
            import requests as _requests

            context.log.info(f"eclinicalworks_ingestion: acquiring SMART-on-FHIR backend-services token for {selected_resources!r}")
            try:
                access_token = component._get_access_token()
            except _requests.HTTPError as e:
                # Environment/auth error -- never treated as a bad-data case. Dagster's own
                # retry_policy (if configured) is the right recovery path, not a quarantine.
                raise RuntimeError(f"eclinicalworks_ingestion: token acquisition failed (environment/auth error, not a data error): {e}") from e

            config = component._build_rest_api_config(selected_resources, access_token)
            if on_schema_change != "allow_all":
                config["resource_defaults"] = {"schema_contract": _resolve_schema_contract(on_schema_change)}
            if partition_date_column and (context.has_partition_key or context.has_partition_key_range):
                context.log.warning("partition_date_column filters the rows this asset returns, but the extract still fetches the full source on every partition.")

            pipeline = dlt.pipeline(
                pipeline_name=f"{asset_name}_pipeline",
                destination=component._resolve_destination_with_bucket(),
                staging=component._resolve_staging(),
                dataset_name=dataset_name,
            )
            context.log.info(f"eclinicalworks_ingestion: extracting {selected_resources!r} from {component._resolved_base_url()}")
            source = rest_api_source(config)
            if exclude_columns:
                _apply_exclude_columns(source.resources.values(), exclude_columns)
            if hash_columns:
                _apply_hash_columns(source.resources.values(), hash_columns, hash_salt, hash_salt_env_var)
            if max_rows_per_resource:
                _apply_max_rows_per_resource(source.resources.values(), max_rows_per_resource)
            load_info = pipeline.run(source)
            context.log.info(f"eclinicalworks_ingestion: load complete: {load_info}")
            return pipeline

        if self.asset_shape == "single":
            @asset(
                pool=self.pool,
                retry_policy=_retry_policy, partitions_def=partitions_def, backfill_policy=_backfill_policy_obj,
                key=AssetKey.from_user_string(asset_name), description=description,
                owners=owners, tags=_all_tags, freshness_policy=_freshness_policy,
                group_name=group_name, deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            )
            def eclinicalworks_ingestion_asset(context: AssetExecutionContext):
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
                    context.log.warning("No data extracted from eClinicalWorks.")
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

            return Definitions(assets=[eclinicalworks_ingestion_asset])

        from dagster import AssetOut, multi_asset

        # output_names stay the stable '{asset_name}_{resource}' form -- internal
        # Dagster-op plumbing (selected_output_names / Output(output_name=...)), not the
        # user-facing asset key. asset_key_by_resource only overrides the ASSET KEY itself,
        # via AssetOut(key=...) below (same split this repo's dlt_rest_api_source uses).
        def _resource_asset_key(r):
            override = (self.asset_key_by_resource or {}).get(r)
            if override:
                return AssetKey.from_user_string(override)
            return AssetKey.from_user_string(output_names[r])

        asset_keys = {r: _resource_asset_key(r) for r in resources_list}
        outs = {
            output_names[r]: AssetOut(
                key=asset_keys[r],
                description=f"eClinicalWorks FHIR resource reader: {r}",
                is_required=False, group_name=group_name, owners=owners,
                tags=_all_tags, freshness_policy=_freshness_policy,
            )
            for r in resources_list
        }

        @multi_asset(
            pool=self.pool,
            outs=outs, name=asset_name, can_subset=True, partitions_def=partitions_def, backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy, deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def eclinicalworks_ingestion_assets(context: AssetExecutionContext):
            try:
                selected_output_names = set(context.op_execution_context.selected_output_names)
            except Exception:  # noqa: BLE001
                selected_output_names = set(output_names.values())
            selected = [r for r in resources_list if output_names[r] in selected_output_names]
            if not selected:
                context.log.info("eclinicalworks_ingestion: no resources selected; skipping.")
                return

            pipeline = _run_pipeline(context, selected)
            non_sql_destinations = {"filesystem", "delta", "iceberg"}
            is_non_sql = destination in non_sql_destinations

            if persist_only or is_non_sql:
                if is_non_sql and not persist_only:
                    context.log.warning(f"destination={destination!r} is not SQL-backed; cannot return a DataFrame. Set persist_only=true to silence this warning.")
                for r in selected:
                    yield MaterializeResult(
                        asset_key=asset_keys[r],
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
                    yield Output(value=df, output_name=output_names[r], metadata=metadata)

        return Definitions(assets=[eclinicalworks_ingestion_assets])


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
