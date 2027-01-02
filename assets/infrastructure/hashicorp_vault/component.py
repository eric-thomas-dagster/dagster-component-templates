import os
import subprocess
from typing import Any, Dict, List, Literal, Optional, Set, Type, Union

import dagster as dg
import requests
from pydantic import Field


class VaultResource(dg.ConfigurableResource):
    """Dagster resource for reading secrets from a HashiCorp Vault cluster.

    Supports both token-based and AppRole authentication. The Vault URL and all
    credentials are read from environment variables at runtime so that no secret
    values appear in component YAML or Dagster configuration files.
    """

    vault_url_env_var: str = Field(
        description=(
            "Name of the environment variable that holds the Vault base URL "
            "(e.g. https://vault.company.com). Must not have a trailing slash."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    token_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Name of the environment variable that holds a Vault token. "
            "Used for token-based authentication. "
            "Mutually exclusive with AppRole (role_id_env_var / secret_id_env_var)."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    role_id_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Name of the environment variable that holds the AppRole role_id. "
            "Both role_id_env_var and secret_id_env_var must be set for AppRole auth."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    secret_id_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Name of the environment variable that holds the AppRole secret_id. "
            "Both role_id_env_var and secret_id_env_var must be set for AppRole auth."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    namespace: Optional[str] = Field(
        default=None,
        description=(
            "Vault Enterprise namespace (e.g. 'admin' or 'admin/team-a'). "
            "Set this when your Vault cluster uses namespaces. "
            "Ignored for Vault OSS."
        ),
    )
    verify_ssl: bool = Field(
        default=True,
        description=(
            "Verify the Vault server's TLS certificate. Set to False only in "
            "development environments with self-signed certificates."
        ),
    )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _vault_url(self) -> str:
        return dg.EnvVar(self.vault_url_env_var).get_value().rstrip("/")

    def _base_headers(self, token: str) -> dict[str, str]:
        headers: dict[str, str] = {
            "X-Vault-Token": token,
            "Content-Type": "application/json",
        }
        if self.namespace:
            headers["X-Vault-Namespace"] = self.namespace
        return headers

    def _authenticate(self) -> str:
        """Return a Vault token, performing AppRole login if necessary."""
        # -- Token auth -------------------------------------------------------
        if self.token_env_var:
            return dg.EnvVar(self.token_env_var).get_value()

        # -- AppRole auth -----------------------------------------------------
        if self.role_id_env_var and self.secret_id_env_var:
            role_id = dg.EnvVar(self.role_id_env_var).get_value()
            secret_id = dg.EnvVar(self.secret_id_env_var).get_value()
            if not role_id:
                raise ValueError(
                    f"Environment variable '{self.role_id_env_var}' is not set or empty."
                )
            if not secret_id:
                raise ValueError(
                    f"Environment variable '{self.secret_id_env_var}' is not set or empty."
                )

            vault_url = self._vault_url()
            login_url = f"{vault_url}/v1/auth/approle/login"
            login_headers: dict[str, str] = {"Content-Type": "application/json"}
            if self.namespace:
                login_headers["X-Vault-Namespace"] = self.namespace

            resp = requests.post(
                login_url,
                json={"role_id": role_id, "secret_id": secret_id},
                headers=login_headers,
                verify=self.verify_ssl,
                timeout=30,
            )
            if not resp.ok:
                raise RuntimeError(
                    f"AppRole login to Vault failed (HTTP {resp.status_code}): {resp.text}"
                )
            token = resp.json()["auth"]["client_token"]
            return token

        raise ValueError(
            "VaultResource requires either 'token_env_var' or both "
            "'role_id_env_var' and 'secret_id_env_var' to be configured."
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_secret(self, path: str, key: Optional[str] = None) -> Any:
        """Read a secret from Vault KV v2 and return its data.

        Args:
            path: Full KV v2 path including the ``data`` segment, e.g.
                  ``secret/data/myapp/db``.
            key:  Optional key within the secret data dict. When provided the
                  value for that key is returned directly. When None the entire
                  ``data`` dict is returned.

        Returns:
            Either a single secret value (str, int, …) or a dict of all keys
            stored at *path*.

        Raises:
            RuntimeError: If Vault returns a non-2xx response.
            KeyError: If *key* is specified but not present in the secret data.
        """
        vault_url = self._vault_url()
        token = self._authenticate()
        headers = self._base_headers(token)

        url = f"{vault_url}/v1/{path.lstrip('/')}"
        resp = requests.get(url, headers=headers, verify=self.verify_ssl, timeout=30)

        if not resp.ok:
            raise RuntimeError(
                f"Vault GET {url} failed (HTTP {resp.status_code}): {resp.text}"
            )

        # KV v2 wraps data under resp["data"]["data"]
        payload = resp.json()
        data: dict = payload.get("data", {}).get("data", payload.get("data", {}))

        if key is not None:
            if key not in data:
                raise KeyError(
                    f"Key '{key}' not found in Vault secret at path '{path}'. "
                    f"Available keys: {sorted(data.keys())}"
                )
            return data[key]

        return data


# ---------------------------------------------------------------------------
# Component
# ---------------------------------------------------------------------------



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


class VaultAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Read secrets from HashiCorp Vault at pipeline runtime.

    Fetches one or more secrets from a Vault KV v2 engine, optionally injects
    them as environment variables into the current process, and optionally
    executes shell commands with those secrets available in the subprocess
    environment. The asset records which secret *paths* were accessed in its
    materialization metadata — never the secret values themselves.

    Supports both token-based and AppRole authentication. All credentials are
    read from environment variables so that no secrets appear in YAML config.
    """

    # --- Identity ------------------------------------------------------------
    asset_name: str = Field(description="Dagster asset key for this component.")

    # --- Vault connection / auth --------------------------------------------
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a HashiCorp Vault login in this project (a service_login_resource component). It fills in whichever of these are left empty: token_env_var, vault_url_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    vault_url_env_var: Optional[str] = Field(default=None, 
        description=(
            "Name of the environment variable that holds the Vault base URL "
            "(e.g. https://vault.company.com)."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    token_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Name of the environment variable holding a Vault token. "
            "Use this for token-based authentication."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    role_id_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Name of the environment variable holding an AppRole role_id. "
            "Must be paired with secret_id_env_var."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    secret_id_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Name of the environment variable holding an AppRole secret_id. "
            "Must be paired with role_id_env_var."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    namespace: Optional[str] = Field(
        default=None,
        description="Vault Enterprise namespace. Omit for Vault OSS.",
    )

    # --- Secret mappings -----------------------------------------------------
    secrets: list[dict] = Field(
        description=(
            "List of secrets to fetch from Vault. Each entry must have: "
            "``path`` (KV v2 path including 'data/' segment), "
            "``key`` (key within the secret dict), and "
            "``env_var`` (name of the environment variable to set)."
        )
    )

    # --- Execution -----------------------------------------------------------
    commands: Optional[list[str]] = Field(
        default=None,
        description=(
            "Optional shell commands to run after secrets are fetched. "
            "Secrets are injected as environment variables into each subprocess."
        ),
    )
    export_to_env: bool = Field(
        default=True,
        description=(
            "When True, set the resolved secrets as environment variables on the "
            "current process via os.environ. This makes them available to any "
            "code running in the same process after this asset executes."
        ),
    )

    # --- Asset metadata ------------------------------------------------------
    group_name: str = Field(
        default="secrets",
        description="Dagster asset group name.",
    )
    description: Optional[str] = Field(
        default=None,
        description="Human-readable description surfaced in the Dagster UI.",
    )
    deps: Optional[list[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on.",
    )

    # ------------------------------------------------------------------
    # build_defs
    # ------------------------------------------------------------------


    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — team names ('team:analytics') or email addresses.",
    )

    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags applied to the asset in the Dagster catalog.",
    )

    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the catalog (e.g. ['snowflake', 'python']). Auto-inferred from component name when unset.",
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Builds a FreshnessPolicy when set.",
    )

    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays 9am).",
    )

    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned.",
    )

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )

    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Not used by this component, which has no input rows to filter. Use {partition_key}, {partition_date}, {partition_start} and {partition_end} in `secrets` and `commands` instead.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )

    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer'.",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Not used by this component, which has no input rows to filter. Use {partition_key}, {partition_date}, {partition_start} and {partition_end} in `secrets` and `commands` instead.",
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on failure. Defines a RetryPolicy when set.",
    )

    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )

    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires ONE external call covering the whole backfill range -- the "
            "partition_key/partition_start/partition_end tokens this component "
            "already supports are comma-joined/range-spanning rather than a "
            "single key -- instead of one call per partition. 'multi_run' "
            "launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Vault Asset', editable=True)

    def build_defs(self, load_context: dg.ComponentLoadContext) -> dg.Definitions:
        # freshness_max_lag_minutes / freshness_cron -> FreshnessPolicy (applied to the asset(s) below)
        # retry_policy_* settings -> RetryPolicy (applied to the asset(s) below)
        self = _use_connection(self, load_context, {"token_env_var": "secret_env_var", "vault_url_env_var": "base_url_env_var"}, required=["vault_url_env_var"], service="HashiCorp Vault")
        _column_lineage_md = _column_lineage_metadata(self)
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            None,  # dynamic_partition_name: not a field of this component
            None,  # partition_dimensions: not a field of this component
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        _retry_policy_obj = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
        
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy_obj = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )
        _freshness_policy_obj = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )
        component = self  # capture for closure

        asset_deps = [dg.AssetKey(d) for d in (component.deps or [])]

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(partitions_def=partitions_def, retry_policy=_retry_policy_obj, freshness_policy=_freshness_policy_obj, backfill_policy=backfill_policy, 
            name=component.asset_name,
            group_name=component.group_name,
            description=component.description,
            deps=asset_deps,
        )
        def _vault_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            # Build a VaultResource from component config
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            _tokens = _partition_vars(context)
            vault = VaultResource(
                vault_url_env_var=component.vault_url_env_var,
                token_env_var=component.token_env_var,
                role_id_env_var=component.role_id_env_var,
                secret_id_env_var=component.secret_id_env_var,
                namespace=component.namespace,
            )

            resolved_env: dict[str, str] = {}
            paths_accessed: list[str] = []

            for secret_cfg in _substitute_partition(component.secrets, _tokens):
                path: str = secret_cfg["path"]
                key: str = secret_cfg["key"]
                env_var_name: str = secret_cfg["env_var"]

                context.log.info(
                    f"Fetching secret path='{path}' key='{key}' -> env_var='{env_var_name}'"
                )

                value = vault.get_secret(path=path, key=key)
                resolved_env[env_var_name] = str(value)

                if path not in paths_accessed:
                    paths_accessed.append(path)

            # Optionally inject into the current process environment
            if component.export_to_env:
                for env_name, env_val in resolved_env.items():
                    os.environ[env_name] = env_val
                context.log.info(
                    f"Exported {len(resolved_env)} secret(s) to process environment."
                )

            # Optionally run shell commands with secrets injected
            command_results: list[dict] = []
            if component.commands:
                subprocess_env = {**os.environ, **resolved_env, **_partition_env(_tokens)}
                for cmd in _substitute_partition(component.commands, _tokens):
                    context.log.info(f"Running command: {cmd}")
                    result = subprocess.run(
                        cmd,
                        shell=True,
                        env=subprocess_env,
                        capture_output=True,
                        text=True, encoding="utf-8",
                    )
                    if result.stdout:
                        for line in result.stdout.splitlines():
                            context.log.info(line)
                    if result.stderr:
                        for line in result.stderr.splitlines():
                            context.log.warning(line)
                    if result.returncode != 0:
                        raise RuntimeError(
                            f"Command '{cmd}' exited with code {result.returncode}. "
                            "See run log for stderr output."
                        )
                    command_results.append(
                        {"command": cmd, "exit_code": result.returncode}
                    )

            # Build metadata — paths accessed, never values
            metadata: dict = {
                "vault_paths_accessed": dg.MetadataValue.json(paths_accessed),
                "secrets_injected": dg.MetadataValue.int(len(resolved_env)),
                "env_vars_set": dg.MetadataValue.json(
                    sorted(resolved_env.keys())
                ),
                "export_to_env": dg.MetadataValue.bool(component.export_to_env),
            }
            if command_results:
                metadata["commands_run"] = dg.MetadataValue.json(command_results)

            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_vault_asset])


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


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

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
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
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
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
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
# END partitions-def builder


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper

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
