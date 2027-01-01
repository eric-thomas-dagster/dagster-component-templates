"""OpenAPI Asset Component.

Fetches an OpenAPI spec (URL or local file) once at prepare time, discovers all
GET endpoints, groups them by tag, and creates one Dagster asset per tag group.

At execution time each asset calls its endpoints and writes the responses to a
destination database table. Uses StateBackedComponent so the spec is only fetched
once — code-server reloads are instant even for large specs.
"""
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import dagster as dg

try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import (
        DefsStateConfig,
        DefsStateConfigArgs,
        ResolvedDefsStateConfig,
    )
    _HAS_STATE_BACKED = True
except ImportError:
    StateBackedComponent = None
    _HAS_STATE_BACKED = False


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value



def _fetch_spec(spec_url: Optional[str], spec_path: Optional[str]) -> dict:
    """Fetch an OpenAPI spec from a URL or local file. Returns the parsed dict."""
    if spec_url:
        import requests
        resp = requests.get(spec_url, timeout=30)
        resp.raise_for_status()
        content = resp.text
    elif spec_path:
        content = Path(spec_path).read_text(encoding="utf-8")
    else:
        raise ValueError("Must set spec_url or spec_path")

    try:
        return json.loads(content)
    except json.JSONDecodeError:
        import yaml
        return yaml.safe_load(content)


def _extract_endpoints(spec: dict, include_tags: Optional[list], exclude_tags: Optional[list]) -> dict[str, list[dict]]:
    """Extract GET endpoints grouped by first tag. Returns {tag: [endpoint_info]}."""
    grouped: dict[str, list[dict]] = {}
    paths = spec.get("paths", {})
    servers = spec.get("servers", [{}])
    base_path = servers[0].get("url", "") if servers else ""

    for path, path_item in paths.items():
        op = path_item.get("get")
        if not op:
            continue
        tags = op.get("tags", ["default"])
        tag = tags[0] if tags else "default"

        if include_tags and tag not in include_tags:
            continue
        if exclude_tags and tag in exclude_tags:
            continue

        # Find array/list response schema for result extraction
        responses = op.get("responses", {})
        ok_resp = responses.get("200", responses.get("201", {}))
        content = ok_resp.get("content", {})
        json_content = content.get("application/json", {})
        schema = json_content.get("schema", {})

        # Detect pagination parameters
        params = op.get("parameters", [])
        param_names = {p.get("name", "") for p in params}
        has_page_param = "page" in param_names or "page_number" in param_names
        has_offset_param = "offset" in param_names
        has_cursor_param = "cursor" in param_names or "next_cursor" in param_names

        grouped.setdefault(tag, []).append({
            "path": path,
            "full_path": f"{base_path}{path}" if base_path else path,
            "operation_id": op.get("operationId", path.replace("/", "_").strip("_")),
            "summary": op.get("summary", ""),
            "response_array_key": _find_array_key(schema),
            "has_page_param": has_page_param,
            "has_offset_param": has_offset_param,
            "has_cursor_param": has_cursor_param,
            "params": [p for p in params if p.get("in") == "query"],
        })

    return grouped


def _find_array_key(schema: dict) -> Optional[str]:
    """Find the key in a response object that holds the array of results."""
    if schema.get("type") == "array":
        return None  # top-level array
    props = schema.get("properties", {})
    for key, val in props.items():
        if val.get("type") == "array" or "$ref" in str(val.get("items", {})):
            return key
    return None


# BEGIN table-write options (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _table_write_options(engine, df, rows=1000):
    """How DataFrame.to_sql should write `df` to this database.

    Every value of a multi-row INSERT is a parameter, and databases take a limited number (SQL Server 2,100, and 1,000
    rows; SQLite and Postgres 32,766). On SQL Server pandas makes VARCHAR columns, which turn letters the server's code
    page lacks into '?', so text goes into NVARCHAR columns. ClickHouse makes no table without a table engine, and its
    columns take no empty values unless told to: a table that isn't there yet becomes a MergeTree of nullable columns."""
    mssql = engine.dialect.name == "mssql"
    if engine.dialect.name.startswith("clickhouse"):
        from sqlalchemy import DDL, event

        kinds = {"big_integer": "Int64", "integer": "Int32", "small_integer": "Int16", "float": "Float64", "boolean": "Bool",
                 "date": "Date32", "datetime": "DateTime64(6)", "TIMESTAMP": "DateTime64(6)"}

        def _clickhouse_table(conn, clause, many, one, *_):
            if getattr(clause, "__visit_name__", "") == "create_table" and getattr(clause.element, "engine", None) is None:
                names = conn.dialect.identifier_preparer
                columns = ", ".join(f"{names.quote_identifier(c.name)} Nullable({kinds.get(c.type.__visit_name__, 'String')})" for c in clause.element.columns)
                clause = DDL(f"CREATE TABLE {names.format_table(clause.element)} ({columns}) ENGINE = MergeTree ORDER BY tuple()".replace("%", "%%"))
            return clause, many, one

        event.listen(engine, "before_execute", _clickhouse_table, retval=True)
    rows = min(rows or 1000, 1000) if mssql else rows or 1000
    options = {"method": "multi", "chunksize": max(1, min(rows, (2000 if mssql else 30000) // max(1, len(df.columns))))}
    if mssql:
        from urllib.parse import unquote

        from sqlalchemy import NVARCHAR, VARCHAR
        from sqlalchemy.dialects.mssql import DATETIME2

        server = unquote(str(getattr(getattr(engine, "engine", engine), "url", ""))).lower()
        fabric = "datawarehouse.fabric.microsoft.com" in server or "datawarehouse.pbidedicated.windows.net" in server
        synapse = "sql.azuresynapse.net" in server
        text = [c for i, c in enumerate(df.columns) if df.iloc[:, i].map(lambda v: isinstance(v, str)).any()]
        # A Fabric warehouse has no NVARCHAR and no DATETIME; its VARCHAR holds every letter.
        options["dtype"] = {c: VARCHAR(None) if fabric else NVARCHAR(4000 if synapse else None) for c in text}
        if fabric:
            options["dtype"].update({c: DATETIME2(6) for i, c in enumerate(df.columns) if str(df.dtypes.iloc[i]).startswith("datetime64")})
        if synapse:  # takes one row per INSERT
            options["method"] = None
    return options
# END table-write options


def _build_openapi_defs(
    grouped: dict[str, list[dict]],
    api_base_url_env_var: str,
    api_key_env_var: Optional[str],
    auth_header: str,
    auth_prefix: str,
    database_url_env_var: str,
    schema_name: Optional[str],
    if_exists: str,
    group_name: Optional[str],
    page_size: int,
    max_pages: int,
    partition_type: Optional[str] = None,
    partition_start: Optional[str] = None,
    partition_date_column: Optional[str] = None,
    backfill_policy: Optional[str] = None,
    backfill_policy_max_partitions_per_run: Optional[int] = None,
    retry_policy_max_retries: Optional[int] = None,
    retry_policy_delay_seconds: Optional[int] = None,
    retry_policy_backoff: str = "fixed",
) -> dg.Definitions:
    from dagster import AssetExecutionContext

    assets = []
    for tag, endpoints in grouped.items():
        safe_tag = tag.lower().replace(" ", "_").replace("-", "_")
        spec = dg.AssetSpec(
            key=dg.AssetKey(safe_tag),
            description=f"OpenAPI tag: {tag} ({len(endpoints)} GET endpoint{'s' if len(endpoints) != 1 else ''})",
            group_name=group_name or "openapi",
            kinds={"api", "sql"},
            metadata={
                "openapi/tag": dg.MetadataValue.text(tag),
                "openapi/endpoints": dg.MetadataValue.json([e["path"] for e in endpoints]),
            },
        )

        _endpoints = endpoints
        _tag = tag
        _safe_tag = safe_tag

        # Build partition definition (auto-generated; supports daily, weekly,
        # monthly, hourly partitions out of the box).
        partitions_def = None
        if partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
            )
            _pstart = partition_start or "2024-01-01"
            if partition_type == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=_pstart)
            elif partition_type == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=_pstart)
            elif partition_type == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=_pstart)
            elif partition_type == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=_pstart)

        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).
        _retry_policy = None
        if retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=retry_policy_max_retries,
                delay=retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        _backfill_policy_obj = None
        if partitions_def is not None and backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=backfill_policy_max_partitions_per_run or 1
            )

        def _make_asset_fn(_ep, _t, _st):
            # Factory, NOT a default-arg trick on the asset function itself:
            # @dg.asset interprets any non-`context` parameter on the
            # decorated function as an upstream asset input to resolve by
            # name, so `def _asset_fn(context, _ep=_endpoints, ...)` (the
            # original pattern here) crashed at actual materialization time
            # with "Input asset [...] is not produced by any of the
            # provided asset ops" -- NOT caught by just building
            # Definitions, only by really running it. A factory's own
            # parameters are correctly bound per-call (one call per loop
            # iteration, each with its own frame), which is what this needs
            # to safely capture per-tag values without hitting either bug.
            def _asset_fn(context: AssetExecutionContext):
                import os
                import requests
                import pandas as pd
                from sqlalchemy import create_engine

                base_url = _require_env(api_base_url_env_var)
                db_url = _require_env(database_url_env_var)
                headers = {}
                if api_key_env_var:
                    key = _require_env(api_key_env_var)
                    headers[auth_header] = f"{auth_prefix} {key}" if auth_prefix else key

                all_records = []

                for ep in _ep:
                    path = ep["full_path"] if ep["full_path"].startswith("http") else f"{base_url}{ep['path']}"
                    context.log.info(f"Fetching {path}")
                    records = []

                    if ep["has_page_param"]:
                        for page in range(1, max_pages + 1):
                            resp = requests.get(path, headers=headers, params={"page": page, "per_page": page_size}, timeout=30)
                            resp.raise_for_status()
                            data = resp.json()
                            key = ep["response_array_key"]
                            items = data[key] if key and isinstance(data, dict) else data
                            if not items:
                                break
                            records.extend(items if isinstance(items, list) else [items])
                            if len(items) < page_size:
                                break
                    elif ep["has_offset_param"]:
                        offset = 0
                        while offset < max_pages * page_size:
                            resp = requests.get(path, headers=headers, params={"offset": offset, "limit": page_size}, timeout=30)
                            resp.raise_for_status()
                            data = resp.json()
                            key = ep["response_array_key"]
                            items = data[key] if key and isinstance(data, dict) else data
                            if not items:
                                break
                            records.extend(items if isinstance(items, list) else [items])
                            if len(items) < page_size:
                                break
                            offset += page_size
                    else:
                        resp = requests.get(path, headers=headers, timeout=30)
                        resp.raise_for_status()
                        data = resp.json()
                        key = ep["response_array_key"]
                        items = data[key] if key and isinstance(data, dict) else data
                        records.extend(items if isinstance(items, list) else [items])

                    for r in records:
                        if isinstance(r, dict):
                            r["_endpoint"] = ep["path"]
                    all_records.extend(records)

                if not all_records:
                    context.log.info(f"No records for tag {_t}")
                    return dg.MaterializeResult(metadata={"dagster/row_count": 0, "num_rows": 0, "tag": _t})

                df = pd.json_normalize(all_records)
                context.log.info(f"Fetched {len(df)} rows from {len(_ep)} endpoints")

                # partition_date_column was declared and documented ("filter the
                # upstream DataFrame to the current date partition key") but
                # never actually applied -- every partition (and every backfill
                # range) silently wrote the identical full result set.
                # context.partition_time_window is already correctly range-aware
                # in dagster itself for a single tick AND a single_run/multi_run
                # backfill range alike (this component only supports time-based
                # partition_type, so no static/dynamic axis to handle here).
                if (
                    partition_type
                    and (context.has_partition_key or context.has_partition_key_range)
                    and partition_date_column
                    and partition_date_column in df.columns
                ):
                    window = context.partition_time_window
                    dates = pd.to_datetime(df[partition_date_column], errors="coerce", utc=True)
                    start = pd.Timestamp(window.start)
                    end = pd.Timestamp(window.end)
                    df = df[(dates >= start) & (dates < end)]
                    context.log.info(f"Filtered to {len(df)} rows for the current partition")

                engine = create_engine(db_url)
                if len(df) > 0:
                    df.to_sql(_st, con=engine, schema=schema_name, if_exists=if_exists, index=False, **_table_write_options(engine, df))
                return dg.MaterializeResult(metadata={
                    "dagster/row_count": len(df),
                    "num_rows": len(df),
                    "num_columns": len(df.columns),
                    "endpoints": len(_ep),
                    "table": f"{schema_name + '.' if schema_name else ''}{_st}",
                })

            return _asset_fn

        _asset_fn = dg.asset(
            retry_policy=_retry_policy,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            name=_safe_tag,
            description=spec.description,
            group_name=group_name or "openapi",
            kinds={"api", "sql"},
        )(_make_asset_fn(_endpoints, _tag, _safe_tag))
        assets.append(_asset_fn)

    return dg.Definitions(assets=assets)


if _HAS_STATE_BACKED:
    @dataclass
    class OpenAPIIngestionComponent(StateBackedComponent, dg.Resolvable):
        """Create one Dagster asset per OpenAPI tag group, backed by a cached spec.

        Fetches the OpenAPI spec once (write_state_to_path), then builds assets from
        the cache on every reload (build_defs_from_state) — no network calls at startup.

        Each asset calls all GET endpoints in its tag group and writes results to a
        destination database table.

        Example:
            ```yaml
            type: dagster_community_components.OpenAPIIngestionComponent
            attributes:
              spec_url: "https://petstore3.swagger.io/api/v3/openapi.json"
              api_base_url_env_var: API_BASE_URL
              api_key_env_var: API_KEY
              database_url_env_var: DATABASE_URL
            ```
        """
        spec_url: Optional[str] = None
        spec_path: Optional[str] = None
        api_base_url_env_var: str = "API_BASE_URL"
        api_key_env_var: Optional[str] = None
        auth_header: str = "Authorization"
        auth_prefix: str = "Bearer"
        database_url_env_var: str = "DATABASE_URL"
        schema_name: Optional[str] = None
        if_exists: str = "replace"
        include_tags: Optional[list] = None
        exclude_tags: Optional[list] = None
        group_name: Optional[str] = "openapi"
        page_size: int = 100
        max_pages: int = 100
        partition_type: Optional[str] = None
        partition_start: Optional[str] = None
        partition_date_column: Optional[str] = None
        backfill_policy: Optional[str] = None
        backfill_policy_max_partitions_per_run: Optional[int] = None
        retry_policy_max_retries: Optional[int] = None
        retry_policy_delay_seconds: Optional[int] = None
        retry_policy_backoff: str = "fixed"
        defs_state: ResolvedDefsStateConfig = field(
            default_factory=DefsStateConfigArgs.local_filesystem
        )

        @property
        def defs_state_config(self) -> DefsStateConfig:
            key_part = (self.spec_url or self.spec_path or "openapi").replace("/", "_").replace(":", "")
            return DefsStateConfig.from_args(
                self.defs_state,
                default_key=f"OpenAPIIngestionComponent[{key_part}]",
            )

        async def refresh_state(self, project_root: Path) -> str:
            """Refresh LOCAL_FILESYSTEM state atomically.

            The stock ``StateBackedComponent.refresh_state`` does ``shutil.rmtree(state_path)`` and only then
            runs ``write_state_to_path`` (network calls, seconds long), so for the whole fetch -- and again
            while the file is half-written -- a concurrent reader (run worker, step subprocess, ``dg list defs``;
            every ``dg`` command refreshes in dev mode) sees missing/partial state: empty Definitions or a
            JSONDecodeError. Here the new state is built beside the old and swapped in with a rename, so the
            previous state stays readable until the new one is complete (and survives a failed refresh)."""
            import os
            import shutil
            import uuid

            from dagster._core.storage.defs_state.base import DefsStateStorage
            from dagster.components.utils.project_paths import get_local_state_path
            from dagster_shared.serdes.objects.models.defs_state_info import (
                LOCAL_STATE_VERSION,
                DefsStateManagementType,
            )

            config = self.defs_state_config
            if config.management_type != DefsStateManagementType.LOCAL_FILESYSTEM:
                return await super().refresh_state(project_root)
            state_path = get_local_state_path(config.key, project_root)
            state_path.parent.mkdir(parents=True, exist_ok=True)
            token = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
            work = state_path.parent / f".{state_path.name}.refresh-{token}"
            old = state_path.parent / f".{state_path.name}.old-{token}"
            try:
                await self._write_state_to_path_async(work)
                if work.exists():
                    if work.is_dir() and state_path.is_dir():
                        try:
                            os.rename(state_path, old)
                            os.rename(work, state_path)
                        except OSError:  # e.g. Windows: directory held open by another process
                            shutil.rmtree(state_path, ignore_errors=True)
                            os.rename(work, state_path)
                    else:
                        if state_path.is_dir():
                            shutil.rmtree(state_path, ignore_errors=True)
                        elif work.is_dir() and state_path.exists():
                            state_path.unlink()
                        os.replace(work, state_path)
            finally:
                for _p in (work, old):
                    if _p.is_dir():
                        shutil.rmtree(_p, ignore_errors=True)
                    else:
                        _p.unlink(missing_ok=True)
            state_storage = DefsStateStorage.get()
            if state_storage:
                state_storage.set_latest_version(config.key, LOCAL_STATE_VERSION)
            return LOCAL_STATE_VERSION

        def write_state_to_path(self, state_path: Path) -> None:
            """Fetch OpenAPI spec and extract endpoint groups. Cached to disk."""
            spec = _fetch_spec(self.spec_url, self.spec_path)
            grouped = _extract_endpoints(spec, self.include_tags, self.exclude_tags)
            state = {
                "title": spec.get("info", {}).get("title", "API"),
                "version": spec.get("info", {}).get("version", ""),
                "grouped": grouped,
            }
            state_path.write_text(json.dumps(state), encoding="utf-8")

        def build_defs_from_state(
            self, context: dg.ComponentLoadContext, state_path: Optional[Path]
        ) -> dg.Definitions:
            """Build one asset per tag from cached spec — no network calls."""
            if state_path is None or not state_path.exists():
                return dg.Definitions()

            state = json.loads(state_path.read_text(encoding="utf-8"))
            grouped = state["grouped"]
            return _build_openapi_defs(
                grouped=grouped,
                api_base_url_env_var=self.api_base_url_env_var,
                api_key_env_var=self.api_key_env_var,
                auth_header=self.auth_header,
                auth_prefix=self.auth_prefix,
                database_url_env_var=self.database_url_env_var,
                schema_name=self.schema_name,
                if_exists=self.if_exists,
                group_name=self.group_name,
                page_size=self.page_size,
                max_pages=self.max_pages,
                partition_type=self.partition_type,
                partition_start=self.partition_start,
                partition_date_column=self.partition_date_column,
                backfill_policy=self.backfill_policy,
                backfill_policy_max_partitions_per_run=self.backfill_policy_max_partitions_per_run,
                retry_policy_max_retries=self.retry_policy_max_retries,
                retry_policy_delay_seconds=self.retry_policy_delay_seconds,
                retry_policy_backoff=self.retry_policy_backoff,
            )

else:
    class OpenAPIIngestionComponent(dg.Component, dg.Model, dg.Resolvable):  # type: ignore[no-redef]
        """Fallback: StateBackedComponent not available. Fetches spec on every reload."""
        spec_url: Optional[str] = dg.Field(default=None)
        spec_path: Optional[str] = dg.Field(default=None)
        api_base_url_env_var: str = dg.Field(default="API_BASE_URL", json_schema_extra={"ui:widget": "env_var"})
        api_key_env_var: Optional[str] = dg.Field(default=None, json_schema_extra={"ui:widget": "env_var"})
        auth_header: str = dg.Field(default="Authorization")
        auth_prefix: str = dg.Field(default="Bearer")
        database_url_env_var: str = dg.Field(default="DATABASE_URL", json_schema_extra={"ui:widget": "env_var"})
        schema_name: Optional[str] = dg.Field(default=None)
        if_exists: str = dg.Field(default="replace")
        include_tags: Optional[list] = dg.Field(default=None)
        exclude_tags: Optional[list] = dg.Field(default=None)
        group_name: Optional[str] = dg.Field(default="openapi")
        page_size: int = dg.Field(default=100)
        max_pages: int = dg.Field(default=100)

        partition_type: Optional[str] = dg.Field(
            default=None,
            description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', or None for unpartitioned. With a partition type set, the partition key is exposed via context.partition_key for use in filtering / templating.",
        )

        partition_start: Optional[str] = dg.Field(
            default=None,
            description="Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is set.",
        )

        partition_date_column: Optional[str] = dg.Field(
            default=None,
            description="Column used to filter the upstream DataFrame to the current date partition key.",
        )

        backfill_policy: Optional[str] = dg.Field(
            default=None,
            description=(
                "Backfill execution strategy for a partitioned asset. 'single_run' "
                "materializes an entire backfill range in one run: each tag "
                "asset's full result set is fetched once (as always) and then "
                "filtered down to the whole range via partition_date_column "
                "before being written. 'multi_run' launches one run per "
                "partition (optionally capped via "
                "backfill_policy_max_partitions_per_run). Leave unset for "
                "Dagster's default (one run per partition, uncapped). Ignored "
                "when partition_type is not set."
            ),
        )
        backfill_policy_max_partitions_per_run: Optional[int] = dg.Field(
            default=None,
            description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
        )

        retry_policy_max_retries: Optional[int] = dg.Field(
            default=None,
            description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",
        )

        retry_policy_delay_seconds: Optional[int] = dg.Field(
            default=None,
            description="Seconds between retries (default 1).",
        )

        retry_policy_backoff: str = dg.Field(
            default="fixed",
            description=(
                "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
                "'exponential'. null/None is treated the same as 'fixed'."
            ),
        )

        @classmethod
        def get_form_config(cls):
            from dagster.components.resolved.form_config import ComponentFormConfig
            return ComponentFormConfig(label='Open API Ingestion', editable=True)

        def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
            spec = _fetch_spec(self.spec_url, self.spec_path)
            grouped = _extract_endpoints(spec, self.include_tags, self.exclude_tags)
            return _build_openapi_defs(
                grouped=grouped,
                api_base_url_env_var=self.api_base_url_env_var,
                api_key_env_var=self.api_key_env_var,
                auth_header=self.auth_header,
                auth_prefix=self.auth_prefix,
                database_url_env_var=self.database_url_env_var,
                schema_name=self.schema_name,
                if_exists=self.if_exists,
                group_name=self.group_name,
                page_size=self.page_size,
                max_pages=self.max_pages,
                partition_type=self.partition_type,
                partition_start=self.partition_start,
                partition_date_column=self.partition_date_column,
                backfill_policy=self.backfill_policy,
                backfill_policy_max_partitions_per_run=self.backfill_policy_max_partitions_per_run,
                retry_policy_max_retries=self.retry_policy_max_retries,
                retry_policy_delay_seconds=self.retry_policy_delay_seconds,
                retry_policy_backoff=self.retry_policy_backoff,
            )
