"""AWS Redshift Component.

Import AWS Redshift scheduled queries, stored procedures, and materialized views
as Dagster assets for orchestrating data warehouse operations.

Uses StateBackedComponent so `pg_proc`/`pg_matviews`/EventBridge discovery
runs once at prepare time (write_state_to_path) and is cached on disk --
build_defs_from_state builds every asset with zero network calls, keeping
code-server reloads instant. Mirrors this registry's own
`sql_server_stored_procedure_workspace` conventions: a `*_by_name` override
mapping (key/deps/tags/owners/kinds/group_name/description/params, the last
only for procedures), a shared `partitions_def`, and `demo_mode` to exercise
the whole shape with no real Redshift cluster.
"""
import json
import re
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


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


try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import (
        DefsStateConfig,
        DefsStateConfigArgs,
        ResolvedDefsStateConfig,
    )
    _HAS_STATE_BACKED = True
except ImportError:
    StateBackedComponent = dg.Component
    _HAS_STATE_BACKED = False


# ─── Per-scheduled-query-asset overrides (kept as-is; scheduled queries are an
# EventBridge rule-derived entity, not asked to change by this fix -- only
# procedures/matviews got the richer procedures_by_name/matviews_by_name
# mapping below) ────────────────────────────────────────────────────────────

class AssetOverride(dg.Model):
    depends_on: Optional[List[str]] = Field(default=None)


def _resolve_override_deps(asset_overrides: Optional[Dict[str, "AssetOverride"]], lookup_key: str) -> List[dg.AssetKey]:
    if not asset_overrides:
        return []
    ov = asset_overrides.get(lookup_key)
    if not ov or not ov.depends_on:
        return []
    return [dg.AssetKey(d.split("/")) if "/" in d else dg.AssetKey(d) for d in ov.depends_on]


def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule, cron_fmt, end_offset=0, timezone=None,
):
    """Same shape as aws_glue/step_functions_asset's own `_build_partitions_def`
    -- duplicated, not imported (components in this registry are self-
    contained, see tests/test_self_contained.py). `end_offset`/`timezone` are
    repo-wide coverage (see tests/test_partition_end_offset_coverage.py,
    681 components): end_offset=0 (default) means a time-based partition set
    only ever holds COMPLETED windows; set end_offset=1 to include the
    current, still-in-progress window."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition, MonthlyPartitionsDefinition,
        HourlyPartitionsDefinition, StaticPartitionsDefinition, DynamicPartitionsDefinition,
        TimeWindowPartitionsDefinition,
    )

    if not partition_type:
        return None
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
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires partition_cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if isinstance(partition_values, (list, tuple)):
            values = [str(v).strip() for v in partition_values if str(v).strip()]
        else:
            values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
        if not values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _apply_entity_overrides(base_kwargs: dict, lookup_key: str, overrides: Optional[Dict[str, Dict[str, Any]]]) -> dict:
    """Merge a `procedures_by_name`/`matviews_by_name` entry onto a base
    AssetSpec kwargs dict. Same merge semantics as
    sql_server_stored_procedure_workspace's own `_apply_asset_overrides`:
    key/group_name/description/kinds/owners REPLACE, deps/metadata/tags MERGE."""
    if not overrides or lookup_key not in overrides:
        return base_kwargs
    ov = overrides[lookup_key]
    result = dict(base_kwargs)
    if "key" in ov:
        result["key"] = dg.AssetKey.from_user_string(str(ov["key"]))
    if "group_name" in ov:
        result["group_name"] = ov["group_name"]
    if "description" in ov:
        result["description"] = ov["description"]
    if "deps" in ov:
        existing = list(result.get("deps") or [])
        existing.extend(dg.AssetKey.from_user_string(d) for d in ov["deps"])
        result["deps"] = existing
    if "metadata" in ov:
        existing = dict(result.get("metadata") or {})
        existing.update(ov["metadata"])
        result["metadata"] = existing
    if "tags" in ov:
        existing = dict(result.get("tags") or {})
        existing.update(ov["tags"])
        result["tags"] = existing
    if "kinds" in ov:
        result["kinds"] = set(ov["kinds"])
    if "owners" in ov:
        result["owners"] = ov["owners"]
    return result


def _render_params(raw_params: Dict[str, Any], context) -> Dict[str, str]:
    """Substitute {partition_key}/{run_id} into procedures_by_name[...].params
    values -- same template tokens `aws_glue`/`sql_server_stored_procedure_workspace`
    already use."""
    partition_key = str(context.partition_key) if getattr(context, "has_partition_key", False) else ""
    run_id = context.run.run_id if getattr(context, "run", None) else ""
    rendered = {}
    for k, v in (raw_params or {}).items():
        rendered[k] = str(v).replace("{partition_key}", partition_key).replace("{run_id}", run_id)
    return rendered


class AWSRedshiftComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Component for importing AWS Redshift entities as Dagster assets.

    Supports importing:
    - Scheduled Queries (trigger query execution)
    - Stored Procedures (execute procedures, with named-parameter CALL templating)
    - Materialized Views (refresh views)

    Example:
        ```yaml
        type: dagster_community_components.AWSRedshiftComponent
        attributes:
          aws_region: us-east-1
          cluster_identifier: my-redshift-cluster
          database: my_database
          db_user: admin
          import_scheduled_queries: true
          import_stored_procedures: true
          import_materialized_views: true
          procedures_by_name:
            load_silver_claims:
              key: silver/claims
              params:
                business_date: "{partition_key}"
          partition_type: daily
          partition_start: "2024-01-01"
          asset_checks_by_name:
            load_silver_claims:
              sql: "SELECT COUNT(*) FROM silver.claims WHERE claim_id IS NULL"
              blocking: true
        ```
    """

    aws_region: str = Field(description="AWS region")
    aws_access_key_id: Optional[str] = Field(default=None, description="AWS access key ID (optional if using IAM role)")
    aws_secret_access_key: Optional[str] = Field(default=None, description="AWS secret access key (optional if using IAM role)")
    aws_session_token: Optional[str] = Field(default=None, description="AWS session token for temporary credentials (optional)")
    cluster_identifier: str = Field(description="Redshift cluster identifier")
    database: str = Field(description="Redshift database name")
    db_user: Optional[str] = Field(default=None, description="Database user (optional if using IAM authentication)")
    secret_arn: Optional[str] = Field(default=None, description="AWS Secrets Manager ARN for database credentials (optional)")

    demo_mode: bool = Field(
        default=False,
        description=(
            "Skip the real Redshift Data API / EventBridge calls entirely. Discovery returns a "
            "synthetic catalog (1 procedure, 1 matview, 0 scheduled queries); execute, refresh, "
            "and asset checks all log a simulated lifecycle instead of running real SQL. Use to "
            "smoke-test the whole shape with no real Redshift cluster available."
        ),
    )

    import_scheduled_queries: bool = Field(default=True, description="Import scheduled queries as materializable assets")
    import_stored_procedures: bool = Field(default=True, description="Import stored procedures as materializable assets")
    import_materialized_views: bool = Field(default=True, description="Import materialized views as materializable assets")

    filter_by_name_pattern: Optional[str] = Field(default=None, description="Regex pattern to filter entities by name")
    exclude_name_pattern: Optional[str] = Field(default=None, description="Regex pattern to exclude entities by name")
    schema_name: Optional[str] = Field(default="public", description="Schema name to query for procedures and views")
    group_name: str = Field(default="aws_redshift", description="Asset group name for all imported assets")
    description: Optional[str] = Field(default=None, description="Description for the AWS Redshift component")

    asset_overrides: Optional[Dict[str, AssetOverride]] = Field(
        default=None,
        description=(
            "Per-SCHEDULED-QUERY-asset overrides keyed by the emitted asset's name "
            "(e.g. `scheduled_query_<rule_name>`). Supports `depends_on: [upstream_key, ...]`. "
            "For procedures/materialized views, use procedures_by_name / matviews_by_name instead "
            "-- they support the full AssetSpec override shape, not just deps."
        ),
    )
    procedures_by_name: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Per-procedure overrides keyed by procedure name. Per-procedure keys (all optional): "
            "key, group_name, description, deps (merged), metadata (merged), tags (merged), kinds "
            "(replaces), owners (replaces), params (dict of named Redshift Data API parameter -> "
            "value, bound via `:name` placeholders in the CALL statement, never string-"
            "interpolated; `{partition_key}`/`{run_id}` are substituted at execute time)."
        ),
    )
    matviews_by_name: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Per-materialized-view overrides keyed by the view's simple name (schema stripped). "
            "Same keys as procedures_by_name, minus params (REFRESH MATERIALIZED VIEW takes none)."
        ),
    )
    asset_checks_by_name: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional blocking/non-blocking checks keyed by procedure or materialized-view simple "
            "name. Per-entry keys: sql (required -- a query whose first row's first column is a "
            "violation count; 0 passes, >0 fails), blocking (bool, default false), description."
        ),
    )

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'|'weekly'|'monthly'|'hourly'|'cron'|'static'|'dynamic', or None for unpartitioned. Applies the SAME partitions_def to every procedure and materialized view.")
    partition_start: Optional[str] = Field(default=None, description="ISO start date for time-based partition types (e.g. '2024-01-01').")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for partition_type='static'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (when partition_type='dynamic').")
    partition_end_offset: int = Field(default=0, description="Passed through to the underlying time-based partitions definition. 0 (default) excludes the current, still-in-progress window; 1 includes it.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying time-based partitions definition (defaults to UTC).")

    defs_state: ResolvedDefsStateConfig = Field(default_factory=DefsStateConfigArgs.local_filesystem)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=())

    @property
    def defs_state_config(self) -> "DefsStateConfig":
        return DefsStateConfig.from_args(self.defs_state, default_key=f"AWSRedshiftComponent[{self.cluster_identifier}/{self.database}]")

    # ─── boto3 / Redshift Data API plumbing (unchanged from the pre-state-backed version) ──

    def _get_boto3_session(self):
        import boto3

        if self.demo_mode:
            raise RuntimeError(
                "_get_boto3_session() called while demo_mode=true -- this is a bug in the "
                "component (a real AWS path was reached that should have branched to a "
                "simulated one first)."
            )
        session_kwargs = {"region_name": self.aws_region}
        if self.aws_access_key_id and self.aws_secret_access_key:
            session_kwargs["aws_access_key_id"] = self.aws_access_key_id
            session_kwargs["aws_secret_access_key"] = self.aws_secret_access_key
        if self.aws_session_token:
            session_kwargs["aws_session_token"] = self.aws_session_token
        return boto3.Session(**session_kwargs)

    def _matches_filters(self, name: str) -> bool:
        if self.filter_by_name_pattern and not re.search(self.filter_by_name_pattern, name):
            return False
        if self.exclude_name_pattern and re.search(self.exclude_name_pattern, name):
            return False
        return True

    def _execute_sql(self, session, sql: str, context, parameters: Optional[List[Dict[str, str]]] = None) -> Dict[str, Any]:
        exec_params: Dict[str, Any] = {"ClusterIdentifier": self.cluster_identifier, "Database": self.database, "Sql": sql}
        if parameters:
            exec_params["Parameters"] = parameters
        if self.secret_arn:
            exec_params["SecretArn"] = self.secret_arn
        elif self.db_user:
            exec_params["DbUser"] = self.db_user
        return self._execute_sql_with_params(session, exec_params, context)

    def _execute_sql_with_params(self, session, exec_params: Dict[str, Any], context) -> Dict[str, Any]:
        from botocore.exceptions import ClientError

        redshift_data = session.client("redshift-data")
        try:
            response = redshift_data.execute_statement(**exec_params)
            statement_id = response["Id"]
            context.log.info(f"Statement execution started: {statement_id}")
            return self._poll_statement(redshift_data, statement_id, context)
        except ClientError as e:
            context.log.error(f"Failed to execute SQL: {e}")
            raise

    def _poll_statement(self, redshift_data, statement_id: str, context) -> Dict[str, Any]:
        max_wait, poll_interval, elapsed = 600, 2, 0
        while elapsed < max_wait:
            describe_response = redshift_data.describe_statement(Id=statement_id)
            status = describe_response["Status"]
            if status == "FINISHED":
                return {
                    "statement_id": statement_id, "status": status,
                    "duration_ms": describe_response.get("Duration", 0) / 1000000,
                    "rows_affected": describe_response.get("ResultRows", 0),
                }
            if status == "FAILED":
                raise Exception(f"SQL execution failed: {describe_response.get('Error', 'Unknown error')}")
            if status == "ABORTED":
                raise Exception("SQL execution was aborted")
            time.sleep(poll_interval)
            elapsed += poll_interval
        context.log.warning(f"Statement execution timed out after {max_wait} seconds")
        return {"statement_id": statement_id, "status": "TIMEOUT"}

    def _execute_sql_and_fetch_scalar(self, session, sql: str, context) -> Any:
        """Run `sql` to completion and return its first row's first column --
        used by asset_checks_by_name (a violation-count query)."""
        redshift_data = session.client("redshift-data")
        exec_params: Dict[str, Any] = {"ClusterIdentifier": self.cluster_identifier, "Database": self.database, "Sql": sql}
        if self.secret_arn:
            exec_params["SecretArn"] = self.secret_arn
        elif self.db_user:
            exec_params["DbUser"] = self.db_user
        response = redshift_data.execute_statement(**exec_params)
        statement_id = response["Id"]
        result = self._poll_statement(redshift_data, statement_id, context)
        if result.get("status") != "FINISHED":
            raise Exception(f"asset check query did not finish: {result}")
        result_response = redshift_data.get_statement_result(Id=statement_id)
        records = result_response.get("Records", [])
        if not records:
            return None
        field = records[0][0]
        for key in ("longValue", "stringValue", "doubleValue", "booleanValue"):
            if key in field:
                return field[key]
        return None

    # ─── Discovery (moved into write_state_to_path; was previously live at every build_defs) ──

    def _list_stored_procedures_demo(self) -> List[str]:
        return ["load_silver_claims"]

    def _list_materialized_views_demo(self) -> List[str]:
        return [f"{self.schema_name}.customer_summary"]

    def _list_stored_procedures(self, session) -> List[str]:
        if self.demo_mode:
            return [p for p in self._list_stored_procedures_demo() if self._matches_filters(p)]
        from botocore.exceptions import ClientError

        redshift_data = session.client("redshift-data")
        sql = (
            "SELECT proname FROM pg_proc JOIN pg_namespace ON pg_proc.pronamespace = pg_namespace.oid "
            f"WHERE pg_namespace.nspname = '{self.schema_name}' AND prokind = 'p' ORDER BY proname;"
        )
        exec_params: Dict[str, Any] = {"ClusterIdentifier": self.cluster_identifier, "Database": self.database, "Sql": sql}
        if self.secret_arn:
            exec_params["SecretArn"] = self.secret_arn
        elif self.db_user:
            exec_params["DbUser"] = self.db_user
        try:
            response = redshift_data.execute_statement(**exec_params)
            statement_id = response["Id"]
            max_wait, elapsed = 30, 0
            while elapsed < max_wait:
                if redshift_data.describe_statement(Id=statement_id)["Status"] == "FINISHED":
                    break
                time.sleep(1)
                elapsed += 1
            result_response = redshift_data.get_statement_result(Id=statement_id)
            procedures = []
            for record in result_response.get("Records", []):
                proc_name = record[0].get("stringValue", "")
                if proc_name and self._matches_filters(proc_name):
                    procedures.append(proc_name)
            return procedures
        except ClientError as e:
            raise Exception(f"Failed to list stored procedures: {e}")

    def _list_materialized_views(self, session) -> List[str]:
        if self.demo_mode:
            return [v for v in self._list_materialized_views_demo() if self._matches_filters(v.split(".")[-1])]
        from botocore.exceptions import ClientError

        redshift_data = session.client("redshift-data")
        sql = (
            "SELECT schemaname || '.' || matviewname as full_name FROM pg_matviews "
            f"WHERE schemaname = '{self.schema_name}' ORDER BY matviewname;"
        )
        exec_params: Dict[str, Any] = {"ClusterIdentifier": self.cluster_identifier, "Database": self.database, "Sql": sql}
        if self.secret_arn:
            exec_params["SecretArn"] = self.secret_arn
        elif self.db_user:
            exec_params["DbUser"] = self.db_user
        try:
            response = redshift_data.execute_statement(**exec_params)
            statement_id = response["Id"]
            max_wait, elapsed = 30, 0
            while elapsed < max_wait:
                if redshift_data.describe_statement(Id=statement_id)["Status"] == "FINISHED":
                    break
                time.sleep(1)
                elapsed += 1
            result_response = redshift_data.get_statement_result(Id=statement_id)
            views = []
            for record in result_response.get("Records", []):
                view_name = record[0].get("stringValue", "")
                if view_name and self._matches_filters(view_name.split(".")[-1]):
                    views.append(view_name)
            return views
        except ClientError as e:
            raise Exception(f"Failed to list materialized views: {e}")

    def _list_scheduled_queries(self, session) -> List[Dict[str, Any]]:
        """List Redshift scheduled queries.

        Confirmed directly against the installed botocore service model: AWS's
        own "schedule a query" feature for Redshift creates an EventBridge
        (classic `events`) RULE with a `ScheduleExpression` whose TARGET
        carries a `RedshiftDataParameters` block. A rule matches this
        component when its target's `RedshiftDataParameters.Database` equals
        `self.database`.
        """
        if self.demo_mode:
            return []
        from botocore.exceptions import ClientError

        events = session.client("events")
        matches: List[Dict[str, Any]] = []
        try:
            rule_paginator = events.get_paginator("list_rules")
            for rule_page in rule_paginator.paginate():
                for rule in rule_page.get("Rules", []):
                    rule_name = rule.get("Name", "")
                    schedule_expression = rule.get("ScheduleExpression")
                    if not schedule_expression or not self._matches_filters(rule_name):
                        continue
                    target_paginator = events.get_paginator("list_targets_by_rule")
                    for target_page in target_paginator.paginate(Rule=rule_name):
                        for target in target_page.get("Targets", []):
                            rdp = target.get("RedshiftDataParameters")
                            if not rdp or rdp.get("Database") != self.database:
                                continue
                            matches.append({
                                "rule_name": rule_name, "schedule_expression": schedule_expression,
                                "target_id": target.get("Id", ""), "redshift_data_parameters": rdp,
                            })
        except ClientError as e:
            raise Exception(f"Failed to list EventBridge rules/targets: {e}")
        return matches

    def write_state_to_path(self, state_path: Path) -> None:
        """Discover procedures/matviews/scheduled-queries once and cache to
        disk. A missing credential or unreachable cluster must not crash the
        whole code location load -- fall back to empty state, same as
        `warehouse_schema_assets`/`sql_server_stored_procedure_workspace`."""
        state: Dict[str, Any] = {"procedures": [], "matviews": [], "scheduled_queries": []}
        try:
            session = None if self.demo_mode else self._get_boto3_session()
            if self.import_stored_procedures:
                state["procedures"] = self._list_stored_procedures(session)
            if self.import_materialized_views:
                state["matviews"] = self._list_materialized_views(session)
            if self.import_scheduled_queries:
                state["scheduled_queries"] = self._list_scheduled_queries(session)
        except Exception:  # noqa: BLE001
            state = {"procedures": [], "matviews": [], "scheduled_queries": []}
        state_path.write_text(json.dumps(state), encoding="utf-8")

    # ─── Asset specs + executables ──────────────────────────────────────────

    def _procedure_spec(self, proc_name: str, partitions_def) -> dg.AssetSpec:
        asset_key = f"procedure_{proc_name}"
        base_kwargs: Dict[str, Any] = dict(
            key=dg.AssetKey.from_user_string(asset_key),
            deps=[],
            group_name=self.group_name,
            description=f"Redshift stored procedure {proc_name}",
            metadata={"procedure_name": proc_name, "schema": self.schema_name, "cluster": self.cluster_identifier},
            partitions_def=partitions_def,
        )
        return dg.AssetSpec(**_apply_entity_overrides(base_kwargs, proc_name, self.procedures_by_name))

    def _matview_spec(self, view_name: str, partitions_def) -> dg.AssetSpec:
        simple_name = view_name.split(".")[-1]
        asset_key = f"matview_{simple_name}"
        base_kwargs: Dict[str, Any] = dict(
            key=dg.AssetKey.from_user_string(asset_key),
            deps=[],
            group_name=self.group_name,
            description=f"Redshift materialized view {view_name}",
            metadata={"view_name": view_name, "schema": self.schema_name, "cluster": self.cluster_identifier},
            partitions_def=partitions_def,
        )
        return dg.AssetSpec(**_apply_entity_overrides(base_kwargs, simple_name, self.matviews_by_name))

    def _make_procedure_asset(self, spec: dg.AssetSpec, proc_name: str):
        _self = self

        @dg.asset(
            key=spec.key, deps=spec.deps, group_name=spec.group_name, description=spec.description,
            metadata=dict(spec.metadata or {}), tags=dict(spec.tags or {}), kinds=spec.kinds or {"aws", "redshift"},
            owners=list(spec.owners or []), partitions_def=spec.partitions_def,
        )
        def procedure_asset(context: dg.AssetExecutionContext):
            raw_params = dict((_self.procedures_by_name or {}).get(proc_name, {}).get("params") or {})
            resolved_params = _render_params(raw_params, context)

            if _self.demo_mode:
                context.log.info(f"[REDSHIFT DEMO] CALL {_self.schema_name}.{proc_name}({resolved_params}) -> Succeeded")
                return {"procedure_name": proc_name, "schema": _self.schema_name, "status": "SUCCEEDED"}

            session = _self._get_boto3_session()
            placeholders = ", ".join(f":{name}" for name in resolved_params)
            sql = f"CALL {_self.schema_name}.{proc_name}({placeholders});"
            parameters = [{"name": name, "value": value} for name, value in resolved_params.items()]
            context.log.info(f"Executing stored procedure: {sql}")
            result = _self._execute_sql(session, sql, context, parameters=parameters or None)
            return {"procedure_name": proc_name, "schema": _self.schema_name, **result}

        return procedure_asset

    def _make_matview_asset(self, spec: dg.AssetSpec, view_name: str):
        _self = self

        @dg.asset(
            key=spec.key, deps=spec.deps, group_name=spec.group_name, description=spec.description,
            metadata=dict(spec.metadata or {}), tags=dict(spec.tags or {}), kinds=spec.kinds or {"aws", "redshift"},
            owners=list(spec.owners or []), partitions_def=spec.partitions_def,
        )
        def matview_asset(context: dg.AssetExecutionContext):
            if _self.demo_mode:
                context.log.info(f"[REDSHIFT DEMO] REFRESH MATERIALIZED VIEW {view_name} -> Succeeded")
                return {"view_name": view_name, "schema": _self.schema_name, "status": "SUCCEEDED"}

            session = _self._get_boto3_session()
            sql = f"REFRESH MATERIALIZED VIEW {view_name};"
            context.log.info(f"Refreshing materialized view: {sql}")
            result = _self._execute_sql(session, sql, context)
            return {"view_name": view_name, "schema": _self.schema_name, **result}

        return matview_asset

    def _make_asset_check(self, asset_key: dg.AssetKey, entity_name: str, check_cfg: Dict[str, Any]):
        _self = self
        sql = check_cfg["sql"]
        blocking = bool(check_cfg.get("blocking", False))
        description = check_cfg.get("description") or f"Violation-count check for {entity_name}"

        @dg.asset_check(asset=asset_key, name=f"{entity_name}_check", blocking=blocking, description=description)
        def _check(context: dg.AssetCheckExecutionContext):
            if _self.demo_mode:
                return dg.AssetCheckResult(passed=True, metadata={"violation_count": 0, "demo_mode": True})
            session = _self._get_boto3_session()
            count = _self._execute_sql_and_fetch_scalar(session, sql, context)
            passed = (count in (0, "0", None))
            return dg.AssetCheckResult(passed=passed, metadata={"violation_count": count})

        return _check

    def _make_scheduled_query_asset(self, sq: Dict[str, Any], asset_key: str, override_deps: List[dg.AssetKey]):
        _self = self
        rule_name = sq["rule_name"]
        rdp = sq["redshift_data_parameters"]

        @dg.asset(
            key=dg.AssetKey.from_user_string(asset_key), deps=override_deps, group_name=self.group_name,
            metadata={"rule_name": rule_name, "schedule_expression": sq["schedule_expression"], "database": rdp.get("Database", "")},
        )
        def scheduled_query_asset(context: dg.AssetExecutionContext):
            if _self.demo_mode:
                context.log.info(f"[REDSHIFT DEMO] re-execute scheduled query rule {rule_name!r} -> Succeeded")
                return {"rule_name": rule_name, "schedule_expression": sq["schedule_expression"], "status": "SUCCEEDED"}

            session = _self._get_boto3_session()
            redshift_data = session.client("redshift-data")
            exec_params: Dict[str, Any] = {"Database": rdp["Database"]}
            if _self.cluster_identifier:
                exec_params["ClusterIdentifier"] = _self.cluster_identifier
            if rdp.get("SecretManagerArn"):
                exec_params["SecretArn"] = rdp["SecretManagerArn"]
            elif rdp.get("DbUser"):
                exec_params["DbUser"] = rdp["DbUser"]
            elif _self.secret_arn:
                exec_params["SecretArn"] = _self.secret_arn
            elif _self.db_user:
                exec_params["DbUser"] = _self.db_user

            sqls = rdp.get("Sqls")
            if sqls:
                context.log.info(f"Re-executing scheduled query batch for rule {rule_name!r} ({len(sqls)} statement(s))")
                response = redshift_data.batch_execute_statement(Sqls=list(sqls), **exec_params)
                result = _self._poll_statement(redshift_data, response["Id"], context)
            else:
                sql = rdp.get("Sql")
                if not sql:
                    raise Exception(f"Scheduled query rule {rule_name!r}'s RedshiftDataParameters has neither Sql nor Sqls set -- nothing to execute.")
                context.log.info(f"Re-executing scheduled query for rule {rule_name!r}")
                exec_params["Sql"] = sql
                result = _self._execute_sql_with_params(session, exec_params, context)

            return {"rule_name": rule_name, "schedule_expression": sq["schedule_expression"], **result}

        return scheduled_query_asset

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='AWS Redshift', editable=True)

    def build_defs_from_state(self, context: dg.ComponentLoadContext, state_path: Optional[Path]) -> dg.Definitions:
        if state_path is None or not state_path.exists():
            return dg.Definitions()
        state = json.loads(state_path.read_text(encoding="utf-8"))

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_cron_schedule, self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        assets: List[Any] = []
        checks: List[Any] = []

        for proc_name in state.get("procedures", []):
            spec = self._procedure_spec(proc_name, partitions_def)
            assets.append(self._make_procedure_asset(spec, proc_name))
            check_cfg = (self.asset_checks_by_name or {}).get(proc_name)
            if check_cfg:
                checks.append(self._make_asset_check(spec.key, proc_name, check_cfg))

        for view_name in state.get("matviews", []):
            simple_name = view_name.split(".")[-1]
            spec = self._matview_spec(view_name, partitions_def)
            assets.append(self._make_matview_asset(spec, view_name))
            check_cfg = (self.asset_checks_by_name or {}).get(simple_name)
            if check_cfg:
                checks.append(self._make_asset_check(spec.key, simple_name, check_cfg))

        for sq in state.get("scheduled_queries", []):
            asset_key = f"scheduled_query_{sq['rule_name']}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_scheduled_query_asset(sq, asset_key, override_deps))

        if not assets:
            return dg.Definitions()
        return dg.Definitions(assets=assets, asset_checks=checks or None)
