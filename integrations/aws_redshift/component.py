"""AWS Redshift Component.

Import AWS Redshift scheduled queries, stored procedures, and materialized views
as Dagster assets for orchestrating data warehouse operations.
"""

from dagster import AssetKey  # auto-added for hierarchical keys

import re
import time
from dataclasses import dataclass
from typing import Optional, List, Dict, Any

import boto3
from botocore.exceptions import ClientError

from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    asset,
    Resolvable,
    Model,
)
from pydantic import Field


# ─── Asset overrides (inline; kept per-component to preserve self-containment) ─
#
# Per-asset override applied after enumeration. Today supports `depends_on` —
# a list of upstream Dagster asset keys (strings; slash-delimited becomes a
# hierarchical AssetKey). Extend with more fields as needed (group, tags,
# description). Matches the pattern used by the official Databricks workspace
# component's `attributes.asset_overrides.<key>.depends_on`.


@dataclass
class AssetOverride(Resolvable):
    depends_on: Optional[List[str]] = None


def _resolve_override_deps(
    asset_overrides: Optional[Dict[str, "AssetOverride"]],
    lookup_key: str,
) -> List[AssetKey]:
    if not asset_overrides:
        return []
    ov = asset_overrides.get(lookup_key)
    if not ov or not ov.depends_on:
        return []
    return [AssetKey(d.split("/")) if "/" in d else AssetKey(d) for d in ov.depends_on]


class AWSRedshiftComponent(Component, Model, Resolvable):
    """Component for importing AWS Redshift entities as Dagster assets.

    Supports importing:
    - Scheduled Queries (trigger query execution)
    - Stored Procedures (execute procedures)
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
        ```
    """

    aws_region: str = Field(
        description="AWS region"
    )

    aws_access_key_id: Optional[str] = Field(
        default=None,
        description="AWS access key ID (optional if using IAM role)"
    )

    aws_secret_access_key: Optional[str] = Field(
        default=None,
        description="AWS secret access key (optional if using IAM role)"
    )

    aws_session_token: Optional[str] = Field(
        default=None,
        description="AWS session token for temporary credentials (optional)"
    )

    cluster_identifier: str = Field(
        description="Redshift cluster identifier"
    )

    database: str = Field(
        description="Redshift database name"
    )

    db_user: Optional[str] = Field(
        default=None,
        description="Database user (optional if using IAM authentication)"
    )

    secret_arn: Optional[str] = Field(
        default=None,
        description="AWS Secrets Manager ARN for database credentials (optional)"
    )

    import_scheduled_queries: bool = Field(
        default=True,
        description="Import scheduled queries as materializable assets"
    )

    import_stored_procedures: bool = Field(
        default=True,
        description="Import stored procedures as materializable assets"
    )

    import_materialized_views: bool = Field(
        default=True,
        description="Import materialized views as materializable assets"
    )

    filter_by_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to filter entities by name"
    )

    exclude_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to exclude entities by name"
    )

    schema_name: Optional[str] = Field(
        default="public",
        description="Schema name to query for procedures and views"
    )

    group_name: str = Field(
        default="aws_redshift",
        description="Asset group name for all imported assets"
    )

    description: Optional[str] = Field(
        default=None,
        description="Description for the AWS Redshift component"
    )

    asset_overrides: Optional[Dict[str, AssetOverride]] = Field(
        default=None,
        description=(
            "Per-asset overrides keyed by the emitted asset's name (e.g. "
            "`procedure_daily_rollup`, `matview_customer_summary`). Today supports "
            "`depends_on: [upstream_key, ...]` to add Dagster asset dependencies. "
            "Matches the pattern used by the official Databricks workspace component."
        ),
    )

    def _get_boto3_session(self) -> boto3.Session:
        """Create boto3 session with credentials."""
        session_kwargs = {"region_name": self.aws_region}

        if self.aws_access_key_id and self.aws_secret_access_key:
            session_kwargs["aws_access_key_id"] = self.aws_access_key_id
            session_kwargs["aws_secret_access_key"] = self.aws_secret_access_key

        if self.aws_session_token:
            session_kwargs["aws_session_token"] = self.aws_session_token

        return boto3.Session(**session_kwargs)

    def _matches_filters(self, name: str) -> bool:
        """Check if entity matches name filters."""
        # Name pattern filter
        if self.filter_by_name_pattern:
            if not re.search(self.filter_by_name_pattern, name):
                return False

        # Exclusion pattern
        if self.exclude_name_pattern:
            if re.search(self.exclude_name_pattern, name):
                return False

        return True

    def _execute_sql(self, session: boto3.Session, sql: str, context: AssetExecutionContext) -> Dict[str, Any]:
        """Execute SQL statement using Redshift Data API against this component's
        OWN cluster_identifier/database/db_user/secret_arn."""
        exec_params = {
            "ClusterIdentifier": self.cluster_identifier,
            "Database": self.database,
            "Sql": sql,
        }
        if self.secret_arn:
            exec_params["SecretArn"] = self.secret_arn
        elif self.db_user:
            exec_params["DbUser"] = self.db_user
        return self._execute_sql_with_params(session, exec_params, context)

    def _execute_sql_with_params(
        self, session: boto3.Session, exec_params: Dict[str, Any], context: AssetExecutionContext,
    ) -> Dict[str, Any]:
        """Execute a fully-specified Redshift Data API statement (`execute_statement`
        kwargs built by the caller) and poll it to completion. Factored out of
        `_execute_sql` so a scheduled-query asset can execute with the EventBridge
        rule's OWN `Database`/`DbUser`/`SecretArn`/`Sql` -- which may differ from
        this component's own defaults -- without duplicating the poll loop."""
        redshift_data = session.client("redshift-data")

        try:
            # Execute statement
            response = redshift_data.execute_statement(**exec_params)
            statement_id = response["Id"]

            context.log.info(f"Statement execution started: {statement_id}")

            # Wait for completion (max 10 minutes)
            max_wait = 600
            poll_interval = 2
            elapsed = 0

            while elapsed < max_wait:
                describe_response = redshift_data.describe_statement(Id=statement_id)
                status = describe_response["Status"]

                if status == "FINISHED":
                    context.log.info("Statement execution completed successfully")

                    # Get result metadata
                    result_metadata = {
                        "statement_id": statement_id,
                        "status": status,
                        "duration_ms": describe_response.get("Duration", 0) / 1000000,  # Convert to ms
                        "rows_affected": describe_response.get("ResultRows", 0),
                    }

                    return result_metadata

                elif status == "FAILED":
                    error = describe_response.get("Error", "Unknown error")
                    context.log.error(f"Statement execution failed: {error}")
                    raise Exception(f"SQL execution failed: {error}")

                elif status == "ABORTED":
                    context.log.error("Statement execution was aborted")
                    raise Exception("SQL execution was aborted")

                time.sleep(poll_interval)
                elapsed += poll_interval

            context.log.warning(f"Statement execution timed out after {max_wait} seconds")
            return {
                "statement_id": statement_id,
                "status": "TIMEOUT",
            }

        except ClientError as e:
            context.log.error(f"Failed to execute SQL: {e}")
            raise

    def _list_stored_procedures(self, session: boto3.Session) -> List[str]:
        """List stored procedures in the schema."""
        redshift_data = session.client("redshift-data")

        sql = f"""
        SELECT proname
        FROM pg_proc
        JOIN pg_namespace ON pg_proc.pronamespace = pg_namespace.oid
        WHERE pg_namespace.nspname = '{self.schema_name}'
        AND prokind = 'p'
        ORDER BY proname;
        """

        exec_params = {
            "ClusterIdentifier": self.cluster_identifier,
            "Database": self.database,
            "Sql": sql,
        }

        if self.secret_arn:
            exec_params["SecretArn"] = self.secret_arn
        elif self.db_user:
            exec_params["DbUser"] = self.db_user

        try:
            response = redshift_data.execute_statement(**exec_params)
            statement_id = response["Id"]

            # Wait for completion
            max_wait = 30
            elapsed = 0
            while elapsed < max_wait:
                describe_response = redshift_data.describe_statement(Id=statement_id)
                if describe_response["Status"] == "FINISHED":
                    break
                time.sleep(1)
                elapsed += 1

            # Get results
            result_response = redshift_data.get_statement_result(Id=statement_id)
            procedures = []

            for record in result_response.get("Records", []):
                proc_name = record[0].get("stringValue", "")
                if proc_name and self._matches_filters(proc_name):
                    procedures.append(proc_name)

            return procedures

        except ClientError as e:
            raise Exception(f"Failed to list stored procedures: {e}")

    def _list_materialized_views(self, session: boto3.Session) -> List[str]:
        """List materialized views in the schema."""
        redshift_data = session.client("redshift-data")

        sql = f"""
        SELECT schemaname || '.' || matviewname as full_name
        FROM pg_matviews
        WHERE schemaname = '{self.schema_name}'
        ORDER BY matviewname;
        """

        exec_params = {
            "ClusterIdentifier": self.cluster_identifier,
            "Database": self.database,
            "Sql": sql,
        }

        if self.secret_arn:
            exec_params["SecretArn"] = self.secret_arn
        elif self.db_user:
            exec_params["DbUser"] = self.db_user

        try:
            response = redshift_data.execute_statement(**exec_params)
            statement_id = response["Id"]

            # Wait for completion
            max_wait = 30
            elapsed = 0
            while elapsed < max_wait:
                describe_response = redshift_data.describe_statement(Id=statement_id)
                if describe_response["Status"] == "FINISHED":
                    break
                time.sleep(1)
                elapsed += 1

            # Get results
            result_response = redshift_data.get_statement_result(Id=statement_id)
            views = []

            for record in result_response.get("Records", []):
                view_name = record[0].get("stringValue", "")
                if view_name and self._matches_filters(view_name):
                    views.append(view_name)

            return views

        except ClientError as e:
            raise Exception(f"Failed to list materialized views: {e}")

    def _list_scheduled_queries(self, session: boto3.Session) -> List[Dict[str, Any]]:
        """List Redshift scheduled queries.

        Confirmed directly against the installed botocore service model
        (`events` client, boto3 1.43.103): AWS's own "schedule a query"
        feature for Redshift creates an Amazon EventBridge (classic
        `events`, NOT the separate `scheduler` service) RULE with a
        `ScheduleExpression` whose TARGET carries a `RedshiftDataParameters`
        block (`Database` required; `DbUser`/`SecretManagerArn`/`Sql`/
        `Sqls`/`StatementName` optional) -- this matches AWS's own
        documented "Scheduling Amazon Redshift Data API operations with
        Amazon EventBridge" pattern. A rule matches this component when its
        target's `RedshiftDataParameters.Database` equals `self.database`;
        cluster/workgroup matching isn't attempted since the target's own
        `Arn` format differs between provisioned clusters and Redshift
        Serverless workgroups and parsing it would be unconfirmed guesswork.
        """
        events = session.client("events")
        matches: List[Dict[str, Any]] = []

        try:
            rule_paginator = events.get_paginator("list_rules")
            for rule_page in rule_paginator.paginate():
                for rule in rule_page.get("Rules", []):
                    rule_name = rule.get("Name", "")
                    schedule_expression = rule.get("ScheduleExpression")
                    if not schedule_expression:
                        continue  # event-pattern rule, not a scheduled one
                    if not self._matches_filters(rule_name):
                        continue

                    target_paginator = events.get_paginator("list_targets_by_rule")
                    for target_page in target_paginator.paginate(Rule=rule_name):
                        for target in target_page.get("Targets", []):
                            rdp = target.get("RedshiftDataParameters")
                            if not rdp:
                                continue
                            if rdp.get("Database") != self.database:
                                continue
                            matches.append({
                                "rule_name": rule_name,
                                "schedule_expression": schedule_expression,
                                "target_id": target.get("Id", ""),
                                "redshift_data_parameters": rdp,
                            })

        except ClientError as e:
            raise Exception(f"Failed to list EventBridge rules/targets: {e}")

        return matches

    def _get_scheduled_query_assets(self, session: boto3.Session) -> List:
        """Generate scheduled query assets -- one per matched EventBridge rule
        target whose RedshiftDataParameters.Database matches this component."""
        assets = []
        scheduled_queries = self._list_scheduled_queries(session)

        for sq in scheduled_queries:
            asset_key = f"scheduled_query_{sq['rule_name']}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_scheduled_query_asset(sq, asset_key, override_deps))

        return assets

    def _make_scheduled_query_asset(self, sq: Dict[str, Any], asset_key: str, override_deps: List[AssetKey]):
        """Factory for ONE scheduled-query asset -- a real closure over `sq`/
        `asset_key` (not a loop-body default param -- see `_make_procedure_asset`'s
        docstring for why that pattern is broken)."""
        rule_name = sq["rule_name"]
        rdp = sq["redshift_data_parameters"]

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            metadata={
                "rule_name": rule_name,
                "schedule_expression": sq["schedule_expression"],
                "database": rdp.get("Database", ""),
            },
        )
        def scheduled_query_asset(context: AssetExecutionContext):
            """Re-execute this EventBridge-scheduled Redshift query NOW, via
            Dagster, using the SAME RedshiftDataParameters the schedule itself
            carries (Database/DbUser/SecretManagerArn/Sql(s))."""
            session = self._get_boto3_session()
            redshift_data = session.client("redshift-data")

            exec_params: Dict[str, Any] = {"Database": rdp["Database"]}
            if self.cluster_identifier:
                exec_params["ClusterIdentifier"] = self.cluster_identifier
            if rdp.get("SecretManagerArn"):
                exec_params["SecretArn"] = rdp["SecretManagerArn"]
            elif rdp.get("DbUser"):
                exec_params["DbUser"] = rdp["DbUser"]
            elif self.secret_arn:
                exec_params["SecretArn"] = self.secret_arn
            elif self.db_user:
                exec_params["DbUser"] = self.db_user

            sqls = rdp.get("Sqls")
            if sqls:
                context.log.info(f"Re-executing scheduled query batch for rule {rule_name!r} ({len(sqls)} statement(s))")
                response = redshift_data.batch_execute_statement(Sqls=list(sqls), **exec_params)
                statement_id = response["Id"]
                result = self._poll_statement(redshift_data, statement_id, context)
            else:
                sql = rdp.get("Sql")
                if not sql:
                    raise Exception(
                        f"Scheduled query rule {rule_name!r}'s RedshiftDataParameters has "
                        "neither Sql nor Sqls set -- nothing to execute."
                    )
                context.log.info(f"Re-executing scheduled query for rule {rule_name!r}")
                exec_params["Sql"] = sql
                result = self._execute_sql_with_params(session, exec_params, context)

            return {
                "rule_name": rule_name,
                "schedule_expression": sq["schedule_expression"],
                **result,
            }

        return scheduled_query_asset

    def _poll_statement(self, redshift_data, statement_id: str, context: AssetExecutionContext) -> Dict[str, Any]:
        """Poll a (possibly batch) statement id to a terminal state -- shared
        by `batch_execute_statement` callers (describe_statement works for
        both single and batch statement ids)."""
        max_wait = 600
        poll_interval = 2
        elapsed = 0
        while elapsed < max_wait:
            describe_response = redshift_data.describe_statement(Id=statement_id)
            status = describe_response["Status"]
            if status == "FINISHED":
                return {
                    "statement_id": statement_id,
                    "status": status,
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

    def _get_stored_procedure_assets(self, session: boto3.Session) -> List:
        """Generate stored procedure assets."""
        assets = []
        procedures = self._list_stored_procedures(session)

        for proc_name in procedures:
            asset_key = f"procedure_{proc_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_procedure_asset(proc_name, asset_key, override_deps))

        return assets

    def _make_procedure_asset(self, proc_name: str, asset_key: str, override_deps: List[AssetKey]):
        """Factory for ONE stored-procedure asset.

        Deliberately a separate method, not a function defined inline in the
        loop with `proc_name=proc_name`-style default params -- Dagster's
        `@asset` decorator treats every non-`context` parameter with a
        default value as an upstream asset INPUT DEPENDENCY, not a plain
        closure capture (confirmed empirically: the original pattern here
        silently created a phantom dependency on a nonexistent asset named
        `proc_name`). A factory method gives each asset a real Python
        closure instead, with `context` as the compute function's only
        parameter.
        """

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            metadata={
                "procedure_name": proc_name,
                "schema": self.schema_name,
                "cluster": self.cluster_identifier,
            },
        )
        def procedure_asset(context: AssetExecutionContext):
            """Execute Redshift stored procedure."""
            session = self._get_boto3_session()

            # Call stored procedure
            sql = f"CALL {self.schema_name}.{proc_name}();"
            context.log.info(f"Executing stored procedure: {sql}")

            result = self._execute_sql(session, sql, context)

            return {
                "procedure_name": proc_name,
                "schema": self.schema_name,
                **result,
            }

        return procedure_asset

    def _get_materialized_view_assets(self, session: boto3.Session) -> List:
        """Generate materialized view assets."""
        assets = []
        views = self._list_materialized_views(session)

        for view_name in views:
            # Extract just the view name without schema
            simple_name = view_name.split('.')[-1]
            asset_key = f"matview_{simple_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_matview_asset(view_name, asset_key, override_deps))

        return assets

    def _make_matview_asset(self, view_name: str, asset_key: str, override_deps: List[AssetKey]):
        """Factory for ONE materialized-view asset -- see `_make_procedure_asset`'s
        docstring for why this is a factory method, not an inline closure
        with default-param loop-variable capture."""

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            metadata={
                "view_name": view_name,
                "schema": self.schema_name,
                "cluster": self.cluster_identifier,
            },
        )
        def matview_asset(context: AssetExecutionContext):
            """Refresh Redshift materialized view."""
            session = self._get_boto3_session()

            # Refresh materialized view
            sql = f"REFRESH MATERIALIZED VIEW {view_name};"
            context.log.info(f"Refreshing materialized view: {sql}")

            result = self._execute_sql(session, sql, context)

            return {
                "view_name": view_name,
                "schema": self.schema_name,
                **result,
            }

        return matview_asset

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='AWS Redshift', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions from this component."""
        session = self._get_boto3_session()

        assets = []

        # Import scheduled queries
        if self.import_scheduled_queries:
            assets.extend(self._get_scheduled_query_assets(session))

        # Import stored procedures
        if self.import_stored_procedures:
            assets.extend(self._get_stored_procedure_assets(session))

        # Import materialized views
        if self.import_materialized_views:
            assets.extend(self._get_materialized_view_assets(session))

        return Definitions(
            assets=assets,
        )
