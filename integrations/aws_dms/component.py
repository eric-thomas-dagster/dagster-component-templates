"""AWS Database Migration Service (DMS) Component.

Import AWS DMS replication tasks and Zero ETL integrations as Dagster assets
for database migrations, CDC, and continuous replication.
"""

from dagster import AssetKey  # auto-added for hierarchical keys

import re
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta

try:
    import boto3
    from botocore.exceptions import ClientError
except ImportError:
    boto3 = None  # type: ignore[assignment]
    ClientError = Exception  # type: ignore[assignment,misc]

from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    asset,
    sensor,
    SensorEvaluationContext,
    SensorResult,
    AssetMaterialization,
    Resolvable,
    Model,
    MetadataValue,
)
from pydantic import Field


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


class AWSDMSComponent(Component, Model, Resolvable):
    """Component for importing AWS DMS and Zero ETL entities as Dagster assets.

    Supports importing:
    - Replication Tasks (CDC and migration tasks)
    - Zero ETL Integrations (Aurora/RDS to Redshift, DynamoDB to OpenSearch)

    Example:
        ```yaml
        type: dagster_community_components.AWSDMSComponent
        attributes:
          aws_region: us-east-1
          aws_access_key_id: "{{ env('AWS_ACCESS_KEY_ID') }}"
          aws_secret_access_key: "{{ env('AWS_SECRET_ACCESS_KEY') }}"
          import_replication_tasks: true
          import_zero_etl_integrations: true
        ```
    """

    aws_region: str = Field(
        description="AWS region (e.g., us-east-1)"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an AWS access key login in this project (a service_login_resource component). It fills in whichever of these are left empty: aws_access_key_id, aws_secret_access_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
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

    import_replication_tasks: bool = Field(
        default=True,
        description="Import replication tasks as materializable assets"
    )

    import_zero_etl_integrations: bool = Field(
        default=False,
        description="Import Zero ETL integrations as observable assets"
    )

    filter_by_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to filter entities by name"
    )

    exclude_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to exclude entities by name"
    )

    filter_by_tags: Optional[str] = Field(
        default=None,
        description="Comma-separated tag keys to filter entities (e.g., 'env,team')"
    )

    replication_task_type: str = Field(
        default="start-replication",
        description="Task start type: start-replication, resume-processing, or reload-target"
    )

    poll_interval_seconds: int = Field(
        default=60,
        description="Sensor poll interval in seconds"
    )

    generate_sensor: bool = Field(
        default=True,
        description="Generate observation sensor for replication task runs"
    )

    group_name: str = Field(
        default="aws_dms",
        description="Asset group name for all imported assets"
    )

    description: Optional[str] = Field(
        default=None,
        description="Description for the AWS DMS component"
    )

    def _get_client(self):
        """Create AWS DMS client."""
        session_config = {"region_name": self.aws_region}

        if self.aws_access_key_id and self.aws_secret_access_key:
            session_config["aws_access_key_id"] = self.aws_access_key_id
            session_config["aws_secret_access_key"] = self.aws_secret_access_key

        if self.aws_session_token:
            session_config["aws_session_token"] = self.aws_session_token

        session = boto3.Session(**session_config)
        return session.client("dms")

    def _matches_filters(self, name: str, tags: Optional[List[Dict]] = None) -> bool:
        """Check if entity matches name and tag filters."""
        # Name pattern filter
        if self.filter_by_name_pattern:
            if not re.search(self.filter_by_name_pattern, name):
                return False

        # Exclusion pattern
        if self.exclude_name_pattern:
            if re.search(self.exclude_name_pattern, name):
                return False

        # Tag filter
        if self.filter_by_tags and tags:
            required_keys = [k.strip() for k in self.filter_by_tags.split(",")]
            tag_keys = [tag["Key"] for tag in tags]
            if not all(key in tag_keys for key in required_keys):
                return False

        return True

    def _list_replication_tasks(self, client) -> List[Dict]:
        """List all replication tasks."""
        tasks = []
        paginator = client.get_paginator("describe_replication_tasks")

        for page in paginator.paginate():
            for task in page.get("ReplicationTasks", []):
                task_name = task.get("ReplicationTaskIdentifier", "")
                tags = task.get("Tags", [])

                if self._matches_filters(task_name, tags):
                    tasks.append({
                        "arn": task["ReplicationTaskArn"],
                        "name": task_name,
                        "status": task.get("Status", "unknown"),
                        "migration_type": task.get("MigrationType", "unknown"),
                    })

        return tasks

    def _get_replication_task_assets(self, client) -> List:
        """Generate replication task assets."""
        assets = []
        tasks = self._list_replication_tasks(client)

        for task_info in tasks:
            task_name = task_info["name"]
            task_arn = task_info["arn"]
            asset_key = f"dms_task_{task_name}"

            @asset(
                key=AssetKey.from_user_string(asset_key),
                group_name=self.group_name,
                metadata={
                    "task_name": task_name,
                    "task_arn": task_arn,
                    "migration_type": task_info["migration_type"],
                },
            )
            def replication_task_asset(
                context: AssetExecutionContext,
                task_name=task_name,
                task_arn=task_arn,
                migration_type=task_info["migration_type"],
            ):
                """Start AWS DMS replication task."""
                dms_client = self._get_client()

                # Get current task status
                response = dms_client.describe_replication_tasks(
                    Filters=[{"Name": "replication-task-arn", "Values": [task_arn]}]
                )

                if not response["ReplicationTasks"]:
                    raise Exception(f"Replication task {task_name} not found")

                task = response["ReplicationTasks"][0]
                current_status = task["Status"]

                context.log.info(f"Current task status: {current_status}")

                # Start task if not running
                if current_status in ["ready", "stopped", "failed"]:
                    context.log.info(f"Starting replication task: {task_name}")

                    try:
                        start_response = dms_client.start_replication_task(
                            ReplicationTaskArn=task_arn,
                            StartReplicationTaskType=self.replication_task_type,
                        )

                        context.log.info(f"Task started: {start_response['ReplicationTask']['Status']}")

                        # Wait for task to reach running state
                        import time
                        max_wait = 600  # 10 minutes
                        elapsed = 0
                        poll_interval = 30

                        while elapsed < max_wait:
                            time.sleep(poll_interval)
                            elapsed += poll_interval

                            response = dms_client.describe_replication_tasks(
                                Filters=[{"Name": "replication-task-arn", "Values": [task_arn]}]
                            )

                            if response["ReplicationTasks"]:
                                task = response["ReplicationTasks"][0]
                                status = task["Status"]
                                context.log.info(f"Task status: {status}")

                                if status == "running":
                                    break
                                elif status in ["failed", "stopped"]:
                                    raise Exception(f"Task failed to start: {status}")

                    except ClientError as e:
                        context.log.error(f"Error starting task: {e}")
                        raise

                # Get task statistics
                stats = task.get("ReplicationTaskStats", {})

                metadata = {
                    "task_name": task_name,
                    "status": task["Status"],
                    "migration_type": migration_type,
                    "start_time": str(task.get("ReplicationTaskStartDate", "")),
                    "full_load_progress": stats.get("FullLoadProgressPercent", 0),
                    "tables_loaded": stats.get("TablesLoaded", 0),
                    "tables_loading": stats.get("TablesLoading", 0),
                    "tables_errored": stats.get("TablesErrored", 0),
                }

                # CDC-specific metrics
                if migration_type in ["full-load-and-cdc", "cdc"]:
                    metadata.update({
                        "cdc_latency_source": stats.get("CDCLatencySource", 0),
                        "cdc_latency_target": stats.get("CDCLatencyTarget", 0),
                    })

                return metadata

            assets.append(replication_task_asset)

        return assets

    def _get_observation_sensor(self, client):
        """Generate sensor to observe replication task runs."""

        @sensor(
            name=f"{self.group_name}_observation_sensor",
            minimum_interval_seconds=self.poll_interval_seconds,
        )
        def dms_observation_sensor(context: SensorEvaluationContext):
            """Sensor to observe AWS DMS replication task status.

            Returns AssetMaterializations via SensorResult — direct
            `yield AssetMaterialization` is silently dropped by Dagster.
            """
            dms_client = self._get_client()

            # Get all replication tasks
            tasks = self._list_replication_tasks(dms_client)

            asset_events: List[AssetMaterialization] = []
            for task_info in tasks:
                task_name = task_info["name"]
                task_arn = task_info["arn"]

                # Get task details
                response = dms_client.describe_replication_tasks(
                    Filters=[{"Name": "replication-task-arn", "Values": [task_arn]}]
                )

                if not response["ReplicationTasks"]:
                    continue

                task = response["ReplicationTasks"][0]
                status = task["Status"]

                # Emit materialization for running tasks with progress
                if status in ["running", "stopped", "failed"]:
                    stats = task.get("ReplicationTaskStats", {})
                    asset_key = f"dms_task_{task_name}"

                    metadata = {
                        "task_name": MetadataValue.text(task_name),
                        "status": MetadataValue.text(status),
                        "migration_type": MetadataValue.text(task_info["migration_type"]),
                        "full_load_progress": MetadataValue.float(
                            stats.get("FullLoadProgressPercent", 0)
                        ),
                        "tables_loaded": MetadataValue.int(stats.get("TablesLoaded", 0)),
                        "tables_loading": MetadataValue.int(stats.get("TablesLoading", 0)),
                        "tables_errored": MetadataValue.int(stats.get("TablesErrored", 0)),
                    }

                    # CDC-specific metrics
                    if task_info["migration_type"] in ["full-load-and-cdc", "cdc"]:
                        metadata.update({
                            "cdc_latency_source": MetadataValue.float(
                                stats.get("CDCLatencySource", 0)
                            ),
                            "cdc_latency_target": MetadataValue.float(
                                stats.get("CDCLatencyTarget", 0)
                            ),
                        })

                    asset_events.append(AssetMaterialization(
                        asset_key=asset_key,
                        metadata=metadata,
                    ))

            return SensorResult(asset_events=asset_events)

        return dms_observation_sensor

    def _list_zero_etl_integrations(self) -> List[Dict[str, Any]]:
        """List Zero ETL integrations (RDS/Aurora to Redshift, DynamoDB to OpenSearch)."""
        integrations = []

        # Aurora/RDS to Redshift Zero-ETL integrations
        try:
            session_config = {"region_name": self.aws_region}
            if self.aws_access_key_id and self.aws_secret_access_key:
                session_config["aws_access_key_id"] = self.aws_access_key_id
                session_config["aws_secret_access_key"] = self.aws_secret_access_key
            if self.aws_session_token:
                session_config["aws_session_token"] = self.aws_session_token

            session = boto3.Session(**session_config)
            rds_client = session.client("rds")

            # List DB clusters with Zero-ETL enabled
            paginator = rds_client.get_paginator("describe_db_clusters")
            for page in paginator.paginate():
                for cluster in page.get("DBClusters", []):
                    cluster_id = cluster.get("DBClusterIdentifier", "")

                    # Check for Redshift data sharing (Zero-ETL indicator)
                    if cluster.get("EnabledCloudwatchLogsExports"):
                        # Get integrations for this cluster
                        try:
                            response = rds_client.describe_integrations(
                                Filters=[
                                    {"Name": "source-arn", "Values": [cluster["DBClusterArn"]]}
                                ]
                            )

                            for integration in response.get("Integrations", []):
                                integration_id = integration.get("IntegrationName", "")
                                if self._matches_filters(integration_id):
                                    integrations.append({
                                        "type": "RDS_TO_REDSHIFT",
                                        "id": integration_id,
                                        "arn": integration.get("IntegrationArn", ""),
                                        "source_arn": integration.get("SourceArn", ""),
                                        "target_arn": integration.get("TargetArn", ""),
                                        "status": integration.get("Status", "unknown"),
                                    })
                        except ClientError:
                            # Integration API might not be available in all regions
                            pass
        except ClientError as e:
            # RDS access might not be available
            pass

        return integrations

    def _get_zero_etl_assets(self) -> List:
        """Generate Zero ETL integration observable assets."""
        assets = []
        integrations = self._list_zero_etl_integrations()

        for integration in integrations:
            integration_id = integration["id"]
            asset_key = f"zero_etl_{integration_id}"

            @asset(
                key=AssetKey.from_user_string(asset_key),
                group_name=self.group_name,
                metadata={
                    "integration_id": integration_id,
                    "integration_type": integration["type"],
                    "source_arn": integration["source_arn"],
                    "target_arn": integration["target_arn"],
                },
            )
            def zero_etl_asset(context: AssetExecutionContext, integration=integration):
                """Observe Zero ETL integration status."""
                # Zero ETL integrations are observable only - they run continuously

                metadata = {
                    "integration_id": integration["id"],
                    "type": integration["type"],
                    "status": integration["status"],
                    "source": integration["source_arn"],
                    "target": integration["target_arn"],
                    "note": "Zero ETL integrations run continuously and cannot be started/stopped"
                }

                context.log.info(f"Zero ETL integration status: {integration['status']}")

                return metadata

            assets.append(zero_etl_asset)

        return assets

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='AWSDMS', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Resolve component to Dagster definitions."""
        self = _use_connection(self, context, {"aws_access_key_id": "$client_id_env_var", "aws_secret_access_key": "$secret_env_var"}, service="AWS access key")
        client = self._get_client()

        assets = []
        sensors = []

        # Import replication tasks
        if self.import_replication_tasks:
            assets.extend(self._get_replication_task_assets(client))

        # Import Zero ETL integrations
        if self.import_zero_etl_integrations:
            assets.extend(self._get_zero_etl_assets())

        # Generate observation sensor
        if self.generate_sensor and self.import_replication_tasks:
            sensors.append(self._get_observation_sensor(client))

        return Definitions(
            assets=assets,
            sensors=sensors,
        )
