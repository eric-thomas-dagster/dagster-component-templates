"""AWS Kinesis Component.

Import AWS Kinesis Firehose delivery streams and Data Analytics applications
as Dagster assets for orchestrating real-time data delivery and analytics.
"""

from dagster import AssetKey  # auto-added for hierarchical keys

import re
from dataclasses import dataclass
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta

import boto3
from botocore.exceptions import ClientError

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


class AWSKinesisComponent(Component, Model, Resolvable):
    """Component for importing AWS Kinesis entities as Dagster assets.

    Supports importing:
    - Firehose Delivery Streams (trigger data delivery)
    - Data Analytics Applications (start analytics processing)

    Example:
        ```yaml
        type: dagster_community_components.AWSKinesisComponent
        attributes:
          aws_region: us-east-1
          aws_access_key_id: "{{ env('AWS_ACCESS_KEY_ID') }}"
          aws_secret_access_key: "{{ env('AWS_SECRET_ACCESS_KEY') }}"
          import_firehose_streams: true
          import_analytics_applications: true
        ```
    """

    aws_region: str = Field(
        description="AWS region"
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

    import_firehose_streams: bool = Field(
        default=True,
        description="Import Firehose delivery streams as materializable assets"
    )

    import_analytics_applications: bool = Field(
        default=True,
        description="Import Data Analytics applications as materializable assets"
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

    poll_interval_seconds: int = Field(
        default=60,
        description="Sensor poll interval in seconds"
    )

    generate_sensor: bool = Field(
        default=True,
        description="Generate observation sensor for delivery streams and applications"
    )

    group_name: str = Field(
        default="aws_kinesis",
        description="Asset group name for all imported assets"
    )

    description: Optional[str] = Field(
        default=None,
        description="Description for the AWS Kinesis component"
    )

    asset_overrides: Optional[Dict[str, AssetOverride]] = Field(
        default=None,
        description=(
            "Per-asset overrides keyed by the emitted asset's name (e.g. "
            "`firehose_stream_orders`, `analytics_app_metrics`). Today supports "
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

    def _matches_filters(self, name: str, tags: Optional[Dict[str, str]] = None) -> bool:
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
            if not all(key in tags for key in required_keys):
                return False

        return True

    def _list_firehose_streams(self, session: boto3.Session) -> List[str]:
        """List all Firehose delivery streams."""
        firehose = session.client("firehose")
        streams = []

        try:
            start = {}
            while True:  # boto3 has no paginator for this call
                page = firehose.list_delivery_streams(Limit=100, **start)
                names = list(page["DeliveryStreamNames"])
                streams.extend(n for n in names if self._matches_filters(n))
                if not page.get("HasMoreDeliveryStreams") or not names:
                    break
                start = {"ExclusiveStartDeliveryStreamName": names[-1]}
        except ClientError as e:
            raise Exception(f"Failed to list Firehose delivery streams: {e}")

        return streams

    def _list_analytics_applications(self, session: boto3.Session) -> List[Dict[str, Any]]:
        """List all Kinesis Data Analytics applications."""
        analytics = session.client("kinesisanalyticsv2")
        applications = []

        try:
            paginator = analytics.get_paginator("list_applications")
            for page in paginator.paginate():
                for app in page["ApplicationSummaries"]:
                    app_name = app["ApplicationName"]
                    if self._matches_filters(app_name):
                        applications.append({
                            "name": app_name,
                            "arn": app["ApplicationARN"],
                            "runtime": app.get("RuntimeEnvironment", "UNKNOWN")
                        })
        except ClientError as e:
            raise Exception(f"Failed to list Kinesis Analytics applications: {e}")

        return applications

    def _get_firehose_assets(self, session: boto3.Session) -> List:
        """Generate Firehose delivery stream assets."""
        assets = []
        streams = self._list_firehose_streams(session)

        for stream_name in streams:
            asset_key = f"firehose_stream_{stream_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)

            @asset(
                key=AssetKey.from_user_string(asset_key),
                deps=override_deps,
                group_name=self.group_name,
                metadata={
                    "stream_name": stream_name,
                    "aws_region": self.aws_region,
                },
            )
            def firehose_asset(context: AssetExecutionContext, stream_name=stream_name):
                """Start Firehose delivery stream data delivery."""
                session = self._get_boto3_session()
                firehose = session.client("firehose")

                # Get stream description
                try:
                    response = firehose.describe_delivery_stream(
                        DeliveryStreamName=stream_name
                    )
                    stream_desc = response["DeliveryStreamDescription"]

                    status = stream_desc["DeliveryStreamStatus"]
                    context.log.info(f"Delivery stream status: {status}")

                    # Get destinations
                    destinations = []
                    if "Destinations" in stream_desc:
                        for dest in stream_desc["Destinations"]:
                            dest_id = dest.get("DestinationId", "unknown")
                            # Determine destination type
                            if "S3DestinationDescription" in dest:
                                dest_type = "S3"
                                bucket = dest["S3DestinationDescription"]["BucketARN"]
                                destinations.append(f"{dest_type}:{bucket}")
                            elif "RedshiftDestinationDescription" in dest:
                                dest_type = "Redshift"
                                destinations.append(dest_type)
                            elif "ElasticsearchDestinationDescription" in dest:
                                dest_type = "Elasticsearch"
                                destinations.append(dest_type)
                            elif "SplunkDestinationDescription" in dest:
                                dest_type = "Splunk"
                                destinations.append(dest_type)
                            elif "HttpEndpointDestinationDescription" in dest:
                                dest_type = "HTTP Endpoint"
                                destinations.append(dest_type)

                    metadata = {
                        "stream_name": stream_name,
                        "status": status,
                        "destinations": ", ".join(destinations) if destinations else "None",
                        "create_timestamp": str(stream_desc.get("CreateTimestamp", "")),
                        "version_id": stream_desc.get("VersionId", "unknown"),
                    }

                    context.log.info(f"Firehose stream active with destinations: {destinations}")

                    return metadata

                except ClientError as e:
                    context.log.error(f"Failed to describe Firehose stream: {e}")
                    raise

            assets.append(firehose_asset)

        return assets

    def _get_analytics_assets(self, session: boto3.Session) -> List:
        """Generate Kinesis Data Analytics application assets."""
        assets = []
        applications = self._list_analytics_applications(session)

        for app in applications:
            app_name = app["name"]
            asset_key = f"analytics_app_{app_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)

            @asset(
                key=AssetKey.from_user_string(asset_key),
                deps=override_deps,
                group_name=self.group_name,
                metadata={
                    "application_name": app_name,
                    "runtime": app["runtime"],
                    "aws_region": self.aws_region,
                },
            )
            def analytics_asset(context: AssetExecutionContext, app_name=app_name):
                """Start Kinesis Data Analytics application."""
                session = self._get_boto3_session()
                analytics = session.client("kinesisanalyticsv2")

                try:
                    # Get application details
                    response = analytics.describe_application(
                        ApplicationName=app_name
                    )
                    app_detail = response["ApplicationDetail"]

                    status = app_detail["ApplicationStatus"]
                    context.log.info(f"Application status: {status}")

                    # Start application if not running
                    if status in ["READY", "STOPPING", "STOPPED"]:
                        context.log.info(f"Starting application {app_name}...")

                        # For SQL applications, we need an input starting position
                        run_config = {}
                        if app_detail.get("RuntimeEnvironment") == "SQL-1_0":
                            run_config["SqlRunConfigurations"] = [{
                                "InputId": inp["InputId"],
                                "InputStartingPositionConfiguration": {
                                    "InputStartingPosition": "NOW"
                                }
                            } for inp in app_detail.get("InputDescriptions", [])]

                        analytics.start_application(
                            ApplicationName=app_name,
                            RunConfiguration=run_config
                        )

                        context.log.info(f"Application {app_name} start initiated")
                        status = "STARTING"
                    else:
                        context.log.info(f"Application {app_name} already in {status} state")

                    metadata = {
                        "application_name": app_name,
                        "status": status,
                        "runtime_environment": app_detail.get("RuntimeEnvironment", "UNKNOWN"),
                        "version_id": app_detail.get("ApplicationVersionId", 0),
                        "create_timestamp": str(app_detail.get("CreateTimestamp", "")),
                    }

                    return metadata

                except ClientError as e:
                    context.log.error(f"Failed to start analytics application: {e}")
                    raise

            assets.append(analytics_asset)

        return assets

    def _get_observation_sensor(self, session: boto3.Session):
        """Generate sensor to observe Kinesis resources."""

        @sensor(
            name=f"{self.group_name}_observation_sensor",
            minimum_interval_seconds=self.poll_interval_seconds,
        )
        def kinesis_observation_sensor(context: SensorEvaluationContext):
            """Sensor to observe AWS Kinesis delivery streams and analytics applications.

            NOTE: Sensor evaluations must return SensorResult /
            RunRequest / SkipReason. Direct `yield AssetMaterialization`
            is silently dropped by Dagster.
            """
            # Get cursor (last check time)
            cursor = context.cursor
            if cursor:
                last_check = datetime.fromisoformat(cursor)
            else:
                last_check = datetime.utcnow() - timedelta(hours=1)

            now = datetime.utcnow()

            asset_events: List[AssetMaterialization] = []
            # Observe Firehose streams
            if self.import_firehose_streams:
                firehose = session.client("firehose")
                streams = self._list_firehose_streams(session)

                for stream_name in streams:
                    try:
                        response = firehose.describe_delivery_stream(
                            DeliveryStreamName=stream_name
                        )
                        stream_desc = response["DeliveryStreamDescription"]

                        status = stream_desc["DeliveryStreamStatus"]

                        if status == "ACTIVE":
                            asset_key = f"firehose_stream_{stream_name}"

                            asset_events.append(AssetMaterialization(
                                asset_key=asset_key,
                                metadata={
                                    "stream_name": MetadataValue.text(stream_name),
                                    "status": MetadataValue.text(status),
                                    "observed_at": MetadataValue.text(now.isoformat()),
                                },
                            ))
                    except ClientError as e:
                        context.log.warning(f"Failed to describe stream {stream_name}: {e}")

            # Observe Analytics applications
            if self.import_analytics_applications:
                analytics = session.client("kinesisanalyticsv2")
                applications = self._list_analytics_applications(session)

                for app in applications:
                    app_name = app["name"]
                    try:
                        response = analytics.describe_application(
                            ApplicationName=app_name
                        )
                        app_detail = response["ApplicationDetail"]

                        status = app_detail["ApplicationStatus"]

                        if status == "RUNNING":
                            asset_key = f"analytics_app_{app_name}"

                            asset_events.append(AssetMaterialization(
                                asset_key=asset_key,
                                metadata={
                                    "application_name": MetadataValue.text(app_name),
                                    "status": MetadataValue.text(status),
                                    "runtime": MetadataValue.text(app_detail.get("RuntimeEnvironment", "UNKNOWN")),
                                    "observed_at": MetadataValue.text(now.isoformat()),
                                },
                            ))
                    except ClientError as e:
                        context.log.warning(f"Failed to describe application {app_name}: {e}")

            return SensorResult(
                asset_events=asset_events,
                cursor=now.isoformat(),
            )

        return kinesis_observation_sensor

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='AWS Kinesis', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions from this component."""
        self = _use_connection(self, context, {"aws_access_key_id": "$client_id_env_var", "aws_secret_access_key": "$secret_env_var"}, service="AWS access key")
        session = self._get_boto3_session()

        assets = []
        sensors = []

        # Import Firehose delivery streams
        if self.import_firehose_streams:
            assets.extend(self._get_firehose_assets(session))

        # Import Data Analytics applications
        if self.import_analytics_applications:
            assets.extend(self._get_analytics_assets(session))

        # Generate observation sensor
        if self.generate_sensor and (self.import_firehose_streams or self.import_analytics_applications):
            sensors.append(self._get_observation_sensor(session))

        return Definitions(
            assets=assets,
            sensors=sensors,
        )
