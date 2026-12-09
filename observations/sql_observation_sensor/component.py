"""SQL Observation Sensor Component.

Polls a SQL table on a schedule and emits an AssetObservation tagged with a
DataVersion. Downstream AutomationCondition.newly_updated() / .eager() fires
when the DataVersion changes — i.e. when the table has new activity.

Two operating modes:

- resource_key set (declarative / demo-mode / shared client): sensor calls
  `context.resources.<resource_key>.observe(table_name)`. The resource returns
  a dict of the form `{"data_version": "...", **metadata}`. This is the
  preferred contract — no SQLAlchemy connection managed by the sensor.

- resource_key unset (real database): sensor connects via SQLAlchemy using
  `connection_string_env_var`, runs `SELECT COUNT(*)` and optional
  `SELECT MAX({watermark_column})`, and derives a DataVersion from the
  latest watermark value (falling back to row_count when no watermark_column
  is set).

`partition_column` (native SQLAlchemy mode only -- see its own Field
description) switches to a THIRD behavior: one materialization/observation
PER newly-seen distinct value of that column, each carrying `partition=`, with
a cursor so an already-reported value is never re-emitted. Without it, this
sensor emits one unpartitioned event with the SAME content every single tick
(no cursor at all) -- harmless for `newly_updated()`-style conditions that key
off the data_version tag changing, but a real, previously-reported bug for
`AutomationCondition.eager()`: eager() does not read the data_version tag, so
an unpartitioned, un-cursored re-emit on every tick reads as "new activity"
forever and re-triggers downstream runs that have nothing new to process.
`partition_column` is the fix -- it only ever emits a NEW partition value once.
"""
import json
import os
from typing import Any, List, Optional, Union

import dagster as dg
from dagster import (
    AssetKey,
    AssetMaterialization,
    AssetObservation,
    DynamicPartitionsDefinition,
    SensorEvaluationContext,
    SensorResult,
    sensor,
)
from dagster._core.definitions.data_version import DATA_VERSION_TAG
from pydantic import Field, model_validator

# Cursor's "seen" list is capped to this many most-recent values so a long-running sensor's
# cursor string can't grow unbounded. Generous enough for years of daily business-date values
# (3650 ~= 10 years) while staying a small JSON blob.
_MAX_CURSOR_SEEN_VALUES = 3650


class SqlObservationSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    sensor_name: str = Field(description="Unique sensor name")
    asset_key: str = Field(description="Asset key of the ExternalSqlAsset to observe")
    table_name: str = Field(description="Table name to observe")
    connection_string_env_var: str = Field(
        description="Env var with SQLAlchemy connection string (ignored when resource_key is set)",
        default="",
        json_schema_extra={"ui:widget": "env_var"},
    )
    watermark_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column for latest value metric (e.g. updated_at). Used to derive the DataVersion in the native path. Ignored when partition_column is set.",
    )
    partition_column: Optional[str] = Field(
        default=None,
        description=(
            "Native-SQLAlchemy-mode only (raises if combined with resource_key) -- a column whose "
            "DISTINCT values identify a logical partition (e.g. a business-date column on an EOD "
            "batch log). When set, each tick runs `SELECT DISTINCT {partition_column} FROM "
            "{table_name}`, compares the result against a cursor of every value already reported "
            "(not assumed monotonic -- a value arriving out of order, e.g. a late-landing business "
            "date, is still caught and reported exactly once), and emits one materialization/"
            "observation PER genuinely new value, oldest-first within a tick, each tagged "
            "`partition=<value>`. Requires dynamic_partition_name. This is the fix for "
            "AutomationCondition.eager() re-triggering forever on every tick (see module docstring) "
            "-- without it, this sensor has no cursor at all and re-emits the same unpartitioned "
            "event every tick."
        ),
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_column is set. Name of the DynamicPartitionsDefinition each "
            "newly-seen partition_column value is registered under (via a real "
            "AddDynamicPartitionsRequest on the same tick the value is first reported) -- the "
            "partition keys genuinely come from this table's own data, discovered as they appear, "
            "not a fixed list known in advance."
        ),
    )
    check_interval_seconds: int = Field(default=300, description="Seconds between health checks")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Dagster resource key exposing `.observe(table_name) -> dict` that returns "
            "`{'data_version': str, **metadata}`. When set, the sensor uses this "
            "instead of managing a SQLAlchemy engine — enables demo-mode and shared "
            "connection pooling. Cannot be combined with partition_column (that mode "
            "needs direct SQL access to find new distinct values)."
        ),
    )

    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), emit AssetMaterialization on the target "
            "asset key. External assets show healthy/green in the Dagster UI "
            "and downstream AutomationCondition.eager() fires naturally on "
            "parent updates. When False, emit AssetObservation — free of "
            "Dagster+ credit charges, but the target asset renders as "
            "observed-external (dashed border, gray) and downstream "
            "conditions that gate on ~any_deps_missing() (including "
            "eager()) will not fire. Both event types carry the same "
            "dagster/data_version tag."
        ),
    )

    declare_asset: bool = Field(
        default=False,
        description=(
            "When True, this component ALSO declares the external AssetSpec for asset_key (so a "
            "separate external_* component isn't needed just to declare it) -- mirrors "
            "external_clickhouse_table's own create_observation_sensor flag, inverted: there, "
            "declaring the asset is the default and observing is opt-in; here, observing is this "
            "component's whole purpose and declaring the asset is the opt-in. When False (default, "
            "unchanged from before this field existed), asset_key must be declared by a separate "
            "component elsewhere. Only asset_description/asset_group_name/asset_owners/asset_kinds "
            "below are used when this is True. When partition_column is ALSO set, the declared "
            "asset's partitions_def is a DynamicPartitionsDefinition(name=dynamic_partition_name) "
            "so a materialization/observation tagged with a freshly-discovered partition key is "
            "valid against a real partition set, not an unpartitioned asset."
        ),
    )
    asset_description: Optional[str] = Field(default=None, description="Asset description. Only used when declare_asset=True.")
    asset_group_name: Optional[str] = Field(default=None, description="Dagster asset group name. Only used when declare_asset=True.")
    asset_owners: Optional[List[str]] = Field(default=None, description="Asset owners — team names ('team:analytics') or email addresses. Only used when declare_asset=True.")
    asset_kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (e.g. ['sql']). Only used when declare_asset=True.")

    @model_validator(mode="after")
    def _validate_partition_column(self):
        if self.partition_column and self.resource_key:
            raise ValueError(
                "SqlObservationSensorComponent: partition_column cannot be combined with "
                "resource_key -- the per-new-value partitioned mode needs direct SQL access "
                "to find new distinct values, which the resource-backed .observe() contract "
                "doesn't expose."
            )
        if self.partition_column and not self.dynamic_partition_name:
            raise ValueError(
                "SqlObservationSensorComponent: partition_column requires dynamic_partition_name "
                "(the DynamicPartitionsDefinition new values are registered under)."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sql Observation Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()
        asset_key = dg.AssetKey.from_user_string(self.asset_key)

        assets: list = []
        if self.declare_asset:
            partitions_def = (
                DynamicPartitionsDefinition(name=self.dynamic_partition_name)
                if self.partition_column else None
            )
            assets.append(dg.AssetSpec(
                key=asset_key,
                description=self.asset_description or f"SQL table {self.table_name}",
                group_name=self.asset_group_name,
                owners=self.asset_owners or [],
                kinds=set(self.asset_kinds) if self.asset_kinds else {"sql"},
                partitions_def=partitions_def,
            ))

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.check_interval_seconds,
            required_resource_keys=required_resource_keys,
            asset_selection=dg.AssetSelection.keys(asset_key),
        )
        def _sql_obs(context: SensorEvaluationContext, **_resources):
            _event_cls = AssetMaterialization if _self.emit_materialization else AssetObservation
            # ── Resource-backed path (preferred) ────────────────────────────
            if resource_key:
                client = getattr(context.resources, resource_key, None)
                if client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    observed: dict[str, Any] = dict(client.observe(_self.table_name))
                except Exception as e:
                    context.log.error(f"resource '{resource_key}'.observe failed: {e}")
                    return SensorResult(skip_reason=f"resource observe failed: {e}")
                data_version = str(observed.pop("data_version", ""))
                return SensorResult(asset_events=[_event_cls(
                    asset_key=asset_key,
                    metadata=observed,
                    tags={DATA_VERSION_TAG: data_version} if data_version else None,
                )])

            # ── Native SQLAlchemy path ──────────────────────────────────────
            try:
                import sqlalchemy as sa
            except ImportError:
                return SensorResult(skip_reason="sqlalchemy not installed")

            try:
                conn_str = os.environ.get(_self.connection_string_env_var, "")
                if not conn_str:
                    return SensorResult(skip_reason=f"env var '{_self.connection_string_env_var}' not set")
                engine = sa.create_engine(conn_str)
            except Exception as e:
                return SensorResult(skip_reason=f"Connect failed: {e}")

            # ── partition_column mode: one event per newly-seen distinct value ──
            if _self.partition_column:
                try:
                    with engine.connect() as conn:
                        rows = conn.execute(
                            sa.text(f"SELECT DISTINCT {_self.partition_column} FROM {_self.table_name}")
                        ).fetchall()
                except Exception as e:
                    return SensorResult(skip_reason=f"Query failed: {e}")

                all_values = sorted(str(r[0]) for r in rows if r[0] is not None)
                seen = set(json.loads(context.cursor)["seen"]) if context.cursor else set()
                new_values = [v for v in all_values if v not in seen]  # oldest-first (sorted ascending)

                if not new_values:
                    return SensorResult(skip_reason="no new partition_column values")

                events = [
                    _event_cls(
                        asset_key=asset_key,
                        partition=value,
                        metadata={
                            "table_name": _self.table_name,
                            "partition_column": _self.partition_column,
                            "partition_value": value,
                        },
                        tags={DATA_VERSION_TAG: value},
                    )
                    for value in new_values
                ]
                new_cursor_seen = sorted(seen | set(new_values))[-_MAX_CURSOR_SEEN_VALUES:]
                return SensorResult(
                    asset_events=events,
                    dynamic_partitions_requests=[
                        DynamicPartitionsDefinition(name=_self.dynamic_partition_name).build_add_request(new_values)
                    ],
                    cursor=json.dumps({"seen": new_cursor_seen}),
                )

            try:
                with engine.connect() as conn:
                    row_count = conn.execute(
                        sa.text(f"SELECT COUNT(*) FROM {_self.table_name}")
                    ).scalar()
                    latest_watermark = None
                    if _self.watermark_column:
                        latest_watermark = conn.execute(
                            sa.text(f"SELECT MAX({_self.watermark_column}) FROM {_self.table_name}")
                        ).scalar()
            except Exception as e:
                return SensorResult(skip_reason=f"Query failed: {e}")

            metadata: dict[str, Any] = {
                "row_count": row_count,
                "table_name": _self.table_name,
            }
            if latest_watermark is not None:
                metadata["latest_watermark"] = str(latest_watermark)

            # Prefer watermark for data_version; fall back to row_count.
            if latest_watermark is not None:
                data_version = str(latest_watermark)
            else:
                data_version = str(row_count if row_count is not None else 0)

            return SensorResult(asset_events=[_event_cls(
                asset_key=asset_key,
                metadata=metadata,
                tags={DATA_VERSION_TAG: data_version},
            )])

        return dg.Definitions(assets=assets, sensors=[_sql_obs])
