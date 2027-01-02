"""DeltaTableMaintenanceComponent.

Maintenance on a Delta Lake table with delta-rs (`deltalake`, no Spark / JVM): `delete` rows
(by SQL predicate, or every row), `vacuum` (remove files no longer referenced, older than the
retention window; optional dry run) and `optimize` (compact small files, optionally Z-ordering
by columns). The operations run in the order listed in `operations`.

An action, not a data product: modeled the way this library models other side-effect steps
(`fsspec_delete_asset`, `s3_delete_objects_asset`) -- its own asset (`asset_name`) that returns
a MaterializeResult carrying the outcome as metadata, never a value through the IO manager.
Set `table_asset_key` to the Delta table's own asset (e.g. a `dataframe_to_delta_table` sink):
it becomes an upstream of this asset (so maintenance runs after the writes) and each run also
logs an AssetObservation on the table's key, so the maintenance history shows up on the table
itself without a second definition of that asset.
"""
import os
from typing import Any, Dict, List, Literal, Optional, Union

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


_OPERATIONS = ("delete", "vacuum", "optimize")


def _resolve_env_vars(d: Optional[Dict[str, str]]) -> Dict[str, str]:
    """${ENV_VAR} values in storage_options -> the env var's value (same convention as
    dataframe_to_delta_table)."""
    if not d:
        return {}
    out = {}
    for k, v in d.items():
        if isinstance(v, str) and v.startswith("${") and v.endswith("}"):
            out[k] = os.environ.get(v[2:-1], "")
        else:
            out[k] = v
    return out


def _metric(value: Any):
    """A delta-rs metrics value -> a Dagster MetadataValue."""
    if isinstance(value, bool):
        return dg.MetadataValue.bool(value)
    if isinstance(value, int):
        return dg.MetadataValue.int(value)
    if isinstance(value, float):
        return dg.MetadataValue.float(value)
    if isinstance(value, (dict, list)):
        return dg.MetadataValue.json(value)
    return dg.MetadataValue.text(str(value))


class DeltaTableMaintenanceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Delete rows from, vacuum, and/or optimize a Delta Lake table (delta-rs).

    Example -- nightly purge of old rows, then compaction and cleanup:

        ```yaml
        type: dagster_community_components.DeltaTableMaintenanceComponent
        attributes:
          asset_name: events_delta_maintenance
          table_uri: s3://my-bucket/lakehouse/events
          table_asset_key: events_delta_loaded
          storage_options:
            AWS_REGION: us-east-1
          operations: [delete, optimize, vacuum]
          delete_predicate: "event_date < '2024-01-01'"
          optimize_z_order_columns: [customer_id]
          vacuum_retention_hours: 168
        ```
    """

    asset_name: str = Field(description="Dagster asset key of this maintenance step (slash-delimited), e.g. 'events_delta_maintenance'.")
    table_uri: str = Field(description="Delta table location (s3://, az://, abfss://, gs://, or a local path).")
    storage_options: Optional[Dict[str, str]] = Field(
        default=None,
        description="Cloud credentials + config passed to delta-rs, e.g. {AWS_REGION: us-east-1}. ${ENV_VAR} values are read from the environment at run time.",
    )
    operations: Union[List[Literal["delete", "vacuum", "optimize"]], Literal["delete", "vacuum", "optimize"]] = Field(
        description=(
            "Maintenance to run, in this order: 'delete' (rows matching delete_predicate, or every row "
            "with delete_all_rows), 'vacuum' (remove unreferenced files older than the retention "
            "window), 'optimize' (compact small files; Z-order with optimize_z_order_columns). A single "
            "name or a list, e.g. [delete, optimize, vacuum]."
        ),
    )
    table_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "The Delta table's own asset key (e.g. the dataframe_to_delta_table sink that writes it). "
            "Added as an upstream of this asset, and every run logs an AssetObservation on it with the "
            "maintenance outcome, so the history shows on the table's own page."
        ),
    )

    delete_predicate: Optional[str] = Field(
        default=None,
        description="operations includes 'delete': SQL predicate selecting the rows to delete, e.g. \"event_date < '2024-01-01'\" or \"status = 'void'\". Set this OR delete_all_rows.",
    )
    delete_all_rows: bool = Field(
        default=False,
        description="operations includes 'delete' with no delete_predicate: must be true to delete EVERY row (a guard against an accidentally empty predicate). The table and its schema stay; only rows go.",
    )

    vacuum_retention_hours: Optional[int] = Field(
        default=None,
        description="operations includes 'vacuum': remove unreferenced files older than this many hours. Unset: the table's delta.deletedFileRetentionDuration (7 days by default).",
    )
    vacuum_dry_run: bool = Field(
        default=False,
        description="operations includes 'vacuum': only list the files vacuum would remove (as metadata), delete nothing. Default false: files are removed (delta-rs's own default is a dry run; this step exists to clean up).",
    )
    vacuum_enforce_retention_duration: bool = Field(
        default=True,
        description="operations includes 'vacuum': refuse a vacuum_retention_hours shorter than the table's configured retention (delta-rs's safety check). Set false to vacuum below it -- readers time-travelling to older versions can then fail.",
    )

    optimize_z_order_columns: Optional[List[str]] = Field(
        default=None,
        description="operations includes 'optimize': Z-order the data by these columns (co-locates related values for data skipping). Unset: plain bin-packing compaction.",
    )
    optimize_target_size: Optional[int] = Field(
        default=None,
        description="operations includes 'optimize': target file size in bytes. Unset: the table's delta.targetFileSize, else delta-rs's default (100 MB).",
    )

    fail_if_table_missing: bool = Field(
        default=True,
        description="Fail when table_uri holds no Delta table. false: succeed without doing anything, with metadata table_missing=true.",
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Other upstream Dagster asset keys this maintenance must run after (lineage-only).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Default: ['deltalake'].")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient storage errors or a concurrent-commit conflict.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(default="fixed", description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (slots configured at the deployment level), e.g. to keep maintenance from overlapping with writers.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        out = coerce_field_shapes(data, lists=("deps", "owners", "kinds", "optimize_z_order_columns"), tags=("asset_tags",))
        if isinstance(out, dict) and isinstance(out.get("operations"), str) and "," in out["operations"]:
            out["operations"] = [p.strip() for p in out["operations"].split(",") if p.strip()]
        return out

    @model_validator(mode="after")
    def _validate(self):
        ops = self.operation_list()
        if not ops:
            raise ValueError("DeltaTableMaintenanceComponent: operations must name at least one of delete, vacuum, optimize.")
        if len(set(ops)) != len(ops):
            raise ValueError(f"DeltaTableMaintenanceComponent: operations lists an operation twice: {ops}.")
        if "delete" in ops:
            if self.delete_predicate and self.delete_all_rows:
                raise ValueError("DeltaTableMaintenanceComponent: set delete_predicate OR delete_all_rows, not both.")
            if not (self.delete_predicate and self.delete_predicate.strip()) and not self.delete_all_rows:
                raise ValueError(
                    "DeltaTableMaintenanceComponent: operations includes 'delete' -- set delete_predicate "
                    "(which rows), or delete_all_rows: true to delete every row."
                )
        else:
            if self.delete_predicate or self.delete_all_rows:
                raise ValueError("DeltaTableMaintenanceComponent: delete_predicate / delete_all_rows need 'delete' in operations.")
        if self.vacuum_retention_hours is not None and self.vacuum_retention_hours < 0:
            raise ValueError("DeltaTableMaintenanceComponent: vacuum_retention_hours must be >= 0.")
        if self.optimize_target_size is not None and self.optimize_target_size <= 0:
            raise ValueError("DeltaTableMaintenanceComponent: optimize_target_size must be > 0.")
        return self

    def operation_list(self) -> List[str]:
        return [self.operations] if isinstance(self.operations, str) else list(self.operations)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Delta Table Maintenance", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        ops = self.operation_list()
        table_key = dg.AssetKey.from_user_string(component.table_asset_key) if component.table_asset_key else None
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        if table_key is not None and table_key not in deps_keys:
            deps_keys.insert(0, table_key)

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _retry_policy = dg.RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=None if _backoff_name == "fixed" else dg.Backoff[_backoff_name.upper()],
            )

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"Delta maintenance ({', '.join(ops)}) on {component.table_uri}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else {"deltalake"},
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _delta_maintenance(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            from deltalake import DeltaTable
            from deltalake.exceptions import TableNotFoundError

            storage_opts = _resolve_env_vars(component.storage_options) or None
            metadata: Dict[str, Any] = {
                "table_uri": dg.MetadataValue.text(component.table_uri),
                "operations": dg.MetadataValue.json(ops),
            }
            try:
                dt = DeltaTable(component.table_uri, storage_options=storage_opts)
            except TableNotFoundError:
                if component.fail_if_table_missing:
                    raise dg.Failure(
                        description=f"Delta maintenance: no Delta table at {component.table_uri!r} (set fail_if_table_missing: false to skip instead)."
                    ) from None
                context.log.info(f"Delta maintenance: no Delta table at {component.table_uri} -- nothing to do.")
                metadata["table_missing"] = dg.MetadataValue.bool(True)
                return dg.MaterializeResult(metadata=metadata)

            metadata["delta_version_before"] = dg.MetadataValue.int(dt.version())
            for op in ops:
                if op == "delete":
                    predicate = component.delete_predicate.strip() if component.delete_predicate else None
                    result = dt.delete(predicate) if predicate else dt.delete()
                    result = result or {}
                    deleted = result.get("num_deleted_rows")
                    metadata["delete_predicate"] = dg.MetadataValue.text(predicate or "<all rows>")
                    if deleted is not None:
                        metadata["deleted_rows"] = dg.MetadataValue.int(int(deleted))
                    for k, v in result.items():
                        if k != "num_deleted_rows" and isinstance(v, (int, float)) and not isinstance(v, bool):
                            metadata[f"delete_{k}"] = _metric(v)
                    context.log.info(f"Delta maintenance: delete ({predicate or 'all rows'}) removed {deleted} row(s).")
                elif op == "vacuum":
                    files = dt.vacuum(
                        retention_hours=component.vacuum_retention_hours,
                        dry_run=component.vacuum_dry_run,
                        enforce_retention_duration=component.vacuum_enforce_retention_duration,
                    )
                    files = list(files or [])
                    count_key = "vacuum_would_remove_files" if component.vacuum_dry_run else "vacuum_removed_files"
                    metadata[count_key] = dg.MetadataValue.int(len(files))
                    metadata["vacuum_files"] = dg.MetadataValue.json(files[:500])
                    metadata["vacuum_dry_run"] = dg.MetadataValue.bool(component.vacuum_dry_run)
                    if component.vacuum_retention_hours is not None:
                        metadata["vacuum_retention_hours"] = dg.MetadataValue.int(component.vacuum_retention_hours)
                    context.log.info(
                        f"Delta maintenance: vacuum {'would remove' if component.vacuum_dry_run else 'removed'} {len(files)} file(s)."
                    )
                elif op == "optimize":
                    kw: Dict[str, Any] = {}
                    if component.optimize_target_size is not None:
                        kw["target_size"] = component.optimize_target_size
                    if component.optimize_z_order_columns:
                        result = dt.optimize.z_order(list(component.optimize_z_order_columns), **kw)
                        metadata["optimize_z_order_columns"] = dg.MetadataValue.json(list(component.optimize_z_order_columns))
                    else:
                        result = dt.optimize.compact(**kw)
                    result = result or {}
                    for k in ("numFilesAdded", "numFilesRemoved", "partitionsOptimized", "numBatches", "totalConsideredFiles", "totalFilesSkipped"):
                        if k in result:
                            metadata[f"optimize_{k}"] = _metric(result[k])
                    context.log.info(
                        f"Delta maintenance: optimize ({'z-order ' + str(component.optimize_z_order_columns) if component.optimize_z_order_columns else 'compact'}) "
                        f"added {result.get('numFilesAdded')} / removed {result.get('numFilesRemoved')} file(s)."
                    )
                # Re-read so the next operation sees the version this one committed.
                dt = DeltaTable(component.table_uri, storage_options=storage_opts)

            metadata["delta_version_after"] = dg.MetadataValue.int(dt.version())
            if table_key is not None:
                context.log_event(
                    dg.AssetObservation(
                        asset_key=table_key,
                        metadata={**metadata, "maintenance_asset": dg.MetadataValue.text(component.asset_name)},
                    )
                )
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_delta_maintenance])
