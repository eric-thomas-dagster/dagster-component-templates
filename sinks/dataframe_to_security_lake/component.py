"""DataframeToSecurityLakeComponent.

Writes an OCSF DataFrame to AWS Security Lake — Parquet with snappy compression,
canonical Hive partitioning (`region={r}/accountId={a}/eventDay={YYYYMMDD}`),
optional Glue catalog registration.

Security Lake is OCSF-native: any row that conforms to OCSF v1.x lands cleanly
in a custom source. Use `ocsf_normalizer` upstream to map source events to
OCSF; this component writes the result.
"""

import os
import datetime as dt
from typing import Any, Optional

import dagster as dg
import pandas as pd
from pydantic import Field



# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization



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


class DataframeToSecurityLakeComponent(dg.Component, dg.Model, dg.Resolvable):
    """Write an OCSF DataFrame to AWS Security Lake as partitioned Parquet."""

    asset_name: str = Field(description="Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="OCSF DataFrame to write")

    bucket: str = Field(description="Security Lake S3 bucket (e.g. 'aws-security-data-lake-us-east-1-<id>')")
    source_location: str = Field(
        description="Custom-source location/name (e.g. 'ext-dagster-plus-audit'). Becomes the top-level S3 prefix.",
    )
    region_name: str = Field(default="us-east-1", description="AWS region (also used in partition key)")
    account_id: Optional[str] = Field(default=None, description="AWS account ID — falls back to AWS_ACCOUNT_ID env if unset")
    event_day_field: str = Field(default="time", description="Field used to derive eventDay partition (epoch ms expected)")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered S3ResourceComponent (resources/aws_s3_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "aws_profile/region_name session (S3 uploads only; the optional Glue check still uses aws_profile) -- lets one credential serve this sink and other components "
            "without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )
    aws_profile: Optional[str] = Field(default=None)

    # Optional Glue catalog registration
    register_with_glue: bool = Field(default=False)
    glue_database: Optional[str] = Field(default=None)
    glue_table: Optional[str] = Field(default=None)

    description: Optional[str] = Field(default=None)
    group_name: str = Field(default="security_lake")
    owners: Optional[list[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[list[str]] = Field(default=None)
    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
    retry_policy_backoff: str = Field(default="exponential")

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description="Include a markdown preview of the shipped rows in the materialization metadata.",
    )
    preview_rows: int = Field(
        default=25,
        description="Max rows to include in the preview when include_preview_metadata is True.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe To Security Lake', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        partitions_def = None
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        _self = self
        retry = None
        if self.retry_policy_max_retries:
            retry = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=dg.Backoff.EXPONENTIAL if self.retry_policy_backoff == "exponential" else dg.Backoff.LINEAR,
            )

        @dg.asset(
            required_resource_keys=({self.resource_key} if self.resource_key else None),
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or "Write OCSF events to AWS Security Lake",
            group_name=self.group_name,
            kinds=set(self.kinds or ["aws", "security-lake", "parquet", "ocsf"]),
            ins={"df": dg.AssetIn(key=dg.AssetKey.from_user_string(self.upstream_asset_key))},
            owners=self.owners or None,
            tags=self.asset_tags or None,
            retry_policy=retry,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: dg.AssetExecutionContext, df: Any) -> dg.MaterializeResult:
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(df, dict):
                _frames = [v for v in df.values() if isinstance(v, pd.DataFrame)]
                df = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()

            _preview_metadata = {}
            if _self.include_preview_metadata:
                _prev_df = df.sample(min(_self.preview_rows, len(df))) if len(df) > _self.preview_rows * 10 else df.head(_self.preview_rows)
                _cols = list(_prev_df.columns)
                _preview_metadata["preview"] = dg.MetadataValue.md(
                    "| " + " | ".join(_cols) + " |\n"
                    "| " + " | ".join(["---"] * len(_cols)) + " |\n" +
                    "\n".join("| " + " | ".join(str(v) for v in row) + " |" for row in _prev_df.itertuples(index=False))
                )

            import boto3, io
            try:
                import pyarrow as pa
                import pyarrow.parquet as pq
            except ImportError:
                raise ImportError("dataframe_to_security_lake needs pyarrow — `uv add pyarrow`")

            account_id = _self.account_id or os.environ.get("AWS_ACCOUNT_ID")
            if not account_id:
                raise ValueError("account_id is required (set field or AWS_ACCOUNT_ID env var)")

            sess = boto3.Session(profile_name=_self.aws_profile, region_name=_self.region_name)
            if _self.resource_key:
                # S3 uploads go through the registered S3Resource's client (credentials/endpoint
                # from that resource); the optional Glue check below still uses the aws_profile session.
                s3 = getattr(context.resources, _self.resource_key).get_client()
            else:
                s3 = sess.client("s3")

            # Bucket eventDay from the OCSF `time` field (epoch ms)
            if _self.event_day_field not in df.columns:
                raise ValueError(f"event_day_field '{_self.event_day_field}' not in DataFrame columns")
            df = df.copy()
            df["_event_day"] = pd.to_datetime(df[_self.event_day_field], unit="ms", errors="coerce").dt.strftime("%Y%m%d")

            written = []
            for day, chunk in df.groupby("_event_day"):
                if pd.isna(day) or day == "NaT":
                    continue
                chunk = chunk.drop(columns=["_event_day"])
                table = pa.Table.from_pandas(chunk, preserve_index=False)
                buf = io.BytesIO()
                pq.write_table(table, buf, compression="snappy")
                buf.seek(0)
                key = (
                    f"{_self.source_location}/region={_self.region_name}/"
                    f"accountId={account_id}/eventDay={day}/"
                    f"{dt.datetime.utcnow().strftime('%Y%m%dT%H%M%S')}.parquet"
                )
                s3.upload_fileobj(buf, _self.bucket, key)
                written.append({"key": key, "rows": int(len(chunk)), "bytes": int(buf.getbuffer().nbytes)})
                context.log.info(f"wrote s3://{_self.bucket}/{key} ({len(chunk)} rows)")

            if _self.register_with_glue and written and _self.glue_database and _self.glue_table:
                glue = sess.client("glue")
                # Best-effort table presence check; users typically pre-create the table.
                try:
                    glue.get_table(DatabaseName=_self.glue_database, Name=_self.glue_table)
                    context.log.info(f"glue table {_self.glue_database}.{_self.glue_table} exists — partitions auto-discovered by crawler")
                except glue.exceptions.EntityNotFoundException:
                    context.log.warning(
                        f"glue table {_self.glue_database}.{_self.glue_table} not found — "
                        "create it via the Security Lake console or Lake Formation"
                    )

            return dg.MaterializeResult(metadata={**_preview_metadata, 
                "files_written": dg.MetadataValue.int(len(written)),
                "rows_written": dg.MetadataValue.int(int(sum(w["rows"] for w in written))),
                "bytes_written": dg.MetadataValue.int(int(sum(w["bytes"] for w in written))),
                "bucket": dg.MetadataValue.text(_self.bucket),
                "source_location": dg.MetadataValue.text(_self.source_location),
                "files": dg.MetadataValue.json([w["key"] for w in written]),
            })

        return dg.Definitions(assets=[_asset])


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
