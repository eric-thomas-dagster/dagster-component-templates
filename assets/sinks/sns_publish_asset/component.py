"""SnsPublishAssetComponent — publish DataFrame rows as AWS SNS messages.

Each row of the upstream DataFrame becomes one SNS message, sent via SNS's
real `PublishBatch` API (up to 10 messages per call -- AWS's own documented
batch limit for both SNS and SQS). By default the entire row is
JSON-serialized as the message body. Use `message_column` to publish a
single column instead, and `attribute_columns` to map columns into SNS
message attributes (useful for subscription filter policies).

FIFO topics (ARN ending in `.fifo`) require a message group id on every
publish -- set `message_group_id_column`, or a validation error names
exactly what's missing.
"""

import json
import os
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field, model_validator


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


SNS_PUBLISH_BATCH_MAX_ENTRIES = 10  # AWS's own documented limit for SNS (and SQS) PublishBatch


# BEGIN partition date rows (inlined per component; keep copies identical, see tests/test_partition_date_rows.py)
def _in_partition_dates(context, values, date_key):
    """True for each date that falls inside the partition `date_key`: a day, hour, week or month (or a cron period).

    A date without a time zone counts as the partitions' own time zone."""
    import pandas as pd

    dates = pd.to_datetime(values, errors="coerce")
    missed = dates.isna() & values.notna()
    if missed.any() or dates.dtype == object:  # dates written in different ways in one column
        dates = pd.to_datetime(values, errors="coerce", format="mixed", utc=dates.dtype == object)
    try:
        partitions = context.assets_def.partitions_def
        for dimension in getattr(partitions, "partitions_defs", None) or ():
            if dimension.name == "date":
                partitions = dimension.partitions_def
        window = partitions.time_window_for_partition_key(str(date_key))
    except Exception:  # not a time partition: the key may still be a day, otherwise dates say nothing about it
        if pd.isna(pd.to_datetime(str(date_key), errors="coerce")):
            return dates.isna() | dates.notna()
        return dates.dt.strftime("%Y-%m-%d") == str(date_key)
    start, end = pd.Timestamp(window.start), pd.Timestamp(window.end)
    if dates.dt.tz is None:
        start, end = start.tz_localize(None), end.tz_localize(None)
    return (dates >= start) & (dates < end)
# END partition date rows


class SnsPublishAssetComponent(Component, Model, Resolvable):
    """Publish DataFrame rows to an AWS SNS topic — one message per row, via PublishBatch."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key.")

    topic_arn: str = Field(description="Full SNS topic ARN, e.g. 'arn:aws:sns:us-east-1:123456789012:my-topic' (or '...my-topic.fifo' for a FIFO topic).")

    aws_region: str = Field(default="us-east-1", description="AWS region. Should match the topic ARN's own region.")
    aws_access_key_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable containing AWS access key ID (uses the instance/task role if None).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    aws_secret_key_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable containing AWS secret access key.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    message_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "If set, publish only this column's value per row as the message body. Default: "
            "JSON-serialize the whole row (drop attribute_columns/message_group_id_column/"
            "message_deduplication_id_column from the body)."
        ),
    )
    subject: Optional[str] = Field(
        default=None,
        description="Static Subject line applied to every published message (used by email subscriptions; ignored by SMS/other protocols).",
    )
    attribute_columns: Optional[List[str]] = Field(
        default=None,
        description="Columns to attach as SNS message attributes (String-typed, string-coerced). Useful for subscription filter policies.",
    )
    message_group_id_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column holding each row's MessageGroupId. Required when topic_arn ends in '.fifo'; ignored for standard topics.",
    )
    message_deduplication_id_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column holding each row's MessageDeduplicationId. FIFO topics only; omit if the topic has content-based deduplication enabled.",
    )

    batch_size: int = Field(
        default=10,
        description="Messages per PublishBatch call. AWS caps this at 10 for both SNS and SQS; a higher value is a validation error.",
    )

    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None, description="Additional key-value tags to apply to the asset, e.g. {'domain': 'ops'}."
    )
    owners: Optional[List[str]] = Field(
        default=None, description="Asset owners — list of team names or email addresses, e.g. ['team:ops', 'user@company.com']."
    )
    kinds: Optional[List[str]] = Field(
        default=None, description="Asset kinds for the Dagster catalog, e.g. ['aws', 'sns']. Auto-inferred from component name if not set."
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None, description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits."
    )
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' fires one write "
            "covering the whole backfill range. 'multi_run' launches one run per partition "
            "(optionally capped via backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored when partition_type is not set."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.")

    partition_type: Optional[str] = Field(
        default=None, description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned."
    )
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.")
    partition_date_column: Optional[Union[str, int]] = Field(default=None, description="Column used to filter upstream rows to the current date partition (time partitions).")
    partition_static_column: Optional[Union[str, int]] = Field(default=None, description="Column used to filter upstream rows to the current static/dynamic partition key.")
    partition_static_dim: Optional[str] = Field(default=None, description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _validate_sns_config(self):
        if self.batch_size < 1 or self.batch_size > SNS_PUBLISH_BATCH_MAX_ENTRIES:
            raise ValueError(
                f"SnsPublishAssetComponent: batch_size must be between 1 and {SNS_PUBLISH_BATCH_MAX_ENTRIES} "
                f"(AWS's own PublishBatch limit), got {self.batch_size}."
            )
        if self.topic_arn.endswith(".fifo") and not self.message_group_id_column:
            raise ValueError(
                "SnsPublishAssetComponent: topic_arn ends in '.fifo' (a FIFO topic), which requires "
                "message_group_id_column to be set -- every publish to a FIFO topic needs a MessageGroupId."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sns Publish Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        partitions_def = None
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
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
            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        topic_arn = self.topic_arn
        aws_region = self.aws_region
        aws_access_key_env_var = self.aws_access_key_env_var
        aws_secret_key_env_var = self.aws_secret_key_env_var
        message_column = self.message_column
        subject = self.subject
        attribute_columns = list(self.attribute_columns or [])
        message_group_id_column = self.message_group_id_column
        message_deduplication_id_column = self.message_deduplication_id_column
        batch_size = self.batch_size

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Publish to SNS topic {topic_arn}.",
            group_name=self.group_name,
            kinds=set(self.kinds) if self.kinds else {"aws", "sns"},
            tags=self.asset_tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            backfill_policy=backfill_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
            # Defensive Output/MaterializeResult unwrap — tolerates upstream authors who
            # annotate `-> Output` or return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned asset consumes a partitioned
            # upstream, Dagster's IO manager loads ALL partitions as a dict; concat to a single
            # DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                _pk_base = upstream
                _pk_pos = _pk_base.reset_index(drop=True) if hasattr(_pk_base, 'reset_index') else _pk_base
                _pk_keep = set()
                _pk_filtered = False
                for _pk_iter in context.partition_keys:
                    upstream = _pk_pos
                    _pk = _pk_iter
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        upstream = upstream[_in_dates]
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        upstream = upstream[upstream[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        upstream = upstream[upstream[partition_static_column].astype(str) == str(_pk)]
                    if upstream is not _pk_pos:
                        _pk_filtered = True
                        _pk_keep.update(upstream.index)
                upstream = _pk_base.iloc[sorted(_pk_keep)] if _pk_filtered else _pk_base

            try:
                import boto3
            except ImportError:
                raise ImportError("boto3 required: pip install boto3")

            def _require_env(name: str) -> str:
                from dagster import EnvVar
                value = EnvVar(name).get_value()
                if value is None:
                    raise KeyError(
                        f"Environment variable {name!r} is not set. Set it in the environment of the "
                        "Dagster code location (or point the *_env_var field at one that is)."
                    )
                return value

            kwargs: Dict[str, Any] = {"region_name": aws_region}
            if aws_access_key_env_var:
                kwargs["aws_access_key_id"] = _require_env(aws_access_key_env_var)
                kwargs["aws_secret_access_key"] = _require_env(aws_secret_key_env_var)

            sns = boto3.client("sns", **kwargs)

            df = upstream.copy().reset_index(drop=True)
            if df.empty:
                return Output(
                    value=pd.DataFrame(columns=["sns_message_id", "_error"]),
                    metadata={
                        "topic_arn": MetadataValue.text(topic_arn),
                        "messages_sent": MetadataValue.int(0),
                    },
                )

            for col in [c for c in [message_column, message_group_id_column, message_deduplication_id_column] if c]:
                if col not in df.columns:
                    raise ValueError(f"column {col!r} not in upstream: {list(df.columns)}")
            missing_attrs = [c for c in attribute_columns if c not in df.columns]
            if missing_attrs:
                raise ValueError(f"attribute_columns missing from upstream: {missing_attrs}")

            drop_cols = set(attribute_columns + [c for c in (message_group_id_column, message_deduplication_id_column) if c])

            def _build_entry(i: int, row) -> Dict[str, Any]:
                if message_column:
                    body = row[message_column]
                    if isinstance(body, (dict, list)):
                        message = json.dumps(body, default=str)
                    else:
                        message = str(body)
                else:
                    payload = {k: v for k, v in row.items() if k not in drop_cols}
                    message = json.dumps(payload, default=str)

                entry: Dict[str, Any] = {"Id": str(i), "Message": message}
                if subject:
                    entry["Subject"] = subject
                if attribute_columns:
                    entry["MessageAttributes"] = {
                        c: {"DataType": "String", "StringValue": str(row[c])} for c in attribute_columns
                    }
                if message_group_id_column:
                    entry["MessageGroupId"] = str(row[message_group_id_column])
                if message_deduplication_id_column:
                    entry["MessageDeduplicationId"] = str(row[message_deduplication_id_column])
                return entry

            message_ids: List[Optional[str]] = [None] * len(df)
            errors: List[Optional[str]] = [None] * len(df)

            rows = list(df.iterrows())
            chunks = [rows[start:start + batch_size] for start in range(0, len(rows), batch_size)]
            while chunks:
                chunk = chunks.pop(0)
                entries = [_build_entry(i, row) for i, (_, row) in enumerate(chunk)]
                try:
                    resp = sns.publish_batch(TopicArn=topic_arn, PublishBatchRequestEntries=entries)
                except Exception as e:
                    if len(chunk) > 1 and "InvalidParameter" in str(e):  # one bad row refuses the whole batch: send them singly
                        chunks = [[one] for one in chunk] + chunks
                        continue
                    for df_i, _ in chunk:
                        errors[df_i] = str(e)
                    continue
                for ok in resp.get("Successful", []):
                    local_i = int(ok["Id"])
                    df_i = chunk[local_i][0]
                    message_ids[df_i] = ok.get("MessageId")
                for failed in resp.get("Failed", []):
                    local_i = int(failed["Id"])
                    df_i = chunk[local_i][0]
                    errors[df_i] = f"{failed.get('Code', 'Error')}: {failed.get('Message', '')}"

            df["sns_message_id"] = message_ids
            if any(errors):
                df["_error"] = errors

            sent = sum(1 for m in message_ids if m is not None)
            first_error = next((e for e in errors if e), None)
            if not sent:
                raise Exception(f"None of the {len(df)} messages could be sent to {topic_arn}: {first_error}")
            if first_error:
                context.log.warning(f"{len(df) - sent} of {len(df)} messages were not sent (see the _error column). First problem: {first_error}")
            return Output(
                value=df,
                metadata={
                    "topic_arn": MetadataValue.text(topic_arn),
                    "messages_sent": MetadataValue.int(sent),
                    "messages_failed": MetadataValue.int(len(message_ids) - sent),
                    "preview": MetadataValue.md(df.head(5).to_markdown(index=False) or ""),
                },
            )

        return Definitions(assets=[_asset])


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
