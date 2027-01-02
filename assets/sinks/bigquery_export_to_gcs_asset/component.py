"""BigQueryExportToGcsAssetComponent — export a BQ table or query to GCS.

Wraps BigQuery's EXTRACT job + ExportData / EXPORT DATA SQL to push a
table or query result out to GCS as parquet, CSV, JSONL, or AVRO.
The classic warehouse → lake pattern at the end of an ELT pipeline.

Two source modes:
  - source_table_id: an existing BQ table — uses the BQ EXTRACT job
    (faster, supports compression / wildcards / sharding).
  - source_query: a SELECT — uses EXPORT DATA OPTIONS(...) AS <query>
    (more flexible, runs the query then exports).

Returns a small DataFrame describing what was exported (URIs, sizes,
row count) for downstream lineage / dependent assets.
"""

import json
import os
from typing import Any, Dict, List, Literal, Optional

import pandas as pd

from dagster import (
    AssetExecutionContext,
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
from pydantic import Field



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


# BEGIN google sign-in (inlined per component; keep copies identical, see tests/test_google_sign_in.py)
def _google_key(component):
    """The key's own settings when they are at hand, otherwise {}: a project opens without the key, and the run signs in."""
    import json
    import os

    if component.credentials:
        return dict(component.credentials)
    try:
        with open(component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or "", encoding="utf-8") as f:
            found = json.load(f)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _google_credentials(component, key, scopes=None):
    """Sign in to Google when the step runs: with the key, or the way this computer is signed in (a service account
    attached to the machine or pod, workload identity, `gcloud auth application-default login`)."""
    import os

    asked = {"scopes": scopes} if scopes else {}
    path = component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not key and path:
        raise ValueError(f"The Google key file {path!r} isn't there, or isn't a key.")
    if key and key.get("type", "service_account") == "service_account":
        from google.oauth2 import service_account

        signed_in, project = service_account.Credentials.from_service_account_info(key, **asked), key.get("project_id")
    elif key:  # what gcloud and workload identity write
        import google.auth

        signed_in, project = google.auth.load_credentials_from_dict(key, **asked)
    else:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError

        try:
            signed_in, project = google.auth.default(**asked)
        except DefaultCredentialsError as e:
            raise ValueError(
                "Not signed in to Google: set credentials or credentials_path, pick a connection whose key variable is set, "
                "set GOOGLE_APPLICATION_CREDENTIALS, or run where Google already knows the computer."
            ) from e
    if "project_id" in type(component).model_fields and not component.project_id and not (key or {}).get("project_id"):
        raise ValueError(f"Set project_id{f' (this sign-in belongs to {project!r})' if project else ''}: the key doesn't say which Google Cloud project to use.")
    return signed_in
# END google sign-in


class BigQueryExportToGcsAssetComponent(Component, Model, Resolvable):
    """Export a BQ table or query result to GCS — the warehouse → lake step."""

    asset_name: str = Field(description="Output asset name.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a BigQuery connection in this project (a bigquery_resource component). It fills in whichever of these are left empty: credentials, location.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(default=None, description="Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.")

    project_id: Optional[str] = Field(default=None, description="Billing project. Defaults to the SA's project.")
    location: Optional[str] = Field(default=None, description="BQ location. Default: auto-detect.")

    # Source: table or query
    source_table_id: Optional[str] = Field(
        default=None,
        description="Fully-qualified BQ table id to extract. Mutually exclusive with source_query.",
    )
    source_query: Optional[str] = Field(
        default=None,
        description="SELECT to export via EXPORT DATA. Supports {placeholder} substitution.",
    )
    query_params: Dict[str, Any] = Field(default_factory=dict)

    # Destination
    destination_uri: str = Field(
        description=(
            "GCS URI prefix, e.g. `gs://bucket/path/output_*.parquet`. The `*` wildcard "
            "is required when the export will produce multiple shards (BQ shards on "
            "extracts > ~1 GB)."
        ),
    )
    format: Literal["parquet", "csv", "json", "newline_delimited_json", "avro"] = Field(
        default="parquet",
        description="Output format (json == newline_delimited_json — JSONL).",
    )
    compression: Optional[Literal["gzip", "snappy", "deflate", "zstd", "none"]] = Field(
        default=None,
        description="Compression codec. parquet supports snappy/gzip/zstd; csv+jsonl support gzip; avro supports deflate/snappy.",
    )
    csv_field_delimiter: Optional[str] = Field(default=None, description="CSV-only: field delimiter (default ',').")
    csv_print_header: bool = Field(default=True, description="CSV-only: include the header row.")

    overwrite: bool = Field(
        default=True,
        description="Allow overwriting existing GCS objects at the destination URI.",
    )

    deps: Optional[List[str]] = Field(default=None)
    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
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
            "fires one export covering the whole backfill range (the "
            "destination_uri's {partition_key} token reflects the full range, "
            "comma-joined) rather than one export per partition. 'multi_run' "
            "launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager "
            "cannot persist a single_run output spanning multiple partitions "
            "and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    demo_mode: bool = Field(
        default=False,
        description=(
            "Skip the real BigQuery/GCS calls entirely -- returns synthetic, "
            "deterministic export rows instead. No credentials and no "
            "google-cloud-bigquery/storage packages required. Use for demos "
            "and tests with no real GCP project available."
        ),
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    def _make_bigquery_client(self, credentials, project_id, location):
        """Client construction seam. Override (via subclass or instance-level
        monkeypatch) to swap in a fake for tests/demos instead of patching
        `google.cloud.bigquery.Client` process-wide."""
        from google.cloud import bigquery

        return bigquery.Client(credentials=credentials, project=project_id, location=location)

    def _make_storage_client(self, credentials, project_id):
        """Same seam as `_make_bigquery_client`, for the GCS client."""
        from google.cloud import storage

        return storage.Client(credentials=credentials, project=project_id)

    def _load_credentials(self, creds_dict):
        """Credentials-loading seam. Override (via subclass or instance-level
        monkeypatch) to swap in a fake for tests/demos instead of patching
        `google.oauth2.service_account.Credentials` process-wide."""
        from google.oauth2 import service_account

        return _google_credentials(self, creds_dict)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Big Query Export To Gcs Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"credentials": "$gcp_credentials_env_var", "location": "location"})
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

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        if not self.source_table_id and not self.source_query:
            raise ValueError("BigQueryExportToGcsAssetComponent: set source_table_id or source_query.")
        if self.source_table_id and self.source_query:
            raise ValueError("BigQueryExportToGcsAssetComponent: set source_table_id OR source_query, not both.")

        demo_mode = self.demo_mode
        creds_dict = _google_key(self)

        asset_name = self.asset_name
        project_id = self.project_id or (creds_dict.get("project_id") if creds_dict else None)
        location = self.location
        source_table_id = self.source_table_id
        source_query = self.source_query
        query_params = dict(self.query_params or {})
        destination_uri = self.destination_uri
        out_format = self.format
        compression = self.compression
        csv_field_delimiter = self.csv_field_delimiter
        csv_print_header = self.csv_print_header
        overwrite = self.overwrite

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"BQ → GCS export ({out_format}) → {destination_uri}",
            group_name=self.group_name,
            kinds={"bigquery", "gcs", "export"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _asset(context: AssetExecutionContext):
            # Partition-aware destination URI:
            #   destination_uri: "gs://bucket/exports/{partition_key}/data_*.parquet"
            # renders to "gs://bucket/exports/2025-01-15/data_*.parquet" on the
            # 2025-01-15 partition. Templates without {partition_key} pass through
            # unchanged. Safe on unpartitioned assets.
            # A single_run backfill hands us a whole partition RANGE (has_partition_key is False,
            # has_partition_key_range is True) -- fall back to a comma-joined key so {partition_key}
            # still resolves to something real instead of silently dropping the destination template.
            if context.has_partition_key:
                partition_key = context.partition_key
            elif context.has_partition_key_range:
                partition_key = ",".join(str(k) for k in context.partition_keys)
            else:
                partition_key = None
            if partition_key and "{partition_key}" in destination_uri:
                resolved_destination = destination_uri.replace("{partition_key}", str(partition_key))
                context.log.info(
                    f"partition-aware export: partition_key={partition_key!r} → {resolved_destination}"
                )
            else:
                resolved_destination = destination_uri

            if demo_mode:
                context.log.info(f"demo_mode: synthetic export → {resolved_destination}")
                shard_count = abs(hash(asset_name)) % 4 + 1
                content_type = {
                    "parquet": "application/octet-stream",
                    "avro": "application/octet-stream",
                    "csv": "text/csv",
                    "json": "application/json",
                    "newline_delimited_json": "application/json",
                }.get(out_format, "application/octet-stream")
                object_rows = [
                    {
                        "uri": resolved_destination.replace("*", f"{i:012d}") if "*" in resolved_destination else resolved_destination,
                        "size_bytes": 1024 * (128 + i * 53),
                        "content_type": content_type,
                        "updated": None,
                    }
                    for i in range(shard_count)
                ]
                df = pd.DataFrame(object_rows)
                md = {
                    "source":              MetadataValue.text(source_table_id or "<query>"),
                    "destination_uri":     MetadataValue.text(destination_uri),
                    "format":              MetadataValue.text(out_format),
                    "compression":         MetadataValue.text(compression or "none"),
                    "object_count":        MetadataValue.int(len(df)),
                    "total_size_bytes":    MetadataValue.int(int(df["size_bytes"].sum())),
                    "bytes_processed":     MetadataValue.int(0),
                    "bytes_billed":        MetadataValue.int(0),
                    "slot_millis":         MetadataValue.int(0),
                    "preview":             MetadataValue.md(df.head(20).to_markdown(index=False)),
                    "demo_mode":           MetadataValue.bool(True),
                }
                return Output(value=df, metadata=md)

            try:
                from google.cloud import bigquery, storage
                from google.oauth2 import service_account
            except ImportError:
                raise ImportError("pip install google-cloud-bigquery google-cloud-storage google-auth")

            sa_creds = self._load_credentials(creds_dict)
            bq = self._make_bigquery_client(sa_creds, project_id, location)

            # If overwrite=False, fail-fast if any objects exist at the destination prefix.
            if not overwrite:
                gcs = self._make_storage_client(sa_creds, project_id)
                # Strip protocol + wildcard.
                if resolved_destination.startswith("gs://"):
                    no_scheme = resolved_destination[len("gs://"):]
                    bkt_name, _, prefix = no_scheme.partition("/")
                    prefix_for_check = prefix.split("*")[0] if "*" in prefix else prefix
                    existing = list(gcs.list_blobs(bkt_name, prefix=prefix_for_check, max_results=1))
                    if existing:
                        raise FileExistsError(
                            f"GCS objects already exist at prefix {prefix_for_check!r} in {bkt_name!r} "
                            f"and overwrite=False. Set overwrite=true or pick a different destination_uri."
                        )

            bq_format_map = {
                "parquet":                 "PARQUET",
                "csv":                     "CSV",
                "json":                    "NEWLINE_DELIMITED_JSON",
                "newline_delimited_json":  "NEWLINE_DELIMITED_JSON",
                "avro":                    "AVRO",
            }
            bq_format = bq_format_map[out_format]
            comp_codec = compression.upper() if compression and compression != "none" else None

            if source_table_id:
                # EXTRACT job — fastest path for whole tables.
                job_config = bigquery.ExtractJobConfig()
                job_config.destination_format = bq_format
                if comp_codec:
                    job_config.compression = comp_codec
                if out_format == "csv":
                    if csv_field_delimiter:
                        job_config.field_delimiter = csv_field_delimiter
                    job_config.print_header = csv_print_header

                context.log.info(f"BQ EXTRACT {source_table_id} → {resolved_destination} ({bq_format})")
                job = bq.extract_table(
                    source_table_id, destination_uris=resolved_destination, job_config=job_config,
                )
                job.result()
                source_descr = source_table_id
                # ExtractJob does not expose total_bytes_processed/billed —
                # extracts are free for the BQ side. Surface input table size
                # instead so the metadata shows what got exported.
                try:
                    src_t = bq.get_table(source_table_id)
                    bytes_processed = int(src_t.num_bytes or 0)
                except Exception:
                    bytes_processed = 0
                bytes_billed = 0  # extract jobs are free
                slot_millis = 0
            else:
                # EXPORT DATA SQL — runs the query, exports results.
                try:
                    rendered_query = source_query.format(**query_params) if query_params else source_query
                except KeyError as e:
                    raise ValueError(f"source_query references missing placeholder {e}; available: {list(query_params.keys())}")

                opts = [
                    f"uri={json.dumps(resolved_destination).replace(chr(34), chr(39))}",
                    f"format={json.dumps(bq_format).replace(chr(34), chr(39))}",
                    f"overwrite={'true' if overwrite else 'false'}",
                ]
                if comp_codec:
                    opts.append(f"compression={json.dumps(comp_codec).replace(chr(34), chr(39))}")
                if out_format == "csv":
                    if csv_field_delimiter:
                        opts.append(f"field_delimiter={json.dumps(csv_field_delimiter).replace(chr(34), chr(39))}")
                    opts.append(f"header={'true' if csv_print_header else 'false'}")
                ddl = f"EXPORT DATA OPTIONS({', '.join(opts)}) AS\n{rendered_query}"
                context.log.info(f"BQ EXPORT DATA → {resolved_destination} ({bq_format})")
                job = bq.query(ddl)
                job.result()
                source_descr = "<query>"
                bytes_processed = int(job.total_bytes_processed or 0)
                bytes_billed = int(job.total_bytes_billed or 0)
                slot_millis = int(job.slot_millis or 0)

            # Inspect resulting GCS objects.
            object_rows = []
            try:
                gcs = self._make_storage_client(sa_creds, project_id)
                no_scheme = resolved_destination[len("gs://"):]
                bkt_name, _, prefix = no_scheme.partition("/")
                prefix_for_list = prefix.split("*")[0] if "*" in prefix else prefix
                for blob in gcs.list_blobs(bkt_name, prefix=prefix_for_list, max_results=100):
                    object_rows.append({
                        "uri":           f"gs://{blob.bucket.name}/{blob.name}",
                        "size_bytes":    int(blob.size or 0),
                        "content_type":  blob.content_type,
                        "updated":       blob.updated.isoformat() if blob.updated else None,
                    })
            except Exception as e:
                context.log.warning(f"could not list resulting GCS objects: {e}")

            df = pd.DataFrame(object_rows)
            md = {
                "source":              MetadataValue.text(source_descr),
                "destination_uri":     MetadataValue.text(destination_uri),
                "format":              MetadataValue.text(out_format),
                "compression":         MetadataValue.text(compression or "none"),
                "object_count":        MetadataValue.int(len(df)),
                "total_size_bytes":    MetadataValue.int(int(df.get("size_bytes", pd.Series(dtype=int)).sum())),
                "bytes_processed":     MetadataValue.int(bytes_processed),
                "bytes_billed":        MetadataValue.int(bytes_billed),
                "slot_millis":         MetadataValue.int(slot_millis),
                "preview":             MetadataValue.md(df.head(20).to_markdown(index=False) if not df.empty else "(no objects)"),
            }
            return Output(value=df, metadata=md)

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
