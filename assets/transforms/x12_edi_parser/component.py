"""X12EdiParserComponent — parse ASC X12 EDI envelopes into a flat DataFrame.

X12 is the dominant US-domestic EDI standard. Common transaction sets:
  - **270 / 271** — Eligibility inquiry / response (healthcare)
  - **276 / 277** — Claim status inquiry / response (healthcare)
  - **834**       — Benefit enrollment (healthcare)
  - **835**       — Remittance advice / claim payment (healthcare)
  - **837**       — Healthcare claim (P=Professional, I=Institutional, D=Dental)
  - **850 / 855** — Purchase order / acknowledgment (retail/supply chain)
  - **856**       — Advance ship notice (retail)
  - **940 / 945** — Warehouse shipping order / advice (logistics)
  - **990**       — Response to load tender (transportation)

X12 envelopes have a fixed nested structure:
  ISA  — Interchange Control Header
   GS   — Functional Group Header
    ST   — Transaction Set Header  (e.g. ST*837*0001 → 837 claim)
     ...detail segments...
    SE   — Transaction Set Trailer
   GE   — Functional Group Trailer
  IEA  — Interchange Control Trailer

This component emits ONE ROW PER ST/SE transaction inside each ISA
envelope, with the ISA/GS context inherited as columns. Detail segments
(CLM for claim, BPR for payment, BEG for purchase order, etc.) are
parsed selectively based on the transaction set type.

Segment terminator (`~`), element separator (`*`), and component
separator (`:` or `>`) are auto-detected from the ISA header per the
X12 spec — no need to configure them.
"""

from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd

from dagster import (
    BackfillPolicy,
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
from pydantic import Field


def _detect_delimiters(raw: str) -> Dict[str, str]:
    """ISA fields are positionally fixed-width; their separators are at
    known offsets. Element sep is char 4 (after 'ISA'); component sep is
    char 105 (ISA-16); segment terminator is char 106 (after IEA tail)."""
    if not raw.startswith("ISA"):
        # Best effort fallback
        return {"element": "*", "component": ":", "segment": "~"}
    # ISA[3] is the element separator
    element_sep = raw[3] if len(raw) > 3 else "*"
    # ISA segment is fixed 106 chars (incl. element_sep at end of fixed fields);
    # component sep at offset 104, segment terminator at offset 105.
    component_sep = raw[104] if len(raw) > 105 else ":"
    segment_term  = raw[105] if len(raw) > 106 else "~"
    return {"element": element_sep, "component": component_sep, "segment": segment_term}


def _parse_isa(seg: List[str]) -> Dict[str, Any]:
    """ISA fields are positional, fixed widths. Common useful fields:
       ISA06 sender_id, ISA08 receiver_id, ISA09 date (YYMMDD),
       ISA10 time (HHMM), ISA13 interchange_control_num,
       ISA14 ack_requested, ISA15 usage_indicator (T/P)."""
    def at(i: int) -> Optional[str]:
        return (seg[i].strip() if i < len(seg) else None) or None
    return {
        "isa_sender_id":       at(6),
        "isa_receiver_id":     at(8),
        "isa_date":            at(9),
        "isa_time":            at(10),
        "isa_control_num":     at(13),
        "isa_usage_indicator": at(15),
    }


def _parse_gs(seg: List[str]) -> Dict[str, Any]:
    """GS01 functional_id_code (HC=health claim, RA=remittance, PO=order),
       GS02 sender, GS03 receiver, GS04 date (CCYYMMDD), GS06 control_num,
       GS08 version_release_industry_id (e.g. 005010X222A1 for 837P)."""
    def at(i: int) -> Optional[str]:
        return (seg[i].strip() if i < len(seg) else None) or None
    return {
        "gs_functional_id":   at(1),
        "gs_sender":          at(2),
        "gs_receiver":        at(3),
        "gs_date":            at(4),
        "gs_control_num":     at(6),
        "gs_version":         at(8),
    }


def _parse_st(seg: List[str]) -> Dict[str, Any]:
    """ST01 transaction_set_identifier (e.g. 837, 835, 850); ST02 control_num."""
    def at(i: int) -> Optional[str]:
        return (seg[i].strip() if i < len(seg) else None) or None
    return {
        "transaction_set":     at(1),
        "st_control_num":      at(2),
    }


def _extract_claim_fields(segments: List[List[str]]) -> Dict[str, Any]:
    """For an 837 transaction, the CLM segment carries the core claim header:
       CLM01 patient_account_number, CLM02 total_claim_charge,
       CLM05 facility_code (composite). NM1 carries names (PR insurer, IL insured)."""
    out: Dict[str, Any] = {}
    for seg in segments:
        if not seg:
            continue
        sid = seg[0]
        if sid == "CLM" and "claim_account_num" not in out:
            out["claim_account_num"] = (seg[1].strip() if len(seg) > 1 else None) or None
            try:
                out["claim_total_charge"] = float(seg[2]) if len(seg) > 2 and seg[2] else None
            except (ValueError, TypeError):
                out["claim_total_charge"] = None
        elif sid == "NM1" and len(seg) > 1:
            entity = seg[1]
            name = (seg[3].strip() if len(seg) > 3 else None) or None
            if entity == "85" and "billing_provider_name" not in out:
                out["billing_provider_name"] = name
            elif entity == "IL" and "subscriber_last_name" not in out:
                out["subscriber_last_name"] = name
                out["subscriber_first_name"] = (seg[4].strip() if len(seg) > 4 else None) or None
            elif entity == "QC" and "patient_last_name" not in out:
                out["patient_last_name"] = name
                out["patient_first_name"] = (seg[4].strip() if len(seg) > 4 else None) or None
            elif entity == "PR" and "payer_name" not in out:
                out["payer_name"] = name
    return out


def _extract_835_fields(segments: List[List[str]]) -> Dict[str, Any]:
    """835 remittance — BPR is the payment header:
       BPR02 total_payment_amount, BPR03 credit_debit (C/D),
       BPR04 payment_method, BPR16 payment_date (CCYYMMDD)."""
    out: Dict[str, Any] = {}
    for seg in segments:
        if not seg or seg[0] != "BPR":
            continue
        try:
            out["payment_amount"] = float(seg[2]) if len(seg) > 2 and seg[2] else None
        except (ValueError, TypeError):
            out["payment_amount"] = None
        out["credit_debit"]    = (seg[3].strip() if len(seg) > 3 else None) or None
        out["payment_method"]  = (seg[4].strip() if len(seg) > 4 else None) or None
        out["payment_date"]    = (seg[16].strip() if len(seg) > 16 else None) or None
        break
    return out


def _extract_850_fields(segments: List[List[str]]) -> Dict[str, Any]:
    """850 purchase order — BEG is the PO header:
       BEG02 po_type, BEG03 po_number, BEG05 po_date (CCYYMMDD)."""
    out: Dict[str, Any] = {}
    for seg in segments:
        if not seg or seg[0] != "BEG":
            continue
        out["po_type"]   = (seg[2].strip() if len(seg) > 2 else None) or None
        out["po_number"] = (seg[3].strip() if len(seg) > 3 else None) or None
        out["po_date"]   = (seg[5].strip() if len(seg) > 5 else None) or None
        break
    return out


def _extract_270_271_fields(segments: List[List[str]]) -> Dict[str, Any]:
    """270/271 eligibility — TRN (trace num) + NM1 names."""
    out: Dict[str, Any] = {}
    for seg in segments:
        if not seg:
            continue
        if seg[0] == "TRN" and "trace_num" not in out and len(seg) > 2:
            out["trace_num"] = (seg[2].strip() if len(seg) > 2 else None) or None
        elif seg[0] == "NM1" and len(seg) > 3:
            ent = seg[1]
            name = (seg[3].strip() if len(seg) > 3 else None) or None
            if ent == "PR" and "payer_name" not in out:
                out["payer_name"] = name
            elif ent == "IL" and "subscriber_last_name" not in out:
                out["subscriber_last_name"] = name
                out["subscriber_first_name"] = (seg[4].strip() if len(seg) > 4 else None) or None
    return out


_TXN_EXTRACTORS = {
    "270": _extract_270_271_fields,
    "271": _extract_270_271_fields,
    "835": _extract_835_fields,
    "837": _extract_claim_fields,
    "850": _extract_850_fields,
    "855": _extract_850_fields,  # ack of an 850 — similar header shape
}


def _parse_message(raw: str) -> List[Dict[str, Any]]:
    """Return one dict per ST/SE transaction inside the message."""
    raw = raw.strip()
    delims = _detect_delimiters(raw)
    seg_term = delims["segment"]
    elem_sep = delims["element"]

    # Strip optional trailing newline whitespace from each segment
    segments_raw = [s.replace("\r", "").replace("\n", "").strip()
                    for s in raw.split(seg_term) if s.strip()]
    segments = [s.split(elem_sep) for s in segments_raw]

    rows: List[Dict[str, Any]] = []
    isa_ctx: Dict[str, Any] = {}
    gs_ctx:  Dict[str, Any] = {}
    current_txn_segs: List[List[str]] = []
    current_st_ctx: Optional[Dict[str, Any]] = None

    for seg in segments:
        if not seg:
            continue
        sid = seg[0]
        if sid == "ISA":
            isa_ctx = _parse_isa(seg)
        elif sid == "GS":
            gs_ctx = _parse_gs(seg)
        elif sid == "ST":
            current_st_ctx = _parse_st(seg)
            current_txn_segs = [seg]
        elif sid == "SE":
            if current_st_ctx is None:
                continue
            current_txn_segs.append(seg)
            txn_set = current_st_ctx.get("transaction_set") or ""
            extractor = _TXN_EXTRACTORS.get(txn_set)
            extra = extractor(current_txn_segs) if extractor else {}
            row: Dict[str, Any] = {**isa_ctx, **gs_ctx, **current_st_ctx, **extra,
                                    "segment_count": len(current_txn_segs)}
            rows.append(row)
            current_st_ctx = None
            current_txn_segs = []
        else:
            if current_st_ctx is not None:
                current_txn_segs.append(seg)
    return rows



def _ingest_warehouse_query(source_config: dict, context) -> "pd.DataFrame":
    """Execute SQL via a Dagster resource that exposes .get_engine()
    (SQLAlchemy), .get_connection() (DBAPI), or .get_client() (vendor
    client -- dispatched by the client's own shape since "get_client" means
    something different per vendor: BigQuery's .query(sql).to_dataframe(),
    Redshift's .execute_query(sql, fetch_results=True, cursor_factory=
    RealDictCursor)), or a bare SQLAlchemy engine built from
    `database_url_env_var` when no Dagster resource is registered. Same
    helper, same contract, as every other dual-ingestion component in this
    repo (e.g. automl_asset, logistic_regression_model, churn_prediction)."""
    sql = source_config["sql"]
    resource_key = source_config.get("resource_key")
    if resource_key:
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            return pd.read_sql(sql, resource.get_engine())
        if hasattr(resource, "get_connection"):
            with resource.get_connection() as conn:
                return pd.read_sql(sql, conn)
        if hasattr(resource, "get_client"):
            client = resource.get_client()
            if hasattr(client, "query"):
                job = client.query(sql)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
                try:
                    from psycopg2.extras import RealDictCursor
                    rows = client.execute_query(sql, fetch_results=True, cursor_factory=RealDictCursor)
                except ImportError:
                    rows = client.execute_query(sql, fetch_results=True)
                return pd.DataFrame([dict(r) for r in (rows or [])])
            raise ValueError(
                f"resource {resource_key!r}'s get_client() returned {type(client).__name__}, "
                "which this helper doesn't know how to query (no .query()/.to_dataframe() "
                "or .execute_query() method found). Add a dispatch branch for it."
            )
        raise ValueError(
            f"resource {resource_key!r} must expose .get_engine() (SQLAlchemy), "
            f".get_connection() (DBAPI), or .get_client() (vendor client); got {type(resource).__name__}"
        )
    env_var = source_config.get("database_url_env_var")
    if env_var:
        import os
        from sqlalchemy import create_engine
        url = os.environ.get(env_var, "")
        if not url:
            raise ValueError(f"database_url_env_var {env_var!r} is unset")
        return pd.read_sql(sql, create_engine(url))
    raise ValueError("source requires 'resource_key' OR 'database_url_env_var'")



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


class X12EdiParserComponent(Component, Model, Resolvable):
    """Parse a column of ASC X12 EDI messages into one row per transaction set."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream DataFrame asset key.. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one."
        ),
    )

    message_column: Union[str, int] = Field(
        default="message",
        description="Column holding the raw X12 message (segment-terminated text).",
    )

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
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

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

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (the row-filter "
            "logic below already handles a multi-partition range correctly). "
            "'multi_run' launches one run per partition (optionally capped via "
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='X12 Edi Parser', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("X12EdiParserComponent: set exactly one of `upstream_asset_key` or `source`.")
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

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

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

        asset_name = self.asset_name
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key) if self.upstream_asset_key else None
        message_column = self.message_column

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or "Parse ASC X12 EDI → one row per ST/SE transaction.",
            group_name=self.group_name,
            kinds={"x12", "edi", "pandas"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins=({"upstream": AssetIn(key=upstream_key)} if upstream_key else None),
            required_resource_keys=({self.source["resource_key"]} if (self.source and self.source.get("resource_key")) else None),
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _asset(context: AssetExecutionContext, **kwargs):
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream = _ingest_warehouse_query(self.source, context)
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # One filter pass per partition key: a normal tick gives exactly one,
                # a single_run backfill gives the whole range. Rows are selected by
                # position so keys that match overlapping rows never duplicate them.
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
            if message_column not in upstream.columns:
                raise ValueError(
                    f"message_column={message_column!r} not in upstream: {list(upstream.columns)}"
                )

            all_rows: List[Dict[str, Any]] = []
            txn_counts: Dict[str, int] = {}
            error_count = 0
            for _, src in upstream.iterrows():
                raw = src[message_column]
                if not isinstance(raw, str) or not raw.strip():
                    error_count += 1
                    continue
                try:
                    parsed = _parse_message(raw)
                except Exception as e:
                    error_count += 1
                    all_rows.append({"_error": str(e), "raw_preview": raw[:80]})
                    continue
                for r in parsed:
                    txn = r.get("transaction_set") or "?"
                    txn_counts[txn] = txn_counts.get(txn, 0) + 1
                    # Carry over non-message columns
                    for c in upstream.columns:
                        if c != message_column and c not in r:
                            r[c] = src[c]
                    all_rows.append(r)

            df = pd.DataFrame(all_rows)
            preview = df.head(10).to_markdown(index=False) if not df.empty else "(no rows)"
            return Output(
                value=df,
                metadata={
                    "input_messages":     MetadataValue.int(len(upstream)),
                    "output_rows":        MetadataValue.int(len(df)),
                    "by_transaction_set": MetadataValue.json(txn_counts),
                    "errors":             MetadataValue.int(error_count),
                    "preview":            MetadataValue.md(preview or ""),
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
