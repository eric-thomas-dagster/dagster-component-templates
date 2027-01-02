"""AcordXmlParserComponent — parse ACORD insurance XML messages.

ACORD (Association for Cooperative Operations Research and Development) is
the global insurance industry's data-exchange standard. Carriers, agencies,
brokers, and rating engines all speak ACORD XML for policies, claims,
quotes, applications, certificates, and binders.

Common ACORD message types:
  - **PolicyResponseRq / PolicyResponseRs** — policy-status round-trip
  - **InsurancePolicyAddRq** — new-business submission (P&C and Life)
  - **InsurancePolicyChangeRq** — endorsements / mid-term changes
  - **InsurancePolicyCancelRq** — cancellations
  - **ClaimsNotificationRq / ClaimsResponseRs** — FNOL + status
  - **InsurancePolicyQuoteInqRq** — rating quote requests
  - **CertificateOfInsuranceRq** — certificate of insurance generation
  - **AppraisalRq / AppraisalRs** — auto appraisal flows
  - **MotorVehicleReportRq / Rs** — MVR pull/return

This component flattens any ACORD XML envelope into one row per <Policy>,
<Claim>, <Application>, etc. inside. Carries the message-level metadata
(transaction reference, sender, language) into every row.

Auto-detects namespaces. Common ACORD root namespace:
  http://www.ACORD.org/standards/PC_Surety/ACORD1/xml/
"""
import re
import xml.etree.ElementTree as ET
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


def _strip_ns(tag: str) -> str:
    """Drop the XML namespace prefix from a tag: '{ns}Policy' -> 'Policy'."""
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _at(elem: Optional[ET.Element], *path: str) -> Optional[str]:
    """Navigate a chain of child tag names (namespace-agnostic). Returns the
    text of the leaf, or None if any link is missing."""
    if elem is None:
        return None
    cur = elem
    for name in path:
        found = None
        for child in cur:
            if _strip_ns(child.tag) == name:
                found = child
                break
        if found is None:
            return None
        cur = found
    text = (cur.text or "").strip()
    return text or None


def _find(elem: ET.Element, name: str) -> Optional[ET.Element]:
    """Find first direct or descendant child with given (namespace-stripped) tag."""
    for child in elem.iter():
        if _strip_ns(child.tag) == name:
            return child
    return None


def _findall(elem: ET.Element, name: str) -> List[ET.Element]:
    """All descendants with the given tag."""
    return [child for child in elem.iter() if _strip_ns(child.tag) == name]


def _extract_policy(p: ET.Element) -> Dict[str, Any]:
    """Pull canonical fields from a Policy / PolicySummary element.

    ACORD nests *a lot* — there are MANY paths to the same data. The
    extraction here covers the high-traffic fields used by virtually
    every carrier system.
    """
    out: Dict[str, Any] = {
        "policy_number":      _at(p, "PolicyNumber"),
        "policy_status":      _at(p, "PolicyStatusCd"),
        "policy_status_text": _at(p, "PolicyStatusDesc"),
        "line_of_business":   _at(p, "LOBCd") or _at(p, "PolicyTypeCd"),
        "effective_date":     _at(p, "ContractTerm", "EffectiveDt") or _at(p, "EffectiveDt"),
        "expiration_date":    _at(p, "ContractTerm", "ExpirationDt") or _at(p, "ExpirationDt"),
        "premium_amount":     None,
        "premium_currency":   None,
    }
    # Premium can live at several paths
    prem = _find(p, "FullTermAmt") or _find(p, "PremiumAmount")
    if prem is not None:
        amt = _at(prem, "Amt") or (prem.text or "").strip()
        ccy = _at(prem, "@CurCd") or "USD"
        try:
            out["premium_amount"] = float(amt) if amt else None
        except (ValueError, TypeError):
            out["premium_amount"] = None
        out["premium_currency"] = ccy

    # First named insured (PartyInfo with RoleCd 'Insured' or 'NamedInsured')
    for party in _findall(p, "PartyInfo"):
        role = _at(party, "PartyRoleCd") or _at(party, "GeneralPartyInfo", "RoleCd")
        if role and role.lower() in ("insured", "namedinsured"):
            commercial = _find(party, "CommercialName")
            person = _find(party, "PersonName")
            if commercial is not None:
                out["insured_name"] = _at(commercial, "CommercialName") or _at(commercial, "Name")
                out["insured_type"] = "Commercial"
            elif person is not None:
                out["insured_name"] = " ".join(
                    [x for x in [_at(person, "GivenName"), _at(person, "OtherGivenName"), _at(person, "Surname")] if x]
                ) or None
                out["insured_type"] = "Person"
            break

    return out


def _extract_claim(c: ET.Element) -> Dict[str, Any]:
    """Pull canonical fields from a Claim element."""
    out: Dict[str, Any] = {
        "claim_number":   _at(c, "ClaimsOccurrence", "ClaimsOccurrenceNumber") or _at(c, "ClaimNumber"),
        "loss_date":      _at(c, "LossDt") or _at(c, "ClaimsOccurrence", "LossDt"),
        "report_date":    _at(c, "ReportedDt"),
        "loss_cause":     _at(c, "LossCauseCd"),
        "loss_desc":      _at(c, "LossDesc"),
        "claim_status":   _at(c, "ClaimsStatusCd"),
        "policy_number":  _at(c, "PolicyNumber"),
    }
    # Loss amount
    amt = _find(c, "LossAmt") or _find(c, "EstimatedLossAmt")
    if amt is not None:
        a = _at(amt, "Amt") or (amt.text or "").strip()
        ccy = _at(amt, "@CurCd") or "USD"
        try:
            out["loss_amount"] = float(a) if a else None
        except (ValueError, TypeError):
            out["loss_amount"] = None
        out["loss_currency"] = ccy
    return out


def _extract_quote(q: ET.Element) -> Dict[str, Any]:
    return {
        "quote_number":   _at(q, "QuoteInfo", "QuoteNumber") or _at(q, "QuoteNumber"),
        "quote_date":     _at(q, "QuoteInfo", "DateQuoted"),
        "quote_expiration": _at(q, "QuoteInfo", "ExpirationDt"),
        "rating_engine":  _at(q, "RatingResult", "EngineName"),
    }


_TYPE_EXTRACTORS = {
    "Policy":         _extract_policy,
    "PolicySummary":  _extract_policy,
    "Claim":          _extract_claim,
    "Quote":          _extract_quote,
    "Application":    _extract_policy,   # similar shape
}


def _parse_message(raw: str) -> List[Dict[str, Any]]:
    """Parse one ACORD XML envelope. Return one dict per Policy/Claim/Quote inside.

    Always emits at least one row: if no inner objects are found, returns
    a single 'envelope' row with the message-level metadata only.
    """
    raw = raw.strip()
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as e:
        return [{"_error": f"xml parse: {e}", "raw_preview": raw[:80]}]

    # Detect the transaction type. ACORD root typically looks like
    #   <ACORD>
    #     <SignonRq>...</SignonRq>     ← skip
    #     <InsurancePolicyAddRq>       ← this is the real envelope
    #       <RqUID>TX00000001</RqUID>
    #       <Policy>...</Policy>
    #     </InsurancePolicyAddRq>
    #   </ACORD>
    msg_type = None
    envelope_elem = None
    for child in root:
        tag = _strip_ns(child.tag)
        if tag == "SignonRq":
            continue
        msg_type = tag
        envelope_elem = child
        break
    if msg_type is None:
        # Fallback: maybe root IS the envelope itself
        msg_type = _strip_ns(root.tag)
        envelope_elem = root

    envelope = {
        "message_type":   msg_type,
        "transaction_id": (_at(envelope_elem, "RqUID")
                           or _at(envelope_elem, "TransactionRequestDt")
                           or _at(root, "RqUID")),
        "sender_id":      _at(root, "SignonRq", "ClientApp", "Name"),
    }

    rows: List[Dict[str, Any]] = []
    # Find every Policy / Claim / Quote / Application inside the message
    for type_tag, extractor in _TYPE_EXTRACTORS.items():
        for el in _findall(root, type_tag):
            row = {**envelope, "entity_type": type_tag, **extractor(el)}
            rows.append(row)

    if not rows:
        # No inner objects — emit a single envelope-only row so the caller
        # at least sees the message arrived.
        rows.append({**envelope, "entity_type": None})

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


class AcordXmlParserComponent(Component, Model, Resolvable):
    """Parse a column of ACORD insurance XML messages into one row per inner Policy / Claim / Quote."""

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

    xml_column: Union[str, int] = Field(
        default="xml",
        description="Column holding the ACORD XML message text (or bytes — decoded as utf-8).",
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
        return ComponentFormConfig(label='Acord Xml Parser', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("AcordXmlParserComponent: set exactly one of `upstream_asset_key` or `source`.")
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
        xml_column = self.xml_column

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or "Parse ACORD XML → one row per Policy/Claim/Quote.",
            group_name=self.group_name,
            kinds={"acord", "insurance", "pandas"},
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
            if xml_column not in upstream.columns:
                raise ValueError(
                    f"xml_column={xml_column!r} not in upstream: {list(upstream.columns)}"
                )

            all_rows: List[Dict[str, Any]] = []
            type_counts: Dict[str, int] = {}
            err_count = 0
            for _, src in upstream.iterrows():
                raw = src[xml_column]
                if isinstance(raw, (bytes, bytearray)):
                    raw = raw.decode("utf-8", errors="replace")
                if not isinstance(raw, str) or not raw.strip():
                    err_count += 1
                    continue
                parsed = _parse_message(raw)
                for r in parsed:
                    if "_error" in r:
                        err_count += 1
                    typ = r.get("message_type") or r.get("entity_type") or "?"
                    type_counts[typ] = type_counts.get(typ, 0) + 1
                    # Carry over non-XML upstream columns
                    for c in upstream.columns:
                        if c != xml_column and c not in r:
                            r[c] = src[c]
                    all_rows.append(r)

            df = pd.DataFrame(all_rows)
            preview = df.head(10).to_markdown(index=False) if not df.empty else "(no rows)"
            return Output(
                value=df,
                metadata={
                    "input_messages":  MetadataValue.int(len(upstream)),
                    "output_rows":     MetadataValue.int(len(df)),
                    "by_type":         MetadataValue.json(type_counts),
                    "errors":          MetadataValue.int(err_count),
                    "preview":         MetadataValue.md(preview),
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
