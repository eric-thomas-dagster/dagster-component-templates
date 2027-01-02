"""MarketDataIngestionComponent -- historical OHLCV price bars for a list of stock/ETF symbols as a Dagster asset.

Providers:
  yfinance -- Yahoo Finance via the `yfinance` package. No account or API key. Good for research, backtests and
              daily agent context; unofficial, so not for anything that needs an SLA.
  alpaca   -- Alpaca's Market Data API v2 (/v2/stocks/bars). Needs an Alpaca key pair (a free paper-trading account
              works); `feed: iex` is the free feed, `feed: sip` needs a paid data plan.

Output: one row per (symbol, bar) with columns symbol, timestamp (UTC), open, high, low, close, volume, provider.

Partitioned (daily / weekly / monthly / trading_days), each partition fetches exactly its own time window, so a
backfill reproduces history. Unpartitioned, each run fetches the last `lookback_days` days.
"""

import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field, model_validator

COLUMNS = ["symbol", "timestamp", "open", "high", "low", "close", "volume", "provider"]

# One interval vocabulary for the YAML, mapped to each provider's own spelling.
_YF_INTERVAL = {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1h", "1d": "1d", "1wk": "1wk"}
_ALPACA_TIMEFRAME = {"1m": "1Min", "5m": "5Min", "15m": "15Min", "1h": "1Hour", "1d": "1Day", "1wk": "1Week"}

ALPACA_DATA_URL = "https://data.alpaca.markets"


def _empty_frame():
    import pandas as pd
    return pd.DataFrame(columns=COLUMNS)


def _fetch_yfinance(symbols: List[str], start: datetime, end: datetime, interval: str, adjust: bool):
    """Bars from Yahoo Finance, one Ticker.history() call per symbol (end is exclusive, like the partition window)."""
    import pandas as pd
    import yfinance as yf

    frames = []
    for sym in symbols:
        hist = yf.Ticker(sym).history(start=start, end=end, interval=_YF_INTERVAL[interval], auto_adjust=adjust)
        if hist is None or hist.empty:
            continue
        hist = hist.reset_index()
        ts_col = "Datetime" if "Datetime" in hist.columns else "Date"
        ts = pd.to_datetime(hist[ts_col])
        ts = ts.dt.tz_localize("UTC") if ts.dt.tz is None else ts.dt.tz_convert("UTC")
        frames.append(pd.DataFrame({
            "symbol": sym, "timestamp": ts,
            "open": hist["Open"].astype(float), "high": hist["High"].astype(float),
            "low": hist["Low"].astype(float), "close": hist["Close"].astype(float),
            "volume": hist["Volume"].astype("int64"), "provider": "yfinance",
        }))
    return pd.concat(frames, ignore_index=True) if frames else _empty_frame()


def _fetch_alpaca(symbols: List[str], start: datetime, end: datetime, interval: str, adjust: bool, *,
                  feed: str, key_id: str, secret: str, base_url: str = ALPACA_DATA_URL):
    """Bars from Alpaca's /v2/stocks/bars, following next_page_token until exhausted."""
    import pandas as pd
    import requests

    headers = {"APCA-API-KEY-ID": key_id, "APCA-API-SECRET-KEY": secret, "Accept": "application/json"}
    params: Dict[str, Any] = {
        "symbols": ",".join(symbols), "timeframe": _ALPACA_TIMEFRAME[interval],
        "start": start.isoformat().replace("+00:00", "Z"), "end": end.isoformat().replace("+00:00", "Z"),
        "adjustment": "all" if adjust else "raw", "feed": feed, "limit": 10000, "sort": "asc",
    }
    rows: List[Dict[str, Any]] = []
    while True:
        resp = requests.get(f"{base_url.rstrip('/')}/v2/stocks/bars", headers=headers, params=params, timeout=60)
        if resp.status_code in (401, 403):
            raise RuntimeError(f"Alpaca market data refused the request ({resp.status_code}): check the key pair, and that "
                               f"feed={feed!r} is included in your data plan (iex is free; sip needs a paid plan).")
        resp.raise_for_status()
        body = resp.json()
        for sym, bars in (body.get("bars") or {}).items():
            for b in bars or []:
                rows.append({"symbol": sym, "timestamp": b["t"], "open": b["o"], "high": b["h"], "low": b["l"],
                             "close": b["c"], "volume": b["v"], "provider": "alpaca"})
        token = body.get("next_page_token")
        if not token:
            break
        params["page_token"] = token
    if not rows:
        return _empty_frame()
    df = pd.DataFrame(rows, columns=COLUMNS)
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    for c in ("open", "high", "low", "close"):
        df[c] = df[c].astype(float)
    df["volume"] = df["volume"].astype("int64")
    return df


def _load_with_dlt(component, df, dataset_name: str, table_name: str, write_disposition: str, context,
                   on_schema_change: str = "allow_all") -> Dict[str, Any]:
    """Load this run's bars into `component.destination` with dlt. 'merge' upserts on (symbol, timestamp)."""
    import dlt

    rows = []
    for rec in df.to_dict(orient="records"):
        if "timestamp" in rec:
            ts = rec["timestamp"]
            rec["timestamp"] = ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts
        rows.append(rec)
    hints: Dict[str, Any] = {"name": table_name, "write_disposition": write_disposition}
    if write_disposition == "merge":
        hints["primary_key"] = ["symbol", "timestamp"]
    resource = dlt.resource(rows, **hints)
    pipeline = dlt.pipeline(pipeline_name=f"{component.asset_name}_pipeline", destination=component._resolve_destination(),
                            staging=component._resolve_staging(), dataset_name=dataset_name)
    context.log.info(f"Loading {len(rows)} bars into {component.destination}:{dataset_name}.{table_name} ({write_disposition})")
    run_kwargs: Dict[str, Any] = {}
    if on_schema_change != "allow_all":
        run_kwargs["schema_contract"] = _resolve_schema_contract(on_schema_change)
    load_info = pipeline.run(resource, **run_kwargs)
    load_id = load_info.loads_ids[0] if getattr(load_info, "loads_ids", None) else None
    return {
        "destination": dg.MetadataValue.text(component.destination),
        "dataset_name": dg.MetadataValue.text(dataset_name),
        "destination_table_name": dg.MetadataValue.text(table_name),
        "pipeline_name": dg.MetadataValue.text(f"{component.asset_name}_pipeline"),
        "write_disposition": dg.MetadataValue.text(write_disposition),
        "rows_loaded": dg.MetadataValue.int(len(rows)),
        "load_id": dg.MetadataValue.text(load_id) if load_id else dg.MetadataValue.null(),
    }


def _to_markdown(df) -> str:
    try:
        return df.to_markdown(index=False)
    except ImportError:  # tabulate not installed
        return "```\n" + df.to_string(index=False) + "\n```"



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


# BEGIN partition row-filter helper (inlined per component; keep copies identical, see tests/test_partition_port_ingestion.py)
from typing import Literal  # noqa: E402,F401


def _filter_df_to_partition(df, context, partition_date_column, partition_static_column):
    """Keep the rows that belong to the run's partition(s). A no-op for an unpartitioned run.

    Time partitions use `context.partition_time_window` (which spans the whole range of a backfill run) against
    `partition_date_column`; static/dynamic/multi partitions match `partition_static_column` against
    `context.partition_keys`. Without the relevant column the frame is returned unchanged."""
    import pandas as pd

    if not (context.has_partition_key or context.has_partition_key_range):
        return df
    if partition_date_column and partition_date_column in df.columns:
        try:
            window = context.partition_time_window
        except Exception:
            return df  # static/dynamic/multi partition: no time window
        dates = pd.to_datetime(df[partition_date_column], errors="coerce", utc=True)
        return df[(dates >= pd.Timestamp(window.start)) & (dates < pd.Timestamp(window.end))]
    if partition_static_column and partition_static_column in df.columns:
        keys = {str(k) for k in context.partition_keys}
        return df[df[partition_static_column].astype(str).isin(keys)]
    return df
# END partition row-filter helper


# BEGIN column-hashing helper (inlined per component; keep copies identical, see tests/test_column_hashing_ingestion.py)
def _resolve_hash_salt(hash_salt, hash_salt_env_var):
    if hash_salt:
        return hash_salt
    if hash_salt_env_var:
        val = os.environ.get(hash_salt_env_var)
        if val is None:
            raise ValueError(
                f"hash_salt_env_var={hash_salt_env_var!r} references an environment "
                "variable that is not set."
            )
        return val
    return None


def _make_hash_columns_map(columns, salt):
    import hashlib

    def _hash_map(doc):
        for col in columns:
            value = doc.get(col)
            if value is not None:
                doc[col] = hashlib.sha256((str(value) + salt).encode()).hexdigest()
        return doc

    return _hash_map


def _apply_hash_columns(resources, hash_columns, hash_salt, hash_salt_env_var):
    """Pseudonymizes `hash_columns` (salted SHA-256, hex-encoded) on every resource in
    `resources` (an iterable of DltResource objects -- e.g. source.resources.values()
    or a selected_resources list) before the data reaches the destination -- dlt's own
    documented deterministic-hashing pattern for PII (https://dlthub.com/docs/
    general-usage/customising-pipelines/pseudonymizing_columns), via
    DltResource.add_map(), wired up as a config option instead of requiring a custom
    Python module."""
    if not hash_columns:
        return
    salt = _resolve_hash_salt(hash_salt, hash_salt_env_var)
    if not salt:
        raise ValueError(
            "hash_columns is set but neither hash_salt nor hash_salt_env_var is -- a "
            "salt is required (a hardcoded/shared salt would let the hash be reversed "
            "by dictionary attack on common values, e.g. emails)."
        )
    hash_map = _make_hash_columns_map(hash_columns, salt)
    for resource in resources:
        resource.add_map(hash_map)
# END column-hashing helper


# BEGIN dlt-advanced-options helper (inlined per component; keep copies identical, see tests/test_dlt_advanced_options_ingestion.py)
_SCHEMA_CONTRACT_MAP = {
    "allow_all": {"tables": "evolve", "columns": "evolve", "data_type": "evolve"},
    "allow_new_columns": {"tables": "evolve", "columns": "evolve", "data_type": "freeze"},
    "block_all": {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
}


def _resolve_schema_contract(on_schema_change):
    contract = _SCHEMA_CONTRACT_MAP.get(on_schema_change)
    if contract is None:
        raise ValueError(
            f"on_schema_change={on_schema_change!r} must be one of {sorted(_SCHEMA_CONTRACT_MAP)}."
        )
    return dict(contract)


def _make_exclude_columns_map(columns):
    def _exclude_map(doc):
        for col in columns:
            doc.pop(col, None)
        return doc

    return _exclude_map


def _apply_exclude_columns(resources, exclude_columns):
    """Drops `exclude_columns` from every row in every resource before the data
    reaches the destination -- same per-resource add_map mechanism as
    _apply_hash_columns, applied first (see call sites) so a column in both ends up
    excluded, not hashed-then-excluded."""
    if not exclude_columns:
        return
    exclude_map = _make_exclude_columns_map(exclude_columns)
    for resource in resources:
        resource.add_map(exclude_map)


def _apply_max_rows_per_resource(resources, max_rows_per_resource):
    """Caps how many rows each resource loads -- a real cap on real rows landed in the
    real destination, never a dry run. DltResource.add_limit(count_rows=True) counts
    actual rows, not pages/yields (verified against dlt 1.30.0)."""
    if not max_rows_per_resource:
        return
    for resource in resources:
        resource.add_limit(max_items=max_rows_per_resource, count_rows=True)
# END dlt-advanced-options helper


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


# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


_TIME_TYPES = ("daily", "trading_days", "weekly", "monthly", "hourly", "cron", "multi")


def _market_partitions_def(c):
    """partitions_def for the component. 'trading_days' is a Monday-Friday cron partition set; every other type goes
    through the shared builder (daily/weekly/monthly/hourly/cron/static/multi/dynamic, or partition_dimensions)."""
    if c.partition_type == "trading_days":
        if not c.partition_start:
            raise ValueError("partition_type='trading_days' requires partition_start (ISO date, e.g. '2026-01-01').")
        return dg.TimeWindowPartitionsDefinition(start=c.partition_start, fmt="%Y-%m-%d", cron_schedule="0 0 * * 1-5",
                                                 end_offset=c.partition_end_offset, timezone=c.partition_timezone)
    partitions_def = _build_partitions_def(
        c.partition_type, c.partition_start, c.partition_values, c.dynamic_partition_name, c.partition_dimensions,
        cron_schedule=c.partition_cron_schedule, cron_fmt=c.partition_cron_fmt or "%Y-%m-%d",
        end_offset=c.partition_end_offset, timezone=c.partition_timezone,
    )
    return partitions_def


def _window(context, lookback_days: int, now: Optional[datetime] = None) -> Tuple[datetime, datetime]:
    """The run's time window: the partition's (or backfill range's) window for a time partition, else the last
    `lookback_days` days (unpartitioned, or a static/dynamic partition, which has no time window)."""
    if context.has_partition_key or context.has_partition_key_range:
        try:
            w = context.partition_time_window
            return w.start.astimezone(timezone.utc), w.end.astimezone(timezone.utc)
        except Exception:  # static/dynamic partition: no time window
            pass
    end = (now or datetime.now(timezone.utc)).replace(microsecond=0)
    return end - timedelta(days=lookback_days), end


def _shape_frame(df, exclude_columns, hash_columns, hash_salt, hash_salt_env_var, max_rows_per_resource):
    """exclude_columns, then hash_columns, then max_rows_per_resource -- the same dlt add_map / add_limit helpers every
    dlt ingestion component uses -- applied once to this run's bars, so the rows loaded and the DataFrame returned
    match. A no-op (the frame passes through untouched) when none of the three is set."""
    import pandas as pd

    if not (exclude_columns or hash_columns or max_rows_per_resource):
        return df
    import dlt

    resource = dlt.resource(df.to_dict(orient="records"), name="bars")
    _apply_exclude_columns([resource], exclude_columns)
    _apply_hash_columns([resource], hash_columns, hash_salt, hash_salt_env_var)
    _apply_max_rows_per_resource([resource], max_rows_per_resource)
    columns = [c for c in df.columns if c not in set(exclude_columns or [])]
    return pd.DataFrame(list(resource), columns=columns)


class MarketDataIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Historical OHLCV price bars for a list of symbols (yfinance or Alpaca) as a pandas DataFrame asset."""

    asset_name: str = Field(description="Name of the output asset.")
    symbols: List[str] = Field(description="Ticker symbols to fetch, e.g. [AAPL, MSFT, SPY]. A comma-separated string also works.")
    provider: Literal["yfinance", "alpaca"] = Field(
        default="yfinance",
        description="Data source. yfinance: Yahoo Finance, no key needed. alpaca: Alpaca Market Data API v2, needs a key pair.",
    )
    interval: Literal["1m", "5m", "15m", "1h", "1d", "1wk"] = Field(
        default="1d",
        description="Bar size. Yahoo only serves intraday bars (1m-1h) for recent history (about 7 days for 1m, 60 for 5m-1h).",
    )
    adjust: bool = Field(default=True, description="Adjust prices for splits and dividends (yfinance auto_adjust / Alpaca adjustment=all).")
    lookback_days: int = Field(default=30, description="Fetch bars from this many days ago up to now when the run has no time window (unpartitioned, or a static/dynamic partition).")
    partition_type: Optional[Literal["daily", "trading_days", "weekly", "monthly", "hourly", "cron", "static", "multi", "dynamic"]] = Field(
        default=None,
        description="Partitioning. Time types (daily, trading_days = Monday-Friday, weekly, monthly, hourly, cron, and multi's "
                    "date axis) fetch exactly their own window, so backfills reproduce history. static / dynamic partitions "
                    "have no time window: they fetch the last lookback_days days, and partition_static_column (e.g. 'symbol') "
                    "keeps only the partition's rows.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition (ISO date). Required with a time partition_type.")
    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the returned DataFrame to the current static/dynamic partition key.",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill strategy for a partitioned asset. 'single_run' materializes a whole backfill range in one run "
            "(rows are filtered to the whole range); 'multi_run' launches one run per partition, optionally capped by "
            "backfill_policy_max_partitions_per_run. Unset keeps Dagster's default. Needs a partition-range-aware IO "
            "manager for single_run."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1).",
    )
    fail_on_missing_symbols: bool = Field(
        default=False,
        description="Fail the run if any symbol returns no bars. Off by default: weekends, holidays and halted symbols legitimately return none.",
    )
    alpaca_key_id_env_var: str = Field(default="ALPACA_API_KEY_ID", description="alpaca only: env var holding the API key id.",
                                       json_schema_extra={"ui:widget": "env_var"})
    alpaca_secret_key_env_var: str = Field(default="ALPACA_API_SECRET_KEY", description="alpaca only: env var holding the API secret key.",
                                           json_schema_extra={"ui:widget": "env_var"})
    alpaca_feed: Literal["iex", "sip"] = Field(default="iex", description="alpaca only: 'iex' (free) or 'sip' (all US exchanges, paid plan).")
    # ── persistence: the same seven dlt destination fields every ingestion component exposes (see
    #    assets/ingestion/DESTINATIONS.md), plus table_name / write_disposition ──────────────────────────────────
    destination: Optional[str] = Field(
        default=None,
        description="dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', 'redshift', 'filesystem', "
                    "'duckdb', 'databricks', 'athena', 'clickhouse', 'motherduck'). Unset: no dlt load; the asset just "
                    "returns the DataFrame.",
    )
    dataset_name: Optional[str] = Field(default=None, description="Target dataset/schema in the destination. Defaults to the asset name.")
    table_name: Optional[str] = Field(default=None, description="Destination table name (under dataset_name). Defaults to the asset name.")
    write_disposition: Literal["merge", "append", "replace"] = Field(
        default="merge",
        description="dlt write disposition. 'merge' (default) upserts on (symbol, timestamp), so re-running or backfilling a "
                    "window updates its bars instead of duplicating them. 'append' adds rows. 'replace' overwrites the table "
                    "with this run's window only.",
    )
    persist_only: bool = Field(
        default=False,
        description="If True with destination set: emit a MaterializeResult and skip returning the DataFrame (nothing goes "
                    "through the IO manager). If False: also return this run's bars as a DataFrame for downstream assets.",
    )
    destination_credentials_url: Optional[str] = Field(
        default=None,
        description="Inline connection string passed to dlt's destination factory. Useful when one Dagster project ingests "
                    "into multiple accounts of the same destination type.",
    )
    destination_credentials_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to destination_credentials_url: name of an env var holding the connection string.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    bucket_url: Optional[str] = Field(
        default=None,
        description="Bucket/path URL (s3://, gs://, az://, or local). Required when destination='filesystem'. Also used as "
                    "the staging area when destination='databricks' or 'athena'.",
    )
    destination_file_format: Optional[str] = Field(
        default=None,
        description=(
            "File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' "
            "(parquet needs the pyarrow package). Files are then written uncompressed, one folder "
            "per table, so they open directly. Leave empty for dlt's default, gzipped JSON lines."
        ),
        json_schema_extra={"enum": ["csv", "jsonl", "parquet"]},
    )
    athena_query_result_bucket: Optional[str] = Field(
        default=None, description="S3 URL for Athena query results. Only used when destination='athena'.",
    )
    # ── row shaping (same helpers and fields as every dlt ingestion component) ──────────────────────────────────────
    on_schema_change: Literal["allow_all", "allow_new_columns", "block_all"] = Field(
        default="allow_all",
        description=(
            "What to do when incoming data's shape differs from the destination table's "
            "established schema (new columns, or a column's data type changing). "
            "'allow_all' (default, today's behavior): accept any change. "
            "'allow_new_columns': accept new columns, but reject (fail the run) a column "
            "whose data type would change. 'block_all': reject both new columns and data "
            "type changes. A resource's own first materialization can always create its "
            "initial schema in every mode -- 'block_all' only locks down an ALREADY-"
            "established table's columns/types. A rejected change fails the run with a "
            "clear error naming the table and column -- it is never silently dropped."
        ),
    )
    hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to pseudonymize (salted SHA-256, hex-encoded) before the data "
            "reaches the destination -- same deterministic-hashing pattern dlt's own docs "
            "recommend for PII (https://dlthub.com/docs/general-usage/customising-pipelines/"
            "pseudonymizing_columns). A column missing from a given resource's rows is "
            "skipped, not an error. Requires hash_salt or hash_salt_env_var."
        ),
    )
    hash_salt: Optional[str] = Field(
        default=None,
        description=(
            "Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns "
            "is set -- a hardcoded/shared salt would let the hash be reversed by dictionary "
            "attack on common values. Use \"{{ env.VAR_NAME }}\" for the inline form. Keep it "
            "stable across runs: changing it changes every hash."
        ),
    )
    hash_salt_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    exclude_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to drop from every row before it reaches the destination. "
            "Applied before hash_columns (so a column in both ends up excluded, not "
            "hashed-then-excluded). A column missing from a given resource's rows is "
            "skipped, not an error, matching hash_columns."
        ),
    )
    max_rows_per_resource: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many rows each resource loads. Unset (default): no cap. This still "
            "loads real rows into the real destination -- it is not a dry run or a preview "
            "-- meant for a first run to check a connection and the shape of the data "
            "cheaply, not for routine use. Never applied unless you set it."
        ),
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )
    # ── catalog / run policy ─────────────────────────────────────────────────────────────────────────────────────
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set.",
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])",
    )
    include_preview_metadata: bool = Field(
        default=True, description="Include sample data preview in metadata"
    )
    preview_rows: int = Field(
        default=10,
        ge=1,
        le=500,
        description="Bars (the most recent ones) to include in the preview metadata when `include_preview_metadata` is True.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )
    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",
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
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_symbols(cls, data):
        if isinstance(data, dict) and "symbols" in data:
            raw = data["symbols"]
            items = raw.split(",") if isinstance(raw, str) else list(raw or [])
            data = {**data, "symbols": [str(s).strip().upper() for s in items if str(s).strip()]}
        return data

    @model_validator(mode="after")
    def _check(self):
        if not self.symbols:
            raise ValueError("symbols must list at least one ticker")
        _market_partitions_def(self)  # fail at load, not at run time
        return self

    def _creds(self):
        if self.destination_credentials_url:
            return self.destination_credentials_url
        if self.destination_credentials_env_var:
            return dg.EnvVar(self.destination_credentials_env_var).get_value()
        return None

    def _resolve_destination(self):
        """The dlt `destination` argument -- same resolution as the other ingestion components (DESTINATIONS.md)."""
        import dlt
        creds = self._creds()
        if self.destination == "filesystem" and self.bucket_url:
            if self.destination_file_format:
                # dlt gzips what it writes unless told not to, and a .csv.gz doesn't open in a spreadsheet.
                dlt.config["normalize.data_writer.disable_compression"] = True
                return dlt.destinations.filesystem(
                    bucket_url=self.bucket_url,
                    credentials=creds,
                    preferred_loader_file_format=self.destination_file_format,
                )
            return dlt.destinations.filesystem(bucket_url=self.bucket_url, credentials=creds)
        if self.destination == "athena" and self.athena_query_result_bucket:
            kwargs = {"query_result_bucket": self.athena_query_result_bucket}
            if creds:
                kwargs["credentials"] = creds
            return dlt.destinations.athena(**kwargs)
        if creds:
            factory = getattr(dlt.destinations, self.destination, None)
            if factory is not None:
                return factory(credentials=creds)
        return self.destination

    def _resolve_staging(self):
        """Databricks and Athena only load through a filesystem stage, which dlt never enables on its own."""
        import dlt
        if self.destination not in ("databricks", "athena"):
            return None
        return dlt.destinations.filesystem(bucket_url=self.bucket_url) if self.bucket_url else "filesystem"

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Market Data Ingestion", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        symbols = list(self.symbols)
        provider, interval, adjust, lookback = self.provider, self.interval, self.adjust, self.lookback_days
        fail_on_missing = self.fail_on_missing_symbols
        key_env, secret_env, feed = self.alpaca_key_id_env_var, self.alpaca_secret_key_env_var, self.alpaca_feed
        component = self
        destination, persist_only = self.destination, self.persist_only
        dataset_name = self.dataset_name or self.asset_name
        table_name = self.table_name or self.asset_name
        write_disposition = self.write_disposition
        include_preview, preview_rows = self.include_preview_metadata, self.preview_rows
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        on_schema_change = self.on_schema_change
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        _column_lineage_md = _column_lineage_metadata(self)
        kinds = set(self.kinds) if self.kinds else ({"python", "pandas", provider} | ({destination} if destination else set()))

        partitions_def = _market_partitions_def(self)
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1)

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else dg.Backoff[_backoff_name.upper()]
            _retry_policy = dg.RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        @dg.asset(
            name=self.asset_name,
            group_name=self.group_name,
            description=self.description or f"{interval} OHLCV bars for {', '.join(symbols)} from {provider}.",
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            kinds=kinds,
            owners=self.owners or [],
            tags=dict(self.asset_tags or {}),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            retry_policy=_retry_policy,
            freshness_policy=_freshness_policy,
            pool=self.pool,
        )
        def _market_data(context: dg.AssetExecutionContext):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            start, end = _window(context, lookback)
            if provider == "yfinance":
                df = _fetch_yfinance(symbols, start, end, interval, adjust)
            else:
                key_id, secret = os.environ.get(key_env), os.environ.get(secret_env)
                if not key_id or not secret:
                    raise RuntimeError(f"provider=alpaca needs env vars {key_env} and {secret_env} (an Alpaca key pair).")
                df = _fetch_alpaca(symbols, start, end, interval, adjust, feed=feed, key_id=key_id, secret=secret)

            df = df.sort_values(["symbol", "timestamp"]).reset_index(drop=True) if len(df) else df
            df = _filter_df_to_partition(df, context, partition_date_column, partition_static_column)
            returned = sorted(df["symbol"].unique().tolist()) if len(df) else []
            expected = symbols
            if partition_static_column == "symbol" and (context.has_partition_key or context.has_partition_key_range):
                _keys = {str(k) for k in context.partition_keys}
                if _keys & set(symbols):
                    expected = [s for s in symbols if s in _keys]
            missing = [s for s in expected if s not in returned]
            if missing and fail_on_missing:
                raise RuntimeError(f"no bars returned for {missing} between {start.isoformat()} and {end.isoformat()}")
            if missing:
                context.log.info(f"no bars for {missing} in this window (weekend, holiday, halt or bad symbol)")
            df = _shape_frame(df, exclude_columns, hash_columns, hash_salt, hash_salt_env_var, max_rows_per_resource)

            metadata: Dict[str, Any] = {
                "dagster/row_count": len(df),
                "row_count": len(df),
                "provider": provider,
                "window_start": start.isoformat(),
                "window_end": end.isoformat(),
                "symbols_returned": returned,
                "symbols_missing": missing,
            }
            if include_preview:
                metadata["preview"] = dg.MetadataValue.md(_to_markdown(df.tail(preview_rows))) if len(df) else dg.MetadataValue.md("_no bars_")
            if destination:
                metadata.update(_load_with_dlt(component, df, dataset_name, table_name, write_disposition, context, on_schema_change))
            if destination and persist_only:
                return dg.MaterializeResult(metadata=metadata)
            context.add_output_metadata(metadata)
            return df

        return dg.Definitions(assets=[_market_data])
