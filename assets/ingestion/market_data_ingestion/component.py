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
from typing import Any, Dict, List, Literal, Optional, Tuple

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


def _load_with_dlt(component, df, dataset_name: str, table_name: str, write_disposition: str, context) -> Dict[str, Any]:
    """Load this run's bars into `component.destination` with dlt. 'merge' upserts on (symbol, timestamp)."""
    import dlt

    rows = []
    for rec in df.to_dict(orient="records"):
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
    load_info = pipeline.run(resource)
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


def _partitions_def(partition_type: Optional[str], partition_start: Optional[str]):
    if not partition_type:
        return None
    if not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2026-01-01').")
    if partition_type == "daily":
        return dg.DailyPartitionsDefinition(start_date=partition_start)
    if partition_type == "trading_days":  # Mon-Fri; market holidays still produce an (empty) partition
        return dg.TimeWindowPartitionsDefinition(start=partition_start, fmt="%Y-%m-%d", cron_schedule="0 0 * * 1-5")
    if partition_type == "weekly":
        return dg.WeeklyPartitionsDefinition(start_date=partition_start)
    if partition_type == "monthly":
        return dg.MonthlyPartitionsDefinition(start_date=partition_start)
    raise ValueError(f"unknown partition_type {partition_type!r}; valid: daily | trading_days | weekly | monthly")


def _window(context, lookback_days: int, now: Optional[datetime] = None) -> Tuple[datetime, datetime]:
    if context.has_partition_key or context.has_partition_key_range:
        w = context.partition_time_window
        return w.start.astimezone(timezone.utc), w.end.astimezone(timezone.utc)
    end = (now or datetime.now(timezone.utc)).replace(microsecond=0)
    return end - timedelta(days=lookback_days), end


def _to_markdown(df) -> str:
    try:
        return df.to_markdown(index=False)
    except ImportError:  # tabulate not installed
        return "```\n" + df.to_string(index=False) + "\n```"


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
    lookback_days: int = Field(default=30, description="Unpartitioned only: fetch bars from this many days ago up to now.")
    partition_type: Optional[Literal["daily", "trading_days", "weekly", "monthly"]] = Field(
        default=None,
        description="Time partitioning. Each partition fetches exactly its own window, so backfills reproduce history. "
                    "trading_days = Monday-Friday.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition (ISO date). Required with partition_type.")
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
    athena_query_result_bucket: Optional[str] = Field(
        default=None, description="S3 URL for Athena query results. Only used when destination='athena'.",
    )
    group_name: Optional[str] = Field(default=None, description="Asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")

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
        _partitions_def(self.partition_type, self.partition_start)  # fail at load, not at run time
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
        kinds = {"python", "pandas", provider} | ({destination} if destination else set())

        @dg.asset(
            name=self.asset_name,
            group_name=self.group_name,
            description=self.description or f"{interval} OHLCV bars for {', '.join(symbols)} from {provider}.",
            partitions_def=_partitions_def(self.partition_type, self.partition_start),
            kinds=kinds,
        )
        def _market_data(context: dg.AssetExecutionContext):
            start, end = _window(context, lookback)
            if provider == "yfinance":
                df = _fetch_yfinance(symbols, start, end, interval, adjust)
            else:
                key_id, secret = os.environ.get(key_env), os.environ.get(secret_env)
                if not key_id or not secret:
                    raise RuntimeError(f"provider=alpaca needs env vars {key_env} and {secret_env} (an Alpaca key pair).")
                df = _fetch_alpaca(symbols, start, end, interval, adjust, feed=feed, key_id=key_id, secret=secret)

            df = df.sort_values(["symbol", "timestamp"]).reset_index(drop=True) if len(df) else df
            returned = sorted(df["symbol"].unique().tolist()) if len(df) else []
            missing = [s for s in symbols if s not in returned]
            if missing and fail_on_missing:
                raise RuntimeError(f"no bars returned for {missing} between {start.isoformat()} and {end.isoformat()}")
            if missing:
                context.log.info(f"no bars for {missing} in this window (weekend, holiday, halt or bad symbol)")

            metadata: Dict[str, Any] = {
                "row_count": len(df),
                "provider": provider,
                "window_start": start.isoformat(),
                "window_end": end.isoformat(),
                "symbols_returned": returned,
                "symbols_missing": missing,
                "preview": dg.MetadataValue.md(_to_markdown(df.tail(10))) if len(df) else dg.MetadataValue.md("_no bars_"),
            }
            if destination:
                metadata.update(_load_with_dlt(component, df, dataset_name, table_name, write_disposition, context))
            if destination and persist_only:
                return dg.MaterializeResult(metadata=metadata)
            context.add_output_metadata(metadata)
            return df

        return dg.Definitions(assets=[_market_data])
