"""MarketDataIngestionComponent through real Dagster materializations; only the network boundary is faked
(yfinance.Ticker for Yahoo, requests.get for Alpaca)."""
import sys
import types

import dagster as dg
import pandas as pd
import pytest


def materialize(component, partition_key=None):
    defs = component.build_defs(None)
    result = dg.materialize(defs.assets, partition_key=partition_key, raise_on_error=False)
    return result


def output_and_metadata(result, name):
    df = result.output_for_node(name)
    mat = result.asset_materializations_for_node(name)[0]
    return df, {k: v.value for k, v in mat.metadata.items()}


# ── yfinance ─────────────────────────────────────────────────────────────────────────────────────────────────────────

@pytest.fixture
def fake_yf(monkeypatch):
    """A stand-in `yfinance` module recording every history() call; MSFT has no data (to exercise symbols_missing)."""
    calls = []

    class Ticker:
        def __init__(self, sym):
            self.sym = sym

        def history(self, start, end, interval, auto_adjust):
            calls.append({"sym": self.sym, "start": start, "end": end, "interval": interval, "auto_adjust": auto_adjust})
            if self.sym == "MSFT":
                return pd.DataFrame()
            idx = pd.DatetimeIndex([pd.Timestamp("2026-03-04 00:00", tz="America/New_York")], name="Date")
            return pd.DataFrame({"Open": [10.0], "High": [12.0], "Low": [9.5], "Close": [11.0], "Volume": [1000],
                                 "Dividends": [0.0], "Stock Splits": [0.0]}, index=idx)

    monkeypatch.setitem(sys.modules, "yfinance", types.SimpleNamespace(Ticker=Ticker))
    return calls


def test_yfinance_partition_fetches_exactly_its_window_and_reports_missing_symbols(mod, fake_yf):
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols="aapl, msft", partition_type="trading_days",
                                         partition_start="2026-03-02")
    result = materialize(c, partition_key="2026-03-04")
    assert result.success
    df, meta = output_and_metadata(result, "prices")

    assert list(df.columns) == mod.COLUMNS
    assert df["symbol"].tolist() == ["AAPL"]                      # symbols normalized to upper case
    assert str(df["timestamp"].dt.tz) == "UTC"
    assert df.loc[0, "close"] == 11.0 and df.loc[0, "provider"] == "yfinance"
    assert meta["symbols_missing"] == ["MSFT"] and meta["row_count"] == 1

    starts = {(c["start"].date().isoformat(), c["end"].date().isoformat()) for c in fake_yf}
    assert starts == {("2026-03-04", "2026-03-05")}               # Wednesday's partition = Wednesday only
    assert all(c["interval"] == "1d" and c["auto_adjust"] is True for c in fake_yf)


def test_fail_on_missing_symbols_fails_the_run(mod, fake_yf):
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL", "MSFT"], fail_on_missing_symbols=True)
    result = materialize(c)
    assert not result.success
    msg = result.get_step_failure_events()[0].event_specific_data.error.cause.message
    assert "MSFT" in msg


def test_unpartitioned_uses_lookback(mod, fake_yf):
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], lookback_days=10)
    assert materialize(c).success
    call = fake_yf[0]
    assert (call["end"] - call["start"]).days == 10


# ── alpaca ───────────────────────────────────────────────────────────────────────────────────────────────────────────

class _Resp:
    def __init__(self, status, body):
        self.status_code, self._body = status, body

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def test_alpaca_follows_pagination_and_sends_auth_headers(mod, monkeypatch):
    monkeypatch.setenv("ALPACA_API_KEY_ID", "kid")
    monkeypatch.setenv("ALPACA_API_SECRET_KEY", "sec")
    pages = [
        {"bars": {"AAPL": [{"t": "2026-03-04T05:00:00Z", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 100}]},
         "next_page_token": "p2"},
        {"bars": {"SPY": [{"t": "2026-03-04T05:00:00Z", "o": 5, "h": 6, "l": 4, "c": 5.5, "v": 900}]},
         "next_page_token": None},
    ]
    calls = []

    def fake_get(url, headers, params, timeout):
        calls.append({"url": url, "headers": headers, "params": dict(params)})
        return _Resp(200, pages[len(calls) - 1])

    import requests
    monkeypatch.setattr(requests, "get", fake_get)

    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL", "SPY"], provider="alpaca",
                                         partition_type="daily", partition_start="2026-03-01", adjust=False)
    result = materialize(c, partition_key="2026-03-04")
    assert result.success
    df, meta = output_and_metadata(result, "prices")

    assert sorted(df["symbol"]) == ["AAPL", "SPY"] and meta["symbols_missing"] == []
    assert calls[0]["url"] == "https://data.alpaca.markets/v2/stocks/bars"
    assert calls[0]["headers"]["APCA-API-KEY-ID"] == "kid"
    p = calls[0]["params"]
    assert (p["timeframe"], p["feed"], p["adjustment"]) == ("1Day", "iex", "raw")
    assert (p["start"], p["end"]) == ("2026-03-04T00:00:00Z", "2026-03-05T00:00:00Z")
    assert "page_token" not in p and calls[1]["params"]["page_token"] == "p2"


def test_alpaca_without_keys_fails_with_the_env_var_names(mod, monkeypatch):
    monkeypatch.delenv("ALPACA_API_KEY_ID", raising=False)
    monkeypatch.delenv("ALPACA_API_SECRET_KEY", raising=False)
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], provider="alpaca")
    result = materialize(c)
    assert not result.success
    msg = result.get_step_failure_events()[0].event_specific_data.error.cause.message
    assert "ALPACA_API_KEY_ID" in msg and "ALPACA_API_SECRET_KEY" in msg


def test_alpaca_403_explains_the_feed(mod, monkeypatch):
    monkeypatch.setenv("ALPACA_API_KEY_ID", "kid")
    monkeypatch.setenv("ALPACA_API_SECRET_KEY", "sec")
    import requests
    monkeypatch.setattr(requests, "get", lambda *a, **k: _Resp(403, {}))
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], provider="alpaca", alpaca_feed="sip")
    result = materialize(c)
    msg = result.get_step_failure_events()[0].event_specific_data.error.cause.message
    assert "feed='sip'" in msg


# ── load-time validation ─────────────────────────────────────────────────────────────────────────────────────────────

def test_partition_type_without_start_is_rejected_at_load(mod):
    with pytest.raises(Exception, match="partition_start"):
        mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], partition_type="daily")


def test_empty_symbols_rejected(mod):
    with pytest.raises(Exception, match="at least one"):
        mod.MarketDataIngestionComponent(asset_name="prices", symbols=" , ")


# ── persistence (dlt) ────────────────────────────────────────────────────────────────────────────────────────────────

def _duckdb_rows(path, table):
    import duckdb
    with duckdb.connect(str(path), read_only=True) as con:
        return con.execute(f"SELECT symbol, close FROM market.{table} ORDER BY symbol, timestamp").fetchall()


def test_destination_loads_with_dlt_and_merge_upserts_on_rerun(mod, fake_yf, tmp_path, monkeypatch):
    pytest.importorskip("dlt")
    pytest.importorskip("duckdb")
    monkeypatch.chdir(tmp_path)                                   # dlt's local state lands here, not in the repo
    db = tmp_path / "warehouse.duckdb"
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], partition_type="trading_days",
                                         partition_start="2026-03-02", destination="duckdb",
                                         destination_credentials_url=str(db), dataset_name="market")
    for _ in range(2):                                            # re-running a partition must not duplicate bars
        result = materialize(c, partition_key="2026-03-04")
        assert result.success
    assert _duckdb_rows(db, "prices") == [("AAPL", 11.0)]
    df, meta = output_and_metadata(result, "prices")
    assert len(df) == 1                                           # persist_only=false still returns the DataFrame
    assert meta["destination"] == "duckdb" and meta["rows_loaded"] == 1 and meta["write_disposition"] == "merge"


def test_persist_only_returns_materialize_result_and_append_appends(mod, fake_yf, tmp_path, monkeypatch):
    pytest.importorskip("dlt")
    pytest.importorskip("duckdb")
    monkeypatch.chdir(tmp_path)
    db = tmp_path / "warehouse.duckdb"
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], destination="duckdb",
                                         destination_credentials_url=str(db), dataset_name="market",
                                         table_name="bars", write_disposition="append", persist_only=True)
    for _ in range(2):
        result = materialize(c)
        assert result.success
    assert _duckdb_rows(db, "bars") == [("AAPL", 11.0), ("AAPL", 11.0)]
    mats = result.asset_materializations_for_node("prices")
    assert mats and mats[0].metadata["destination_table_name"].value == "bars"


# ── shared ingestion fields ──────────────────────────────────────────────────────────────────────────────────────────

def test_catalog_and_run_policy_fields_reach_the_asset(mod):
    c = mod.MarketDataIngestionComponent(
        asset_name="prices", symbols=["AAPL"], owners="team:quant", kinds=["yfinance"], asset_tags={"tier": "gold"},
        deps=["raw/universe"], pool="market-data", retry_policy_max_retries=2, retry_policy_delay_seconds=5,
        freshness_max_lag_minutes=60, partition_type="daily", partition_start="2026-01-01", backfill_policy="single_run",
    )
    a = c.build_defs(None).assets[0]
    key = dg.AssetKey("prices")
    assert a.op.pool == "market-data"
    assert a.owners_by_key[key] == ["team:quant"]
    assert a.tags_by_key[key]["tier"] == "gold" and "dagster/kind/yfinance" in a.tags_by_key[key]
    assert dg.AssetKey(["raw", "universe"]) in a.asset_deps[key]
    assert a.op.retry_policy.max_retries == 2 and a.op.retry_policy.delay == 5
    assert a.backfill_policy == dg.BackfillPolicy.single_run()
    spec = next(iter(a.specs))
    assert getattr(spec, "freshness_policy", None) is not None or getattr(spec, "legacy_freshness_policy", None) is not None
    plain = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"]).build_defs(None).assets[0]
    assert plain.op.pool is None and plain.op.retry_policy is None


def test_static_symbol_partition_keeps_only_its_symbol(mod, fake_yf):
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL", "SPY"], partition_type="static",
                                         partition_values=["AAPL", "SPY"], partition_static_column="symbol",
                                         fail_on_missing_symbols=True)
    result = materialize(c, partition_key="SPY")
    assert result.success
    df, meta = output_and_metadata(result, "prices")
    assert df["symbol"].tolist() == ["SPY"] and meta["symbols_missing"] == []


def test_multi_partition_uses_the_date_axis_window(mod, fake_yf):
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], partition_type="multi",
                                         partition_start="2026-03-01", partition_values="AAPL")
    result = materialize(c, partition_key=dg.MultiPartitionKey({"date": "2026-03-04", "static_dim": "AAPL"}))
    assert result.success
    assert {(x["start"].date().isoformat(), x["end"].date().isoformat()) for x in fake_yf} == {("2026-03-04", "2026-03-05")}


def test_preview_rows_and_include_preview_metadata(mod, fake_yf):
    _, meta = output_and_metadata(materialize(mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"],
                                                                               include_preview_metadata=False)), "prices")
    assert "preview" not in meta
    _, meta = output_and_metadata(materialize(mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"])), "prices")
    assert "AAPL" in meta["preview"]


def test_column_lineage_is_emitted(mod, fake_yf):
    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], deps=["universe"],
                                         column_lineage={"symbol": ["ticker"]})
    result = materialize(c)
    mat = result.asset_materializations_for_node("prices")[0]
    assert "dagster/column_lineage" in mat.metadata


def test_exclude_hash_and_max_rows_shape_the_returned_bars(mod, fake_yf):
    pytest.importorskip("dlt")
    import hashlib

    c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL", "SPY"], exclude_columns=["provider"],
                                         hash_columns=["symbol"], hash_salt="pepper", max_rows_per_resource=1)
    df, meta = output_and_metadata(materialize(c), "prices")
    assert "provider" not in df.columns and len(df) == 1 and meta["row_count"] == 1
    assert df.loc[0, "symbol"] == hashlib.sha256(("AAPL" + "pepper").encode()).hexdigest()


def test_on_schema_change_reaches_pipeline_run(mod, fake_yf, monkeypatch):
    pytest.importorskip("dlt")
    import dlt

    runs = []

    class FakePipeline:
        def run(self, data, **kwargs):
            runs.append(kwargs)
            return types.SimpleNamespace(loads_ids=["l1"])

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: FakePipeline())
    for mode, expected in (("block_all", mod._resolve_schema_contract("block_all")), ("allow_all", None)):
        runs.clear()
        c = mod.MarketDataIngestionComponent(asset_name="prices", symbols=["AAPL"], destination="duckdb",
                                             persist_only=True, on_schema_change=mode)
        assert materialize(c).success
        assert runs[0].get("schema_contract") == expected
