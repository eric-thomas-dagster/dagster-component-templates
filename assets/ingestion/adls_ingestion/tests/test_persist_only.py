"""persist_only on ADLSIngestionComponent (same field and behaviour as s3_ingestion/sftp_ingestion),
plus write_disposition='replace' with chunked CSV reads.

ADLS is faked the same way test_adls_ingestion.py fakes it; loads go through REAL dlt into a real
local DuckDB, and persist_only=False reads this run's rows back from it.
"""
import dagster as dg
import pandas as pd

from .test_adls_ingestion import (  # noqa: F401  (autouse fixture re-exported)
    _FakeServiceClient,
    _build,
    _dlt_data_dir,
    _materialize_one,
    mod,
)

CSV = "id,amount\n1,10\n2,20\n3,30\n"


def _handled_outputs(result):
    return [e for e in result.all_events if e.event_type_value == "HANDLED_OUTPUT"]


def test_persist_only_defaults_to_true(mod):
    assert _build(mod).persist_only is True


def test_persist_only_default_returns_a_materialize_result_and_no_dataframe(mod, monkeypatch):
    result = _materialize_one(_build(mod), _FakeServiceClient(files={"orders.csv": CSV}), monkeypatch, "raw", "orders.csv")
    assert result.success
    assert result.asset_materializations_for_node("adls_orders")
    assert _handled_outputs(result) == []


def test_persist_only_false_returns_this_runs_rows_as_a_dataframe(mod, monkeypatch):
    component = _build(mod, persist_only=False)
    result = _materialize_one(component, _FakeServiceClient(files={"orders.csv": CSV}), monkeypatch, "raw", "orders.csv")
    assert result.success
    df = result.output_for_node("adls_orders")
    assert isinstance(df, pd.DataFrame)
    assert sorted(df["id"].tolist()) == [1, 2, 3]
    assert set(df["_source_file"]) == {"adls://mydatalake/raw/orders.csv"}
    md = result.asset_materializations_for_node("adls_orders")[0].metadata
    assert md["num_rows"].value == 3


def test_persist_only_false_returns_only_the_files_loaded_this_run(mod, monkeypatch):
    component = _build(mod, persist_only=False, dedup_mode="none")
    client = _FakeServiceClient(files={"a.csv": "id,amount\n1,10\n", "b.csv": "id,amount\n2,20\n3,30\n"})
    assert _materialize_one(component, client, monkeypatch, "raw", "a.csv").success
    result = _materialize_one(component, client, monkeypatch, "raw", "b.csv")
    assert result.success
    df = result.output_for_node("adls_orders")
    assert sorted(df["id"].tolist()) == [2, 3]


def test_write_disposition_replace_keeps_every_chunk_of_the_file(mod, monkeypatch):
    component = _build(mod, persist_only=False, write_disposition="replace", chunk_size=1, dedup_mode="none")
    client = _FakeServiceClient(files={"a.csv": "id,amount\n9,90\n", "orders.csv": CSV})
    assert _materialize_one(component, client, monkeypatch, "raw", "a.csv").success
    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert result.success
    df = result.output_for_node("adls_orders")
    assert sorted(df["id"].tolist()) == [1, 2, 3]
    import dlt

    pipeline = dlt.pipeline(pipeline_name="adls_orders_pipeline", destination="duckdb", dataset_name="adls_orders")
    with pipeline.sql_client() as client_:
        with client_.execute_query("SELECT id FROM adls_orders.orders ORDER BY id") as cur:
            assert [r[0] for r in cur.fetchall()] == [1, 2, 3]
